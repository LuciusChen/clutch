;;; clutch-db-pg.el --- Native backend over the PostgreSQL client -*- lexical-binding: t; -*-

;; Copyright (C) 2025-2026 Lucius Chen
;; SPDX-License-Identifier: GPL-3.0-or-later


;; This file is part of clutch.

;; clutch is free software: you can redistribute it and/or modify
;; it under the terms of the GNU General Public License as published by
;; the Free Software Foundation, either version 3 of the License, or
;; (at your option) any later version.

;; clutch is distributed in the hope that it will be useful,
;; but WITHOUT ANY WARRANTY; without even the implied warranty of
;; MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
;; GNU General Public License for more details.

;; You should have received a copy of the GNU General Public License
;; along with clutch.  If not, see <https://www.gnu.org/licenses/>.

;;; Commentary:

;; PostgreSQL backend for the clutch generic database interface.  A small
;; adapter-owned wrapper keeps Clutch state separate from pgsql.el's opaque
;; protocol connection.  The xtdb backend reuses this adapter for XTDB 2,
;; which speaks the same protocol.

;;; Code:

(require 'cl-lib)
(require 'clutch-backend)
(require 'json)

(declare-function pgsql-array-literal "pgsql" (value type))
(declare-function pgsql-busy-p "pgsql" (connection))
(declare-function pgsql-cancel "pgsql" (connection))
(declare-function pgsql-connect "pgsql" (&rest parameters))
(declare-function pgsql-disconnect "pgsql" (connection))
(declare-function pgsql-error-fields "pgsql" (error-value))
(declare-function pgsql-database "pgsql" (connection))
(declare-function pgsql-escape-identifier "pgsql" (identifier))
(declare-function pgsql-escape-literal "pgsql" (value))
(declare-function pgsql-exec "pgsql" (connection sql))
(declare-function pgsql-exec-params "pgsql" (connection sql typed-parameters))
(declare-function pgsql-exec-async "pgsql" (connection sql callback))
(declare-function pgsql-live-p "pgsql" (connection))
(declare-function pgsql-host "pgsql" (connection))
(declare-function pgsql-port "pgsql" (connection))
(declare-function pgsql-result-affected-rows "pgsql" (result))
(declare-function pgsql-result-columns "pgsql" (result))
(declare-function pgsql-result-command-tag "pgsql" (result))
(declare-function pgsql-result-notices "pgsql" (result))
(declare-function pgsql-result-rows "pgsql" (result))
(declare-function pgsql-transaction-status "pgsql" (connection))
(declare-function pgsql-type-name "pgsql" (oid))
(declare-function pgsql-user "pgsql" (connection))
(declare-function pgsql-column-name "pgsql" (column))
(declare-function pgsql-column-type-oid "pgsql" (column))
(defvar pgsql-null)

(cl-defstruct (clutch-db-pg--connection
               (:constructor clutch-db-pg--make-connection)
               (:copier nil))
  "Clutch-owned state for one pgsql.el connection.
CURRENT-SCHEMA, SEARCH-PATH and SCHEMAS cache what the server last said,
nil when it was not asked since; CURRENT-SCHEMA is `none' when it said
NULL.  SCHEMAS is the effective path, `current_schemas(true)'.
PATH-SETTLED is non-nil once the path no longer depends on an open
transaction, which a lost connection rolls back."
  client
  current-schema
  search-path
  schemas
  path-settled
  manual-commit
  ;; Non-nil while a stream sets up or releases its savepoint.
  export-control)

(defun clutch-db-pg--ensure-client-api ()
  "Ensure pgsql.el is available."
  (unless (require 'pgsql nil t)
    (signal 'clutch-db-error
            (list "PostgreSQL backend requires pgsql.el. Install pgsql from MELPA or ensure a source checkout is on load-path."))))

(cl-defmethod clutch-db--error-data ((err (head pgsql-server-error)))
  "Return ERR's message with the server's detail and hint, as psql prints them.
The server's fields, the SQLSTATE among them, go to the diagnostics."
  (let ((fields (pgsql-error-fields err)))
    (list (string-join
           (cons (clutch-db--error-message err)
                 (delq nil
                       (list (when-let* ((detail (plist-get fields :detail)))
                               (concat "DETAIL: " detail))
                             (when-let* ((hint (plist-get fields :hint)))
                               (concat "HINT: " hint)))))
           "\n")
          (list :diag (list :sql-state (plist-get fields :sqlstate))
                :debug fields))))

(defun clutch-db-pg--apply-timeout-defaults (params)
  "Return PARAMS with PostgreSQL timeout defaults filled in."
  (clutch-db--apply-connect-defaults
   params
   `((:connect-timeout . ,clutch-connect-timeout-seconds)
     (:read-idle-timeout . ,clutch-read-idle-timeout-seconds)
     (:query-timeout . ,clutch-query-timeout-seconds))))

(defun clutch-db-pg--normalize-sslmode (sslmode)
  "Return canonical PostgreSQL SSLMODE, or signal `clutch-db-error'."
  (pcase (clutch-db--normalize-symbol-option sslmode)
    ('nil nil)
    ((or 'disable 'prefer 'require 'verify-full)
     (clutch-db--normalize-symbol-option sslmode))
    (_
     (signal 'clutch-db-error
             (list (format
                    "Unsupported PostgreSQL :sslmode %S (supported: disable, prefer, require, verify-full)"
                    sslmode))))))

(defun clutch-db-pg--normalize-connect-params (params)
  "Return PARAMS normalized for the PostgreSQL backend."
  (let* ((params (copy-sequence params))
         (tls-specified-p (plist-member params :tls))
         (tls (plist-get params :tls))
         (sslmode (clutch-db-pg--normalize-sslmode
                   (plist-get params :sslmode))))
    (pcase sslmode
      ('disable
       (when (and tls-specified-p tls)
         (signal 'clutch-db-error
                 (list "Conflicting PostgreSQL TLS options: :tls t cannot be combined with :sslmode disable"))))
      ('prefer
       (when tls-specified-p
         (signal 'clutch-db-error
                 (list "Conflicting PostgreSQL TLS options: :sslmode prefer cannot be combined with :tls"))))
      ((or 'require 'verify-full)
       (when (and tls-specified-p (null tls))
         (signal 'clutch-db-error
                 (list (format "Conflicting PostgreSQL TLS options: :tls nil cannot be combined with :sslmode %s"
                               sslmode))))))
    (cond
     (sslmode
      (setq params (plist-put params :sslmode sslmode))
      (when tls-specified-p
        (cl-remf params :tls)))
     (tls-specified-p
      ;; Canonicalize the generic boolean shortcut to PostgreSQL's official name.
      (setq params (plist-put params :sslmode (if tls 'require 'disable)))
      (cl-remf params :tls)))
    params))

;;;; OID → type-category mapping

(defconst clutch-db-pg--oid-bool 16)
(defconst clutch-db-pg--oid-bytea 17)
(defconst clutch-db-pg--oid-int8 20)
(defconst clutch-db-pg--oid-int2 21)
(defconst clutch-db-pg--oid-int4 23)
(defconst clutch-db-pg--oid-json 114)
(defconst clutch-db-pg--oid-float4 700)
(defconst clutch-db-pg--oid-float8 701)
(defconst clutch-db-pg--oid-date 1082)
(defconst clutch-db-pg--oid-time 1083)
(defconst clutch-db-pg--oid-timestamp 1114)
(defconst clutch-db-pg--oid-timestamptz 1184)
(defconst clutch-db-pg--oid-numeric 1700)
(defconst clutch-db-pg--oid-jsonb 3802)

(defconst clutch-db-pg--type-category-alist
  `((,clutch-db-pg--oid-int2 . numeric)
    (,clutch-db-pg--oid-int4 . numeric)
    (,clutch-db-pg--oid-int8 . numeric)
    (,clutch-db-pg--oid-float4 . numeric)
    (,clutch-db-pg--oid-float8 . numeric)
    (,clutch-db-pg--oid-numeric . numeric)
    (,clutch-db-pg--oid-bool . text)
    (,clutch-db-pg--oid-json . json)
    (,clutch-db-pg--oid-jsonb . json)
    (,clutch-db-pg--oid-bytea . blob)
    (,clutch-db-pg--oid-date . date)
    (,clutch-db-pg--oid-time . time)
    (,clutch-db-pg--oid-timestamp . datetime)
    (,clutch-db-pg--oid-timestamptz . datetime))
  "Alist mapping PostgreSQL OIDs to type-category symbols.")

(defun clutch-db-pg--type-category (oid)
  "Map a PostgreSQL type OID to a type-category symbol."
  (or (alist-get oid clutch-db-pg--type-category-alist)
      'text))

(cl-defgeneric clutch-db-pg--result-columns (conn pg-columns)
  "Return `clutch-db' column plists for PG-COLUMNS of a result on CONN.")

(cl-defmethod clutch-db-pg--result-columns ((_conn clutch-db-pg--connection)
                                           pg-columns)
  "Convert PG-COLUMNS of a result on a PostgreSQL connection."
  (mapcar (lambda (col)
            (let* ((name (pgsql-column-name col))
                   (type-oid (pgsql-column-type-oid col))
                   (type-name (pgsql-type-name type-oid))
                   (column (list :name name
                                 :type-category
                                 (clutch-db-pg--type-category type-oid))))
              (if type-name
                  (plist-put column :backend-type type-name)
                column)))
          pg-columns))

(defun clutch-db-pg--normalize-date-value (value)
  "Normalize PostgreSQL DATE VALUE to clutch's date plist representation."
  (if (string-match "\\`\\([0-9]+\\)-\\([0-9][0-9]\\)-\\([0-9][0-9]\\)\\'" value)
      (list :year (string-to-number (match-string 1 value))
            :month (string-to-number (match-string 2 value))
            :day (string-to-number (match-string 3 value)))
    value))

(defun clutch-db-pg--normalize-time-value (value)
  "Normalize PostgreSQL TIME VALUE to clutch's time plist representation."
  (let* ((negative (string-prefix-p "-" value))
         (rest (if negative (substring value 1) value))
         (rest (replace-regexp-in-string "[+-][0-9:]+\\'" "" rest))
         (parts (split-string rest ":")))
    (pcase parts
      (`(,hours ,minutes ,seconds)
       (list :hours (string-to-number hours)
             :minutes (string-to-number minutes)
             :seconds (string-to-number seconds)
             :negative negative))
      (_ value))))

(defun clutch-db-pg--normalize-datetime-value (value)
  "Normalize PostgreSQL DATETIME VALUE to clutch's datetime plist representation."
  (cond
   ((and (stringp value)
         (string-match
          "\\`\\([0-9]+\\)-\\([0-9][0-9]\\)-\\([0-9][0-9]\\)[ T]\\([0-9][0-9]\\):\\([0-9][0-9]\\):\\([.0-9]+\\)\\'"
          value))
    (list :year (string-to-number (match-string 1 value))
          :month (string-to-number (match-string 2 value))
          :day (string-to-number (match-string 3 value))
          :hours (string-to-number (match-string 4 value))
          :minutes (string-to-number (match-string 5 value))
          :seconds (string-to-number (match-string 6 value))))
   ((stringp value) value)
   (t
    (pcase-let* ((`(,seconds ,minutes ,hours ,day ,month ,year . ,_) (decode-time value))
                 (micros (mod (car (time-convert value 1000000)) 1000000)))
      (list :year year
            :month month
            :day day
            :hours hours
            :minutes minutes
            :seconds (if (zerop micros) seconds (+ seconds (/ micros 1e6))))))))

(defun clutch-db-pg--normalize-value (value col-def)
  "Normalize PG VALUE according to COL-DEF's clutch type category."
  (let ((backend-type (plist-get col-def :backend-type)))
    (cond
     ((eq value pgsql-null) nil)
     ((equal backend-type "bool") (if (null value) :false value))
     ((and (clutch-db-pg--array-type-name-p backend-type)
           (vectorp value))
      (let ((boolean-p (equal backend-type "_bool"))
            (timestamptz-p (equal backend-type "_timestamptz")))
        (cl-labels
            ((normalize-element
              (element)
              (cond
               ((eq element pgsql-null) nil)
               ((and boolean-p (null element)) :false)
               ((vectorp element)
                (vconcat (mapcar #'normalize-element element)))
               ;; pgsql.el decodes timestamptz as a Lisp time value; show the
               ;; text a timestamptz cell shows.
               ((and timestamptz-p (not (stringp element)))
                (clutch-db-format-temporal
                 (clutch-db-pg--normalize-datetime-value element)))
               (t element))))
          (vconcat (mapcar #'normalize-element value)))))
     ((eq (plist-get col-def :type-category) 'date)
      (clutch-db-pg--normalize-date-value value))
     ((eq (plist-get col-def :type-category) 'time)
      (clutch-db-pg--normalize-time-value value))
     ((eq (plist-get col-def :type-category) 'datetime)
      (clutch-db-pg--normalize-datetime-value value))
     (t value))))

(defun clutch-db-pg--normalize-row (row columns)
  "Normalize PG ROW using clutch column metadata COLUMNS."
  (cl-mapcar #'clutch-db-pg--normalize-value row columns))

(defun clutch-db-pg--format-notice (fields)
  "Return notice FIELDS as psql prints them, with DETAIL and HINT lines."
  (string-join
   (delq nil
         (list (format "%s:  %s"
                       (or (plist-get fields :severity-localized)
                           (plist-get fields :severity))
                       (plist-get fields :message))
               (when-let* ((detail (plist-get fields :detail)))
                 (format "DETAIL:  %s" detail))
               (when-let* ((hint (plist-get fields :hint)))
                 (format "HINT:  %s" hint))))
   "\n"))

(defun clutch-db-pg--wrap-result (conn pg-result)
  "Convert PG-RESULT from CONN to a `clutch-db-result'."
  (let* ((raw-cols (pgsql-result-columns pg-result))
         (cols (when raw-cols (clutch-db-pg--result-columns conn raw-cols)))
         (rows (if cols
                   (mapcar (lambda (row)
                             (clutch-db-pg--normalize-row row cols))
                           (pgsql-result-rows pg-result))
                 (pgsql-result-rows pg-result))))
    (make-clutch-db-result
     :connection conn
     :columns cols
     :rows rows
     :affected-rows (pgsql-result-affected-rows pg-result)
     :last-insert-id nil
     :warnings nil
     ;; A pgsql.el without `pgsql-result-notices' keeps no notices.
     :messages (and (fboundp 'pgsql-result-notices)
                    (mapcar #'clutch-db-pg--format-notice
                            (pgsql-result-notices pg-result))))))

(defun clutch-db-pg--exec (conn sql)
  "Execute SQL through the pgsql.el client owned by CONN."
  (let ((result (pgsql-exec (clutch-db-pg--connection-client conn) sql)))
    (clutch-db-pg--follow-search-path conn sql result)
    result))

(defun clutch-db-pg--set-search-path (conn schema)
  "Set CONN's search_path to SCHEMA."
  (let ((schema (string-trim schema)))
    (clutch-db-pg--exec conn (format "SET search_path TO %s" (pgsql-escape-identifier schema)))
    schema))

(defun clutch-db-pg--namespace-statement-p (sql)
  "Return non-nil for SQL after which the search_path may differ.
SET, RESET and DISCARD can change it.  So can the end of a transaction:
a rollback undoes a SET made inside it, and any end, PREPARE TRANSACTION
too, undoes SET LOCAL.  Only the leading keyword counts, and the server
then says what the path is.  SELECT set_config, DO and CALL can change
it too, but are not followed."
  (member (clutch-db-sql-leading-keyword sql)
          '("SET" "RESET" "DISCARD" "ROLLBACK" "ABORT" "COMMIT" "END"
            "PREPARE")))

(defun clutch-db-pg--forget-search-path (conn &optional committed)
  "Make CONN ask the server for its search_path again.
Also note whether the path is settled.  A lost connection rolls back an
open transaction, and a SET made in it, so the path is settled when none
is open, or when COMMITTED, just after a COMMIT that chained the next one."
  (setf (clutch-db-pg--connection-current-schema conn) nil
        (clutch-db-pg--connection-search-path conn) nil
        (clutch-db-pg--connection-schemas conn) nil
        (clutch-db-pg--connection-path-settled conn)
        (or committed (not (clutch-db-pg--tx-open-p conn)))))

(defun clutch-db-pg--follow-search-path (conn sql result)
  "Forget what CONN knows of its search_path when SQL may have changed it.
RESULT is SQL's result.  The server tags it COMMIT after a COMMIT or END,
chained or not, and ROLLBACK after any rollback, a COMMIT of a failed
transaction included, so a COMMIT tag committed the path."
  (when (clutch-db-pg--namespace-statement-p sql)
    (clutch-db-pg--forget-search-path
     conn (equal (pgsql-result-command-tag result) "COMMIT"))))

(defun clutch-db-pg--tx-open-p (conn)
  "Return non-nil when CONN has an open foreground transaction."
  (memq (pgsql-transaction-status
         (clutch-db-pg--connection-client conn))
        '(in-transaction failed-transaction)))

(defun clutch-db-pg--tx-failed-p (conn)
  "Return non-nil when CONN's foreground transaction is failed/aborted."
  (eq (pgsql-transaction-status
       (clutch-db-pg--connection-client conn))
      'failed-transaction))

(defun clutch-db-pg--transaction-control-query-p (sql &optional dialect)
  "Return non-nil when SQL is explicit PostgreSQL transaction control.
DIALECT supplies lexical rules for comments when non-nil."
  (let ((case-fold-search t)
        (trimmed (clutch-db-sql-strip-leading-comments sql dialect)))
    (string-match-p
     "\\`\\(?:BEGIN\\|START\\s-+TRANSACTION\\|COMMIT\\|END\\|ABORT\\|ROLLBACK\\|SAVEPOINT\\|RELEASE\\)\\b"
     trimmed)))

(cl-defgeneric clutch-db-pg--ensure-foreground-transaction (conn sql)
  "Apply CONN's lazy foreground transaction rule before SQL.")

(cl-defmethod clutch-db-pg--ensure-foreground-transaction
    ((conn clutch-db-pg--connection) sql)
  "Lazily open a foreground transaction on CONN before running SQL."
  (when (and (clutch-db-pg--connection-manual-commit conn)
             (not (clutch-db-pg--transaction-control-query-p sql))
             (not (clutch-db-pg--tx-open-p conn)))
    (clutch-db-pg--exec conn "BEGIN")))

(defun clutch-db-pg--run-query-with-transaction-state (conn sql thunk)
  "Run THUNK for SQL on CONN after applying lazy-BEGIN semantics."
  (condition-case err
      (progn
        (clutch-db-pg--ensure-foreground-transaction conn sql)
        (funcall thunk))
    (pgsql-error
     (signal 'clutch-db-error (clutch-db--error-data err)))))

;;;; Connect function

(defun clutch-db-pg-connect (params &optional make-connection)
  "Connect to PostgreSQL using PARAMS plist.
PARAMS keys: :host, :port, :user, :password, :database, :tls,
:sslmode, :schema, :search-path, :connect-timeout, :read-idle-timeout,
:query-timeout.  :search-path, a whole search_path that a reconnect
restores, takes precedence over :schema.
`:tls' is a convenience shortcut; `:sslmode' is the canonical PostgreSQL name.
MAKE-CONNECTION, when non-nil, builds the connection from its :client, for a
backend such as XTDB that speaks the PostgreSQL protocol."
  (clutch-db-pg--ensure-client-api)
  (setq params (clutch-db-pg--apply-timeout-defaults
                (clutch-db-pg--normalize-connect-params
                 (clutch-db--reject-removed-connect-params params))))
  (let ((schema (plist-get params :schema))
        (search-path (plist-get params :search-path))
        (sslmode (plist-get params :sslmode))
        (connect-timeout (plist-get params :connect-timeout))
        (read-idle-timeout (plist-get params :read-idle-timeout))
        (query-timeout (plist-get params :query-timeout))
        client conn connected)
    (unwind-protect
        (condition-case err
            (progn
              (setq client
                    (pgsql-connect
                     :database (plist-get params :database)
                     :user (plist-get params :user)
                     :password (plist-get params :password)
                     :host (or (plist-get params :host) "localhost")
                     :port (or (plist-get params :port) 5432)
                     :sslmode (or sslmode 'disable)
                     :connect-timeout connect-timeout
                     :read-timeout read-idle-timeout
                     :application-name "clutch")
                    conn (funcall (or make-connection
                                      #'clutch-db-pg--make-connection)
                                  :client client))
              (when query-timeout
                (clutch-db-pg--exec
                 conn (format "SET statement_timeout = %d" (* query-timeout 1000))))
              (cond
               (search-path
                (clutch-db-pg--exec
                 conn (format "SELECT set_config('search_path', %s, false)"
                              (pgsql-escape-literal search-path))))
               (schema
                (clutch-db-pg--set-search-path conn schema)))
              (setq connected t)
              conn)
          (pgsql-error
           (signal 'clutch-db-error (clutch-db--error-data err))))
      (when (and client (not connected))
        (ignore-errors (pgsql-disconnect client))))))

(defun clutch-db-pg--rewrite-param-sql (sql &optional param-count)
  "Return SQL with `?' placeholders rewritten to PostgreSQL `$N' form.
`clutch-db-sql-map-placeholders' decides which question marks are
placeholders, so jsonb's `?|' / `?&' operators pass through and `??'
writes the bare `?' operator.  When PARAM-COUNT is non-nil, signal
`clutch-db-error' if the placeholder count differs from it, since a bare
`?' meant as an operator would otherwise bind parameters to the wrong
positions."
  (pcase-let ((`(,rewritten . ,count)
               (clutch-db-sql-map-placeholders
                sql (lambda (index) (format "$%d" (1+ index)))
                (clutch-db-sql-dialect 'postgres))))
    (when (and param-count (/= count param-count))
      (signal 'clutch-db-error
              (list (format
                     "SQL has %d `?' placeholders but %d parameters; write `??' for the jsonb operator"
                     count param-count))))
    rewritten))

(defun clutch-db-pg--array-type-name-p (type)
  "Return non-nil when PostgreSQL TYPE names an array type."
  (and (stringp type)
       (or (string-prefix-p "_" type)
           (string-suffix-p "[]" type))))

(defun clutch-db-pg--parse-json-array-param (value type)
  "Parse JSON array VALUE for PostgreSQL array TYPE."
  (condition-case err
      (let ((parsed (json-parse-string value
                                       :array-type 'array
                                       :object-type 'hash-table
                                       :null-object pgsql-null
                                       :false-object :false)))
        (unless (vectorp parsed)
          (user-error "PostgreSQL array value for %s must be a JSON array"
                      type))
        parsed)
    (error
     (user-error "PostgreSQL array value for %s must be a JSON array or curly-brace array literal: %s"
                 type
                 (error-message-string err)))))

(defun clutch-db-pg--prepare-array-value (value)
  "Translate Clutch array VALUE to pgsql.el's public value model."
  (cond
   ((eq value pgsql-null) value)
   ((null value) pgsql-null)
   ((eq value :false) nil)
   ((clutch-db-format-temporal value))
   ((vectorp value)
    (vconcat (mapcar #'clutch-db-pg--prepare-array-value value)))
   ((and (listp value) (not (keywordp (car value))))
    (mapcar #'clutch-db-pg--prepare-array-value value))
   (t value)))

(defun clutch-db-pg--array-string-value (trimmed type)
  "Return TRIMMED PostgreSQL array text as a literal string or prepared value.
A curly-brace literal or a dimension-slice literal (e.g. \"[1:2]={1,2}\") of
TYPE is returned unchanged as text.  A JSON array is parsed and returned as a
value prepared for pgsql.el.  Signal `user-error' when TRIMMED is neither."
  (cond
   ((string-prefix-p "{" trimmed) trimmed)
   ((string-match-p "\\`\\(?:\\[[+-]?[0-9]+:[+-]?[0-9]+\\]\\)+=" trimmed)
    trimmed)
   ((string-prefix-p "[" trimmed)
    (clutch-db-pg--prepare-array-value
     (clutch-db-pg--parse-json-array-param trimmed type)))
   (t
    (user-error "PostgreSQL array value for %s must be a JSON array or curly-brace array literal"
                type))))

(defun clutch-db-pg--array-literal-string (value type)
  "Return PostgreSQL array literal text for VALUE of PostgreSQL TYPE."
  (cond
   ((stringp value)
    (let ((result (clutch-db-pg--array-string-value (string-trim value) type)))
      (if (stringp result) result (pgsql-array-literal result type))))
   ((or (vectorp value) (listp value))
    (pgsql-array-literal (clutch-db-pg--prepare-array-value value) type))
   (t
    (user-error "PostgreSQL array value for %s must be a sequence, JSON array, or curly-brace array literal"
                type))))

(defconst clutch-db-pg--datetime-without-offset-regexp
  (concat "\\`[0-9]\\{4\\}-[0-9][0-9]-[0-9][0-9][ T]"
          "[0-9][0-9]:[0-9][0-9]\\(?::[0-9][0-9]\\(?:\\.[0-9]+\\)?\\)?\\'")
  "Regexp matching a date and a time with no UTC offset.")

(defun clutch-db-pg--timestamptz-text (value)
  "Return timestamptz VALUE as text with its UTC offset, or nil.
VALUE is a temporal plist from a result or text typed for one.  Clutch
shows a timestamptz in Emacs's local time without an offset, and
PostgreSQL reads text without one in the session time zone, which may
differ, so such text gains the offset of Emacs's time zone at that time."
  (when-let* ((text (or (clutch-db-format-temporal value)
                        (and (stringp value) value))))
    (if (string-match-p clutch-db-pg--datetime-without-offset-regexp text)
        (concat text
                (format-time-string "%:z" (encode-time (parse-time-string text))))
      text)))

(defun clutch-db-pg--typed-argument (param)
  "Return PARAM as one pgsql.el typed argument."
  (let* ((value (clutch-db-param-value param))
         (type (clutch-db-param-type param))
         (array-type-p (clutch-db-pg--array-type-name-p type))
         (temporal (and (not array-type-p)
                        (clutch-db-format-temporal value))))
    (cons (cond
           ((null value) pgsql-null)
           ((eq value :false) nil)
           ((equal type "timestamptz")
            (or (clutch-db-pg--timestamptz-text value) value))
           (temporal temporal)
           (array-type-p
            (if (stringp value)
                (clutch-db-pg--array-string-value (string-trim value) type)
              (clutch-db-pg--prepare-array-value value)))
           (t value))
          type)))

(defun clutch-db-pg--typed-arguments (params)
  "Return PARAMS as pgsql.el typed arguments."
  (mapcar #'clutch-db-pg--typed-argument params))

(defun clutch-db-pg--metadata-rows (result)
  "Return metadata rows from RESULT with SQL NULL sentinels normalized."
  (mapcar (lambda (row)
            (mapcar (lambda (value)
                      (unless (eq value pgsql-null)
                        value))
                    row))
          (pgsql-result-rows result)))

(defun clutch-db-pg--format-column-ddl (col)
  "Format a single column COL row as a DDL line."
  (pcase-let ((`(,name ,type ,default-val ,nullable) col))
    (let ((parts (append (list (pgsql-escape-identifier name) type)
                         (when default-val
                           (list (format "DEFAULT %s" default-val)))
                         (when (equal nullable "NO")
                           '("NOT NULL")))))
      (format "    %s" (mapconcat #'identity parts " ")))))

(defun clutch-db-pg--unique-not-null-identities (conn table &optional schema)
  "Return unique-not-null row identity candidates for TABLE in SCHEMA on CONN."
  (clutch-db--translate-library-error pgsql-error
    (let* ((sql (format "SELECT idx.relname,
       string_agg(a.attname, E'\\x1f' ORDER BY keys.ord) AS columns
FROM pg_index i
JOIN pg_class idx ON idx.oid = i.indexrelid
JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS keys(attnum, ord) ON true
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = keys.attnum
WHERE i.indrelid = %s
  AND i.indisunique
  AND NOT i.indisprimary
  AND i.indpred IS NULL
  AND i.indexprs IS NULL
GROUP BY idx.relname
HAVING bool_and(a.attnotnull)
ORDER BY idx.relname"
                        (clutch-db-pg--relation table schema)))
           (result (clutch-db-pg--exec conn sql)))
      (mapcar (lambda (row)
                (pcase-let ((`(,name ,columns) row))
                  (list :kind 'unique-key
                        :name name
                        :columns (split-string columns "\x1f" t))))
              (clutch-db-pg--metadata-rows result)))))

(defun clutch-db-pg--ctid-identity (conn table &optional schema)
  "Return a CTID row locator candidate for TABLE in SCHEMA on CONN, or nil."
  (clutch-db--translate-library-error pgsql-error
    (let* ((sql (format "SELECT c.relkind::text
FROM pg_class c
WHERE c.oid = %s"
                        (clutch-db-pg--relation table schema)))
           (result (clutch-db-pg--exec conn sql))
           (relkind (car (car (clutch-db-pg--metadata-rows result)))))
      (when (equal relkind "r")
        (list :kind 'row-locator
              :name "ctid"
              :select-expressions '("ctid::text")
              :where-sql "ctid = ?::tid")))))

(defun clutch-db-pg--format-type (data-type max-len num-prec num-scale)
  "Build a concise type string for DATA-TYPE.
MAX-LEN, NUM-PREC, and NUM-SCALE refine the rendered PostgreSQL
information_schema type."
  (cond
   ((member data-type '("character varying" "varchar"))
    (if max-len (format "varchar(%s)" max-len) "varchar"))
   ((member data-type '("character" "char"))
    (if max-len (format "char(%s)" max-len) "char"))
   ((string= data-type "numeric")
    (cond ((and num-prec num-scale) (format "numeric(%s,%s)" num-prec num-scale))
          (num-prec                 (format "numeric(%s)" num-prec))
          (t                        "numeric")))
   (t data-type)))

(defun clutch-db-pg--column-details-row (row pk-cols fks)
  "Convert a column-details ROW to a clutch-db column plist.
ROW's ninth value is \"ALWAYS\" for a column the server computes and
refuses to update, and \"YES\" for any other identity column.
PK-COLS is a list of primary key column names.
FKS is an alist of (column-name . fk-plist)."
  (pcase-let ((`(,name ,dtype ,backend-type ,nullable-str ,max-len
                 ,num-prec ,num-scale ,default-val ,generated-str ,comment) row))
    (let* ((type     (clutch-db-pg--format-type dtype max-len num-prec num-scale))
           (nullable (equal nullable-str "YES"))
           (pk-p     (member name pk-cols))
           (fk       (cdr (assoc name fks)))
           (generated (or (member generated-str '("YES" "ALWAYS"))
                          (and (stringp default-val)
                               (string-match-p "\\`nextval(" default-val)))))
      (let ((detail (list :name name :type type :nullable nullable
                          :primary-key (and pk-p t)
                          :foreign-key fk
                          :default (unless generated default-val)
                          :generated (and generated t)
                          :read-only (equal generated-str "ALWAYS")
                          :comment (and (stringp comment)
                                        (not (string-empty-p comment))
                                        comment))))
        (if (and (stringp backend-type)
                 (not (string-empty-p backend-type)))
            (plist-put detail :backend-type backend-type)
          detail)))))

;;;; Lifecycle methods

(cl-defmethod clutch-db-disconnect ((conn clutch-db-pg--connection))
  "Disconnect PostgreSQL CONN.
CONN keeps its commit mode, which a connection that replaces it takes on."
  (pgsql-disconnect (clutch-db-pg--connection-client conn)))

(cl-defmethod clutch-db-live-p ((conn clutch-db-pg--connection))
  "Return non-nil if PostgreSQL CONN is live."
  (pgsql-live-p (clutch-db-pg--connection-client conn)))

(cl-defmethod clutch-db-backend-key ((_conn clutch-db-pg--connection))
  "Return the registered backend key for PostgreSQL connections."
  'pg)

(cl-defmethod clutch-db-eager-schema-refresh-p
    ((_conn clutch-db-pg--connection))
  "PostgreSQL schema refresh should not block connect."
  nil)

(cl-defmethod clutch-db-completion-deferred-columns-p
    ((_conn clutch-db-pg--connection))
  "PostgreSQL completion should hydrate uncached columns when idle."
  t)

;;;; Transaction methods

(cl-defmethod clutch-db-manual-commit-p ((conn clutch-db-pg--connection))
  "Return non-nil when PostgreSQL CONN is in manual-commit mode."
  (clutch-db-pg--connection-manual-commit conn))

(cl-defmethod clutch-db-manual-commit-supported-p
    ((_conn clutch-db-pg--connection))
  "Return non-nil because PostgreSQL supports Clutch-managed manual commit."
  t)

(cl-defmethod clutch-db-transaction-open-p ((conn clutch-db-pg--connection))
  "Return t when the last ReadyForQuery on CONN had a transaction open."
  (and (clutch-db-pg--tx-open-p conn) t))

(cl-defmethod clutch-db-commit ((conn clutch-db-pg--connection))
  "Finish the current foreground transaction on PostgreSQL CONN.
Return `rolled-back' after rolling back an already failed transaction.
With none open, as after a COMMIT that failed and so rolled back, forget
the cached search_path, so that it is asked for again."
  (clutch-db--translate-library-error pgsql-error
    (if (clutch-db-pg--tx-open-p conn)
        (if (clutch-db-pg--tx-failed-p conn)
            (progn
              (clutch-db-pg--exec conn "ROLLBACK")
              'rolled-back)
          (clutch-db-pg--exec conn "COMMIT"))
      (ignore (clutch-db-pg--forget-search-path conn)))))

(cl-defmethod clutch-db-rollback ((conn clutch-db-pg--connection))
  "Roll back the current foreground transaction on PostgreSQL CONN.
With none open, as after a COMMIT that failed and so rolled back, forget
the cached search_path, so that it is asked for again."
  (clutch-db--translate-library-error pgsql-error
    (if (clutch-db-pg--tx-open-p conn)
        (clutch-db-pg--exec conn "ROLLBACK")
      (ignore (clutch-db-pg--forget-search-path conn)))))

(cl-defmethod clutch-db-set-auto-commit
    ((conn clutch-db-pg--connection) auto-commit)
  "Set foreground autocommit mode on PostgreSQL CONN.
AUTO-COMMIT non-nil enables autocommit; nil enables clutch-managed
manual-commit mode via lazy BEGIN.  Enabling autocommit with no
transaction open forgets the cached search_path, as `clutch-db-commit'
does."
  (clutch-db--translate-library-error pgsql-error
    (if auto-commit
        (progn
          (if (clutch-db-pg--tx-open-p conn)
              (clutch-db-pg--exec conn (if (clutch-db-pg--tx-failed-p conn)
                                "ROLLBACK"
                              "COMMIT"))
            (clutch-db-pg--forget-search-path conn))
          (setf (clutch-db-pg--connection-manual-commit conn) nil))
      (setf (clutch-db-pg--connection-manual-commit conn) t))))

(cl-defmethod clutch-db-call-with-atomic-batch
    ((conn clutch-db-pg--connection) function)
  "Call FUNCTION atomically in CONN's selected PostgreSQL transaction mode."
  (if (clutch-db-manual-commit-p conn)
      (clutch-db--call-with-sql-savepoint
       conn function
       (lambda ()
         (unless (clutch-db-pg--tx-open-p conn)
           (clutch-db-query conn "BEGIN"))))
    (when (clutch-db-pg--tx-open-p conn)
      (user-error
       "Session already has an explicit transaction; switch to Manual mode or finish it before submitting"))
    (clutch-db--call-with-transaction-boundary
     (lambda () (clutch-db-query conn "BEGIN"))
     function
     (lambda () (clutch-db-commit conn))
     (lambda () (clutch-db-rollback conn)))))

(cl-defmethod clutch-db-schema-transaction-effect
    ((_conn clutch-db-pg--connection) _sql)
  "Return `dirty' because PostgreSQL DDL participates in transactions."
  'dirty)

;;;; Query methods

(cl-defmethod clutch-db-query ((conn clutch-db-pg--connection) sql)
  "Execute SQL on PostgreSQL CONN, returning a `clutch-db-result'."
  (clutch-db-pg--run-query-with-transaction-state
   conn sql
   (lambda ()
     (clutch-db-pg--wrap-result conn (clutch-db-pg--exec conn sql)))))

(defun clutch-db-pg--query-callback (conn callback &optional sql)
  "Return a pgsql callback that delivers a Clutch outcome to CALLBACK.
When SQL may change the search path, follow it on CONN after success."
  (lambda (result error)
    (when (and sql result)
      (clutch-db-pg--follow-search-path conn sql result))
    (funcall callback
             (and result (clutch-db-pg--wrap-result conn result))
             (and error (cons 'clutch-db-error (clutch-db--error-data error))))))

(cl-defmethod clutch-db-query-async
    ((conn clutch-db-pg--connection) sql callback)
  "Start SQL on PostgreSQL CONN and pass the outcome to CALLBACK.
Decline when the installed pgsql.el cannot execute asynchronously."
  (when (fboundp 'pgsql-exec-async)
    (clutch-db-pg--run-query-with-transaction-state
     conn sql
     (lambda ()
       (pgsql-exec-async (clutch-db-pg--connection-client conn) sql
                         (clutch-db-pg--query-callback conn callback sql))))
    t))

(defun clutch-db-pg--stream-export (conn send sql consume callback)
  "Stream SQL on CONN with SEND, passing batches to CONSUME.
Protect prior work in an open transaction before starting the stream.
CALLBACK receives the outcome once the savepoint has been released."
  (let* ((client (clutch-db-pg--connection-client conn))
         (status (pgsql-transaction-status client))
         (outcome (clutch-db-pg--query-callback conn callback)))
    (if (not (or (eq status 'in-transaction)
                 (and (eq status 'idle) (clutch-db-manual-commit-p conn))))
        (clutch-db--translate-library-error pgsql-error
          (funcall send client sql consume outcome))
      ;; A savepoint shadows an older one of the same name until released.
      (cl-labels
          ((finish (result err)
             (setf (clutch-db-pg--connection-export-control conn) nil)
             (if (or result err)
                 (funcall outcome result err)
               ;; Cancellation during setup skipped the export statement.
               (funcall callback nil '(clutch-db-cancelled-before-start "Query cancelled"))))
           (control (statement reply)
             (setf (clutch-db-pg--connection-export-control conn) 'pending)
             (condition-case err
                 (pgsql-exec-async client statement reply)
               ((error quit) (funcall reply nil err))))
           (recover (original)
             (if (not (pgsql-live-p client))
                 (finish nil original)
               (control "ROLLBACK TO clutch_export; RELEASE clutch_export"
                        (lambda (_ err)
                          (finish nil (if err
                                          (list 'error
                                                (format "%s (export savepoint recovery failed: %s)"
                                                        (clutch-db--error-message original)
                                                        (clutch-db--error-message err)))
                                        original))))))
           (release (result err)
             (if err (recover err)
               (control "RELEASE clutch_export"
                        (lambda (_ failure)
                          (if failure (recover failure) (finish result nil)))))))
        (control (if (eq status 'idle) "BEGIN; SAVEPOINT clutch_export"
                   "SAVEPOINT clutch_export")
                 (lambda (_ err)
                   (cond
                    (err (finish nil err))
                    ((eq (clutch-db-pg--connection-export-control conn) 'cancelled)
                     (if (eq status 'idle)
                         (control "ROLLBACK" (lambda (_ failure) (finish nil failure)))
                       (release nil nil)))
                    (t
                     (setf (clutch-db-pg--connection-export-control conn) nil)
                     (condition-case failure
                         (funcall send client sql consume #'release)
                       ((error quit) (release nil failure)))))))))
    t))

(cl-defmethod clutch-db-stream-rows-async
    ((conn clutch-db-pg--connection) sql function callback)
  "Run SQL once on CONN and pass its normalized row batches to FUNCTION."
  (when (fboundp 'pgsql-exec-rows-async)
    (clutch-db-pg--stream-export
     conn #'pgsql-exec-rows-async sql
     (lambda (batch)
       (funcall function (clutch-db-result-rows (clutch-db-pg--wrap-result conn batch))))
     callback)))

(cl-defmethod clutch-db-delimited-export-async
    ((conn clutch-db-pg--connection) sql delimiter header null-text
     function callback)
  "Stream SQL on PostgreSQL CONN as CSV text with COPY TO STDOUT.
DELIMITER, HEADER, NULL-TEXT, FUNCTION and CALLBACK are as for the
generic function.  Decline when the installed pgsql.el cannot stream
COPY."
  (when (fboundp 'pgsql-copy-out-async)
    (let ((copy (format "COPY (%s\n) TO STDOUT (FORMAT csv, HEADER %s, DELIMITER %s, NULL %s)"
                        sql (if header "true" "false")
                        (clutch-db-escape-literal conn (char-to-string delimiter))
                        (clutch-db-escape-literal conn null-text)))
          (header-pending header))
      (clutch-db-pg--stream-export
       conn #'pgsql-copy-out-async copy
       ;; PostgreSQL sends each row, and the header, as its own message.
       (lambda (rows)
         (funcall function
                  (decode-coding-string (mapconcat #'identity rows "") 'utf-8-unix)
                  (if header-pending
                      (progn (setq header-pending nil) (1- (length rows)))
                    (length rows))))
       callback))))

(cl-defmethod clutch-db-execute-params
    ((conn clutch-db-pg--connection) sql params)
  "Execute parameterized SQL on PostgreSQL CONN with PARAMS."
  (clutch-db-pg--run-query-with-transaction-state
   conn sql
   (lambda ()
     (let* ((pg-sql (clutch-db-pg--rewrite-param-sql
                     sql (length params)))
            (typed-arguments (clutch-db-pg--typed-arguments params))
            (result (pgsql-exec-params
                     (clutch-db-pg--connection-client conn)
                     pg-sql typed-arguments)))
       (clutch-db-pg--wrap-result conn result)))))

(cl-defmethod clutch-db-interrupt-query ((conn clutch-db-pg--connection))
  "Interrupt the current PostgreSQL query on CONN without dropping the session."
  (let ((client (clutch-db-pg--connection-client conn)))
    (cond
     ((clutch-db-pg--connection-export-control conn)
      ;; Stop the export without cancelling SAVEPOINT or its cleanup.
      (setf (clutch-db-pg--connection-export-control conn) 'cancelled)
      t)
     ((and (pgsql-live-p client) (not (pgsql-busy-p client))) t)
     (t (condition-case nil
            (pgsql-cancel client)
          (pgsql-error nil))))))

;;;; SQL dialect methods

(cl-defmethod clutch-db-escape-identifier
    ((_conn clutch-db-pg--connection) name)
  "Escape NAME as a PostgreSQL identifier (double-quoted)."
  (pgsql-escape-identifier name))

(cl-defmethod clutch-db-escape-literal
    ((_conn clutch-db-pg--connection) value)
  "Escape VALUE as a PostgreSQL string literal."
  (pgsql-escape-literal value))

(cl-defmethod clutch-db-identifier-case ((_conn clutch-db-pg--connection))
  "Return `lower', since PostgreSQL folds unquoted names to lower case."
  'lower)

(defun clutch-db-pg--relation (table schema)
  "Return SQL that resolves TABLE in SCHEMA to its oid.
TABLE and SCHEMA are names as PostgreSQL stores them.  Without SCHEMA, the
search path resolves TABLE, as it did for the query.  Missing or
inaccessible relations return SQL NULL without aborting a transaction."
  (if (and schema (not (equal schema "pg_temp")))
      (format "(SELECT c.oid FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND c.relname = %s AND pg_catalog.has_schema_privilege(n.oid, 'USAGE'))"
              (pgsql-escape-literal schema) (pgsql-escape-literal table))
    (format "pg_catalog.to_regclass(%s)"
            (pgsql-escape-literal (concat (and schema "pg_temp.")
                                          (pgsql-escape-identifier table))))))

(cl-defmethod clutch-db-value-to-typed-literal
    ((conn clutch-db-pg--connection) value type fallback-format-fn)
  "Render VALUE as a PostgreSQL literal for CONN using TYPE metadata."
  (cond
   ((and (eq value :false)
         (stringp type)
         (member (downcase type) '("bool" "boolean")))
    "false")
   ((and (not (null value))
         (clutch-db-pg--array-type-name-p type))
    (clutch-db-escape-literal
     conn
     (clutch-db-pg--array-literal-string value type)))
   ((equal type "timestamptz")
    (if-let* ((text (clutch-db-pg--timestamptz-text value)))
        (clutch-db-escape-literal conn text)
      (clutch-db--basic-value-to-literal conn value fallback-format-fn)))
   (t
    (clutch-db--basic-value-to-literal conn value fallback-format-fn))))

;;;; Schema methods

(cl-defmethod clutch-db-list-schemas ((conn clutch-db-pg--connection))
  "Return visible schema names for PostgreSQL CONN."
  (clutch-db--translate-library-error pgsql-error
    (let ((result (clutch-db-pg--exec
                   conn
                   "SELECT schema_name FROM information_schema.schemata \
WHERE schema_name <> 'information_schema' \
  AND schema_name NOT LIKE 'pg\\_%' ESCAPE '\\' \
ORDER BY schema_name")))
      (mapcar #'car (clutch-db-pg--metadata-rows result)))))

(cl-defmethod clutch-db-current-schema ((conn clutch-db-pg--connection))
  "Return CONN's current schema and cache the effective path from the same reply.
Remember an empty schema too, until the search path may have changed."
  (unless (clutch-db-pg--connection-current-schema conn)
    (clutch-db--translate-library-error pgsql-error
      (let* ((sql (if (eq (clutch-db-backend-key conn) 'xtdb)
                      "SELECT current_schema()"
                    "SELECT current_schema(), current_schemas(true)"))
             (row (car (clutch-db-pg--metadata-rows (clutch-db-pg--exec conn sql)))))
        (setf (clutch-db-pg--connection-current-schema conn) (or (car row) 'none)
              (clutch-db-pg--connection-schemas conn) (cadr row)))))
  (let ((schema (clutch-db-pg--connection-current-schema conn)))
    (unless (eq schema 'none) schema)))

(cl-defmethod clutch-db-resolution-context ((conn clutch-db-pg--connection))
  "Return CONN's database and effective search path, including implicit schemas."
  (clutch-db-current-schema conn)
  (list (clutch-db-database conn) (clutch-db-pg--connection-schemas conn)))

(cl-defmethod clutch-db-metadata-scope ((conn clutch-db-pg--connection))
  "Use CONN's last reported effective search path to identify its metadata."
  (when-let* ((schemas (clutch-db-pg--connection-schemas conn)))
    `((search-path . ,schemas))))

(cl-defmethod clutch-db-set-current-schema ((conn clutch-db-pg--connection) schema)
  "Switch PostgreSQL CONN to SCHEMA via search_path."
  (clutch-db--translate-library-error pgsql-error
    (clutch-db-pg--set-search-path conn schema)))

(cl-defmethod clutch-db-namespace-switch-p ((_conn clutch-db-pg--connection) sql)
  "Return non-nil when the search_path may differ after SQL."
  (clutch-db-pg--namespace-statement-p sql))

(cl-defmethod clutch-db-update-namespace-params
    ((conn clutch-db-pg--connection) params)
  "Store PostgreSQL CONN's search_path in a copy of connection PARAMS.
A reconnect sets the whole path again: the current schema alone would
leave out the other schemas of a path such as alt, public.  The path is
asked for once, then remembered, as every buffer on CONN needs it.  An
open transaction can still undo it, and a lost connection would, so
PARAMS are returned as they are until the path is settled."
  (if (clutch-db-pg--connection-path-settled conn)
      (plist-put (copy-sequence params) :search-path
                 (or (clutch-db-pg--connection-search-path conn)
                     (setf (clutch-db-pg--connection-search-path conn)
                           (clutch-db--translate-library-error pgsql-error
                             (caar (clutch-db-pg--metadata-rows
                                    (clutch-db-pg--exec
                                     conn "SHOW search_path")))))))
    params))

(defconst clutch-db-pg--table-names-sql
  "SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename"
  "Query listing current-schema PostgreSQL tables.")

(defun clutch-db-pg--column-names-sql (table schema)
  "Return the column-name query for TABLE in optional SCHEMA."
  (format "SELECT column_name FROM information_schema.columns WHERE table_name = %s AND table_schema = %s ORDER BY ordinal_position"
          (pgsql-escape-literal table)
          (if schema (pgsql-escape-literal schema) "current_schema()")))

(defun clutch-db-pg--table-comment-sql (table schema)
  "Return the comment query for TABLE in optional SCHEMA."
  (format "SELECT obj_description(%s, 'pg_class')" (clutch-db-pg--relation table schema)))

(defun clutch-db-pg--metadata-async
    (conn sqls transform callback errback &optional continue background)
  "Run metadata SQLS asynchronously on PostgreSQL CONN when supported.
TRANSFORM maps the list of raw row lists to the result value delivered to
CALLBACK or ERRBACK.  CONTINUE defaults to a liveness check on CONN and
BACKGROUND defers while foreground work owns CONN.  Return non-nil when queued."
  (when (fboundp 'pgsql-exec-async)
    (clutch-db--metadata-request-series
     (lambda (sql outcome) (clutch-db-pg--send-metadata conn sql outcome background))
     sqls transform
     (clutch-db--metadata-outcome callback errback)
     (or continue (lambda () (clutch-db-live-p conn))))
    t))

(cl-defmethod clutch-db-refresh-schema-async
    ((conn clutch-db-pg--connection) callback &optional errback idle-delay)
  "Refresh PostgreSQL CONN's tables asynchronously after optional IDLE-DELAY.
Deliver the names to CALLBACK and failures to ERRBACK."
  (when (fboundp 'pgsql-exec-async)
    (if idle-delay
        (run-with-idle-timer idle-delay nil
                            (lambda () (clutch-db-refresh-schema-async conn callback errback)))
      (clutch-db-pg--metadata-async
       conn (list clutch-db-pg--table-names-sql)
       (lambda (results) (mapcar #'car (car results)))
       callback errback nil t))
    t))

(cl-defmethod clutch-db-list-tables ((conn clutch-db-pg--connection))
  "Return table names for the current PostgreSQL database on CONN."
  (clutch-db--translate-library-error pgsql-error
    (mapcar #'car (clutch-db-pg--metadata-rows
                   (clutch-db-pg--exec conn clutch-db-pg--table-names-sql)))))

(cl-defmethod clutch-db-list-columns-async
    ((conn clutch-db-pg--connection) table callback &optional errback schema _catalog)
  "Read TABLE's column names in SCHEMA on PostgreSQL CONN asynchronously."
  (clutch-db-pg--metadata-async
   conn (list (clutch-db-pg--column-names-sql table schema))
   (lambda (results) (mapcar #'car (car results)))
   callback errback nil t))

(cl-defmethod clutch-db-schema-tables-async
    ((conn clutch-db-pg--connection) schema callback &optional errback)
  "Fetch PostgreSQL table and view names in SCHEMA on CONN asynchronously."
  (clutch-db-pg--metadata-async
   conn (list (format "SELECT table_name FROM information_schema.tables WHERE table_schema = %s ORDER BY table_name"
                      (pgsql-escape-literal schema)))
   (lambda (results) (mapcar #'car (car results)))
   callback errback nil t))

(defun clutch-db-pg--table-entries (conn predicate)
  "Read table and view entries matching SQL PREDICATE on CONN."
  (clutch-db--translate-library-error pgsql-error
    (let ((result
           (clutch-db-pg--exec
            conn
            (concat "SELECT c.relname, CASE WHEN c.relkind = 'v' THEN 'VIEW' ELSE 'TABLE' END,
       obj_description(c.oid, 'pg_class'), n.nspname
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'v') AND "
                    predicate " ORDER BY c.relname, n.nspname"))))
      (mapcar
       (lambda (row)
         (pcase-let ((`(,name ,type ,comment ,schema) row))
           (list :name name
                 :type type
                 :schema schema
                 :source-schema schema
                 :comment (and (not (string-empty-p (or comment "")))
                               comment))))
       (clutch-db-pg--metadata-rows result)))))

(cl-defmethod clutch-db-list-table-entries
    ((conn clutch-db-pg--connection) &optional all-schemas)
  "Return table and view entries on CONN, across visible schemas if ALL-SCHEMAS."
  (clutch-db-pg--table-entries
   conn (if all-schemas
            "n.nspname IN (SELECT schema_name FROM information_schema.schemata
                           WHERE schema_name <> 'information_schema'
                             AND left(schema_name, 3) <> 'pg_')"
          "n.nspname = current_schema()")))

(cl-defmethod clutch-db-find-table-entry ((conn clutch-db-pg--connection) token)
  "Look up the relation named by SQL TOKEN on CONN."
  (car (clutch-db-pg--table-entries
        conn (concat "c.oid = " (clutch-db-pg--relation
                                 (clutch-db--source-table-name conn token)
                                 (clutch-db--source-table-schema conn token))))))

(cl-defmethod clutch-db-list-columns ((conn clutch-db-pg--connection) table)
  "Return column names for TABLE on PostgreSQL CONN."
  (clutch-db--translate-library-error pgsql-error
    (mapcar #'car (clutch-db-pg--metadata-rows
                   (clutch-db-pg--exec conn (clutch-db-pg--column-names-sql table nil))))))

(defun clutch-db-pg--object-sql (category &optional table schema)
  "Return the SQL for PostgreSQL object CATEGORY, or nil when unsupported.
TABLE limits index and trigger queries to one table in SCHEMA."
  (let ((scope (if schema (pgsql-escape-literal schema) "current_schema()")))
    (pcase category
      ('indexes
       (concat "SELECT i.schemaname, i.indexname, i.tablename, ix.indisunique
FROM pg_indexes i
JOIN pg_class c ON c.relname = i.indexname
JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = i.schemaname
JOIN pg_index ix ON ix.indexrelid = c.oid
WHERE i.schemaname = " scope
               (when table (concat " AND i.tablename = " (pgsql-escape-literal table)))
               "\nORDER BY i.tablename, i.indexname"))
      ('sequences "SELECT schemaname, sequencename, min_value, max_value, increment_by, last_value
FROM pg_sequences
WHERE schemaname = current_schema()
ORDER BY sequencename")
      ((or 'procedures 'functions)
       (format "SELECT n.nspname, p.proname, p.oid
FROM pg_proc p
JOIN pg_namespace n ON p.pronamespace = n.oid
WHERE n.nspname = current_schema()
  AND p.prokind = %s
ORDER BY p.proname"
               (pgsql-escape-literal (if (eq category 'procedures) "p" "f"))))
      ('triggers
       (concat "SELECT t.trigger_schema, t.trigger_name, t.event_object_table, t.event_manipulation,
        t.action_timing, pg_t.oid
FROM information_schema.triggers t
JOIN pg_class c ON c.relname = t.event_object_table
JOIN pg_namespace n ON n.oid = c.relnamespace
                   AND n.nspname = t.event_object_schema
JOIN pg_trigger pg_t ON pg_t.tgrelid = c.oid
                    AND pg_t.tgname = t.trigger_name
WHERE t.trigger_schema = " scope "
  AND NOT pg_t.tgisinternal"
               (when table (concat " AND t.event_object_table = " (pgsql-escape-literal table)))
               "\nORDER BY t.event_object_table, t.trigger_name")))))

(defun clutch-db-pg--object-rows (category rows)
  "Convert PostgreSQL object ROWS, including their schema, for CATEGORY."
  (if (eq category 'triggers)
      (let (entries)
        (dolist (row rows (nreverse entries))
          (pcase-let ((`(,schema ,name ,table ,event ,timing ,oid) row))
            (if-let* ((existing (cl-find-if
                                (lambda (entry)
                                  (and (equal (plist-get entry :name) name)
                                       (equal (plist-get entry :target-table) table)))
                                entries)))
                (unless (string-match-p (regexp-quote event) (plist-get existing :event))
                  (setf (plist-get existing :event)
                        (concat (plist-get existing :event) " OR " event)))
              (push (list :name name :type "TRIGGER" :schema schema :source-schema schema
                          :target-table table :event event :timing timing :status "ENABLED"
                          :identity (format "OID:%s" oid)) entries)))))
    (mapcar
     (lambda (row)
       (pcase-let ((`(,schema . ,values) row))
         (pcase category
           ('indexes
            (pcase-let ((`(,name ,table ,unique) values))
              (list :name name :type "INDEX" :schema schema :source-schema schema
                    :target-table table :unique unique)))
           ('sequences
            (pcase-let ((`(,name ,min ,max ,increment ,last) values))
              (list :name name :type "SEQUENCE" :schema schema :source-schema schema
                    :min min :max max :increment increment :last last)))
           ((or 'procedures 'functions)
            (pcase-let ((`(,name ,oid) values))
              (list :name name :type (if (eq category 'procedures) "PROCEDURE" "FUNCTION")
                    :schema schema :source-schema schema :identity (format "OID:%s" oid)))))))
     rows)))

(defun clutch-db-pg--objects (conn category &optional table schema)
  "Read PostgreSQL objects in CATEGORY on CONN, optionally for TABLE in SCHEMA."
  (clutch-db--translate-library-error pgsql-error
    (when-let* ((sql (clutch-db-pg--object-sql category table schema)))
      (clutch-db-pg--object-rows category
       (clutch-db-pg--metadata-rows (clutch-db-pg--exec conn sql))))))

(cl-defmethod clutch-db-list-objects ((conn clutch-db-pg--connection) category)
  "Return object entry plists for CATEGORY on PostgreSQL CONN."
  (clutch-db-pg--objects conn category))

(cl-defmethod clutch-db-table-objects
    ((conn clutch-db-pg--connection) table category &optional schema _catalog)
  "Return TABLE's PostgreSQL indexes or triggers in SCHEMA on CONN for CATEGORY."
  (clutch-db-pg--objects conn category table schema))

(cl-defmethod clutch-db-list-objects-async
    ((conn clutch-db-pg--connection) category callback &optional errback)
  "Read object CATEGORY on PostgreSQL CONN without waiting for network I/O."
  (clutch-db-pg--metadata-async
   conn (when-let* ((sql (clutch-db-pg--object-sql category))) (list sql))
   (lambda (results) (clutch-db-pg--object-rows category (car results)))
   callback errback nil t))

(defun clutch-db-pg--entry-schema-sql (entry)
  "Return SQL expression for PostgreSQL object ENTRY's schema."
  (let ((schema (or (plist-get entry :schema)
                    (plist-get entry :source-schema))))
    (if (and schema (not (string-empty-p schema)))
        (pgsql-escape-literal schema)
      "current_schema()")))

(cl-defmethod clutch-db-object-details ((conn clutch-db-pg--connection) entry)
  "Return detail plists for PostgreSQL object ENTRY on CONN."
  (clutch-db--translate-library-error pgsql-error
    (pcase (upcase (or (plist-get entry :type) ""))
        ("INDEX"
         (let* ((result
                 (clutch-db-pg--exec
                  conn
                  (format "SELECT a.attname, k.ordinality,
       CASE WHEN ((pi.indoption::int2[])[k.ordinality] & 1) = 1
            THEN 'DESC' ELSE 'ASC' END AS descend
FROM pg_class idx
JOIN pg_namespace n ON n.oid = idx.relnamespace
JOIN pg_index pi ON pi.indexrelid = idx.oid
JOIN LATERAL unnest(pi.indkey) WITH ORDINALITY AS k(attnum, ordinality) ON true
JOIN pg_attribute a ON a.attrelid = pi.indrelid AND a.attnum = k.attnum
WHERE idx.relkind IN ('i', 'I')
  AND idx.relname = %s
  AND n.nspname = %s
ORDER BY k.ordinality"
                          (pgsql-escape-literal (plist-get entry :name))
                          (clutch-db-pg--entry-schema-sql entry)))))
           (mapcar
            (lambda (row)
              (pcase-let ((`(,name ,position ,descend) row))
                (list :name name :position position :descend descend)))
            (clutch-db-pg--metadata-rows result))))
        ((or "PROCEDURE" "FUNCTION")
         (let* ((oid (substring (plist-get entry :identity) 4))
                (sql (concat
                      "SELECT name, type, mode, position FROM ("
                      (if (string= (upcase (plist-get entry :type)) "FUNCTION")
                          (format "SELECT NULL::text AS name,
       pg_catalog.format_type(p.prorettype, NULL) AS type,
       'RETURN' AS mode, 0 AS position
FROM pg_proc p
WHERE p.oid = %s
UNION ALL " oid)
                        "")
                      (format "SELECT (p.proargnames::text[])[s.n] AS name,
       pg_catalog.format_type(COALESCE((p.proallargtypes)[s.n],
                                       (p.proargtypes::oid[])[s.n]), NULL) AS type,
       CASE COALESCE((p.proargmodes::text[])[s.n], 'i')
         WHEN 'i' THEN 'IN'
         WHEN 'o' THEN 'OUT'
         WHEN 'b' THEN 'INOUT'
         WHEN 'v' THEN 'VARIADIC'
         WHEN 't' THEN 'TABLE'
         ELSE 'IN'
       END AS mode,
       s.n AS position
FROM pg_proc p
JOIN LATERAL generate_subscripts(COALESCE(p.proallargtypes,
                                          p.proargtypes::oid[]), 1) AS s(n) ON true
WHERE p.oid = %s) args
ORDER BY position" oid)))
                (result (clutch-db-pg--exec conn sql)))
           (mapcar
            (lambda (row)
              (pcase-let ((`(,name ,type ,mode ,position) row))
                (list :name name :type type :mode mode :position position)))
            (clutch-db-pg--metadata-rows result))))
      (_ nil))))

(cl-defmethod clutch-db-object-definition ((conn clutch-db-pg--connection) entry)
  "Return definition or source text for PostgreSQL object ENTRY on CONN."
  (clutch-db--translate-library-error pgsql-error
    (let ((type (upcase (or (plist-get entry :type) "")))
          (name (plist-get entry :name)))
      (pcase type
        ("TABLE"
         (let* ((schema (or (plist-get entry :schema)
                            (plist-get entry :source-schema)))
                (result (clutch-db-pg--exec
                         conn
                         ;; Give custom types a fixed qualified name while
                         ;; keeping format_type's modifiers and array suffix.
                         ;; Drop optional quotes on ordinary built-in names.
                         (format "SELECT c.column_name,
       CASE WHEN n.nspname <> 'pg_catalog'
            THEN pg_catalog.format('\"%%s\".\"%%s\"%%s',
                   pg_catalog.replace(n.nspname, '\"', '\"\"'),
                   pg_catalog.replace(typ.name, '\"', '\"\"'),
                   pg_catalog.substr(typ.rendered,
                     pg_catalog.length(pg_catalog.format_type(typ.oid, NULL)) + 1))
            WHEN pg_catalog.left(typ.rendered, pg_catalog.length(typ.name) + 2)
                   = '\"' || typ.name || '\"'
                 AND typ.name ~ '^[a-z_][a-z_0-9]*$'
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_get_keywords() k
                                  WHERE k.word = typ.name AND k.catcode <> 'U')
            THEN typ.name || pg_catalog.substr(typ.rendered, pg_catalog.length(typ.name) + 3)
            ELSE typ.rendered
       END,
       c.column_default, c.is_nullable
FROM information_schema.tables t
LEFT JOIN information_schema.columns c USING (table_catalog, table_schema, table_name)
LEFT JOIN pg_catalog.pg_attribute a
  ON a.attrelid = pg_catalog.to_regclass(pg_catalog.format('%%I.%%I', t.table_schema, t.table_name))
 AND a.attnum = c.ordinal_position
LEFT JOIN pg_catalog.pg_type y ON y.oid = a.atttypid
LEFT JOIN pg_catalog.pg_type e
  ON e.oid = y.typelem AND e.typarray = y.oid AND y.typstorage <> 'p'
LEFT JOIN pg_catalog.pg_namespace n ON n.oid = COALESCE(e.typnamespace, y.typnamespace)
CROSS JOIN LATERAL (SELECT COALESCE(e.oid, y.oid) AS oid,
                          COALESCE(e.typname, y.typname) AS name,
                          pg_catalog.format_type(a.atttypid, a.atttypmod) AS rendered) typ
WHERE t.table_name = %s AND t.table_schema = %s AND t.table_type IN ('BASE TABLE', 'LOCAL TEMPORARY')
ORDER BY c.ordinal_position"
                                 (pgsql-escape-literal name)
                                 (if schema (pgsql-escape-literal schema)
                                   "current_schema()"))))
                (rows (clutch-db-pg--metadata-rows result)))
           (when rows
             (format "CREATE TABLE %s (\n%s\n);"
                     (pgsql-escape-identifier name)
                     (mapconcat #'clutch-db-pg--format-column-ddl
                                (seq-filter #'car rows) ",\n")))))
        ((or "PROCEDURE" "FUNCTION")
         (let ((oid (substring (plist-get entry :identity) 4)))
           (caar (clutch-db-pg--metadata-rows
                  (clutch-db-pg--exec
                   conn (format "SELECT pg_get_functiondef(%s::oid)" oid))))))
        ("TRIGGER"
         (let ((oid (substring (plist-get entry :identity) 4)))
           (caar (clutch-db-pg--metadata-rows
                  (clutch-db-pg--exec
                   conn
                   (format "SELECT pg_get_triggerdef(%s::oid, true)" oid))))))
        ("INDEX"
         (caar (clutch-db-pg--metadata-rows
                (clutch-db-pg--exec
                 conn
                 (format "SELECT pg_get_indexdef(idx.oid)
FROM pg_class idx
JOIN pg_namespace n ON n.oid = idx.relnamespace
WHERE idx.relkind IN ('i', 'I')
  AND idx.relname = %s
  AND n.nspname = %s"
                         (pgsql-escape-literal name)
                         (clutch-db-pg--entry-schema-sql entry))))))
        ("VIEW"
         (caar (clutch-db-pg--metadata-rows
                (clutch-db-pg--exec
                 conn
                 (format "SELECT format('CREATE OR REPLACE VIEW %%I.%%I AS', schemaname, viewname) || E'\n' ||
       pg_catalog.pg_get_viewdef(pg_catalog.to_regclass(format('%%I.%%I', schemaname, viewname)), true)
FROM pg_views
WHERE schemaname = %s
  AND viewname = %s"
                         (clutch-db-pg--entry-schema-sql entry)
                         (pgsql-escape-literal name))))))
        ("SEQUENCE"
         (caar (clutch-db-pg--metadata-rows
                (clutch-db-pg--exec
                 conn
                 (format "SELECT format(
  'CREATE SEQUENCE %%I.%%I INCREMENT BY %%s MINVALUE %%s MAXVALUE %%s START WITH %%s;',
  schemaname, sequencename, increment_by, min_value, max_value, start_value)
FROM pg_sequences
WHERE schemaname = %s
  AND sequencename = %s"
                         (clutch-db-pg--entry-schema-sql entry)
                         (pgsql-escape-literal name))))))
        (_ nil)))))

(cl-defmethod clutch-db-table-comment ((conn clutch-db-pg--connection) table &optional schema)
  "Return TABLE's comment in SCHEMA on PostgreSQL CONN, or nil if empty."
  (clutch-db--translate-library-error pgsql-error
    (let ((comment (caar (clutch-db-pg--metadata-rows
                          (clutch-db-pg--exec conn (clutch-db-pg--table-comment-sql table schema))))))
      (unless (string-empty-p (or comment "")) comment))))

(cl-defmethod clutch-db-table-comment-async
    ((conn clutch-db-pg--connection) table callback &optional errback)
  "Read TABLE's comment on PostgreSQL CONN without blocking."
  (clutch-db-pg--metadata-async
   conn (list (clutch-db-pg--table-comment-sql table nil))
   (lambda (results)
     (let ((comment (caar (car results))))
       (unless (string-empty-p (or comment "")) comment)))
   callback errback nil t))

(defun clutch-db-pg--primary-key-sql (table schema)
  "Build the metadata query for TABLE in SCHEMA."
  (format "SELECT a.attname
FROM (SELECT i.indrelid, i.indkey::smallint[] AS key_array,
             generate_subscripts(i.indkey::smallint[], 1) AS ord
      FROM pg_index i
      WHERE i.indrelid = %s AND i.indisprimary) pk
JOIN pg_attribute a
  ON a.attrelid = pk.indrelid AND a.attnum = pk.key_array[pk.ord]
ORDER BY pk.ord"
          (clutch-db-pg--relation table schema)))

(defun clutch-db-pg--foreign-key-sql (table schema)
  "Build the metadata query for TABLE in SCHEMA."
  (format "SELECT
    a.attname,
    rc.relname AS referenced_table,
    ra.attname AS referenced_column,
    rn.nspname AS referenced_schema,
    con.conname
FROM pg_constraint con
CROSS JOIN LATERAL unnest(con.conkey, con.confkey)
    WITH ORDINALITY AS k(attnum, refattnum, ord)
JOIN pg_attribute a
    ON a.attrelid = con.conrelid AND a.attnum = k.attnum
JOIN pg_class rc ON rc.oid = con.confrelid
JOIN pg_namespace rn ON rn.oid = rc.relnamespace
JOIN pg_attribute ra
    ON ra.attrelid = con.confrelid AND ra.attnum = k.refattnum
WHERE con.contype = 'f'
    AND con.conrelid = %s
ORDER BY con.conname, k.ord"
          (clutch-db-pg--relation table schema)))

(defun clutch-db-pg--referencing-key-sql (table schema)
  "Build the metadata query for TABLE in SCHEMA."
  (format "SELECT
    c.relname,
    n.nspname,
    a.attname,
    ra.attname AS referenced_column,
    con.conname
FROM pg_constraint con
CROSS JOIN LATERAL unnest(con.conkey, con.confkey)
    WITH ORDINALITY AS k(attnum, refattnum, ord)
JOIN pg_class c ON c.oid = con.conrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a
    ON a.attrelid = con.conrelid AND a.attnum = k.attnum
JOIN pg_attribute ra
    ON ra.attrelid = con.confrelid AND ra.attnum = k.refattnum
WHERE con.contype = 'f'
    AND con.conparentid = 0
    AND con.confrelid = %s
ORDER BY n.nspname, c.relname, con.conname, k.ord"
          (clutch-db-pg--relation table schema)))

(defun clutch-db-pg--column-details-sql (table schema)
  "Build the metadata query for TABLE in SCHEMA."
  (format "SELECT c.column_name, c.data_type, c.udt_name, c.is_nullable, \
c.character_maximum_length, c.numeric_precision, c.numeric_scale, \
c.column_default, \
CASE WHEN c.is_generated = 'ALWAYS' OR c.identity_generation = 'ALWAYS' THEN 'ALWAYS' \
WHEN c.is_identity = 'YES' THEN 'YES' END, \
col_description(pc.oid, a.attnum) \
FROM information_schema.columns c \
JOIN pg_class pc ON pc.relname = c.table_name \
JOIN pg_namespace pn ON pn.oid = pc.relnamespace \
  AND pn.nspname = c.table_schema \
JOIN pg_attribute a ON a.attrelid = pc.oid AND a.attname = c.column_name \
WHERE pc.oid = %s \
ORDER BY c.ordinal_position"
          (clutch-db-pg--relation table schema)))

(defun clutch-db-pg--foreign-key-values (rows)
  "Decode metadata ROWS into key columns."
  (mapcar
   (lambda (row)
     (pcase-let ((`(,col-name ,ref-table ,ref-column ,ref-schema
                              ,constraint)
                  row))
       (cons col-name
             (list :ref-table ref-table :ref-column ref-column
                   :ref-schema ref-schema :constraint constraint))))
   rows))

(defun clutch-db-pg--referencing-key-values (rows)
  "Decode metadata ROWS into key columns."
  (mapcar
   (lambda (row)
     (pcase-let ((`(,ref-table ,ref-schema ,column ,ref-column ,constraint)
                  row))
       (list :table ref-table :schema ref-schema :column column
             :ref-column ref-column :constraint constraint)))
   rows))

(cl-defmethod clutch-db-primary-key-columns ((conn clutch-db-pg--connection) table
                                             &optional schema _catalog)
  "Return primary key column names for TABLE in SCHEMA on PostgreSQL CONN."
  (clutch-db--translate-library-error pgsql-error
    (let ((result (clutch-db-pg--exec
                   conn
                   (clutch-db-pg--primary-key-sql table schema))))
      (mapcar #'car (clutch-db-pg--metadata-rows result)))))

(cl-defmethod clutch-db-row-identity-candidates ((conn clutch-db-pg--connection) table
                                                 &optional schema _catalog)
  "Return row identity candidates for TABLE in SCHEMA on PostgreSQL CONN."
  (or (cl-call-next-method)
      (clutch-db-pg--unique-not-null-identities conn table schema)
      (when-let* ((ctid (clutch-db-pg--ctid-identity conn table schema)))
        (list ctid))))

;;;; Plans

(cl-defmethod clutch-db-plan-sql ((_conn clutch-db-pg--connection) sql analyze)
  "Return SQL asking PostgreSQL for the plan of SQL, measured when ANALYZE."
  (clutch-db-postgres-plan-sql sql analyze))

(cl-defmethod clutch-db-plan ((_conn clutch-db-pg--connection) result)
  "Return the plan PostgreSQL reported as JSON in RESULT."
  (clutch-db-postgres-plan (caar (clutch-db-result-rows result))))

(cl-defmethod clutch-db-foreign-keys ((conn clutch-db-pg--connection) table
                                      &optional schema _catalog)
  "Return foreign key info for TABLE in SCHEMA on PostgreSQL CONN.
Each column is paired with the column it references, in the order of
its constraint, and :ref-schema names the referenced table's schema.
The catalogs, unlike the information schema, show every key to a user
who can read TABLE, whoever owns the tables it references."
  (clutch-db--translate-library-error pgsql-error
    (let* ((sql (clutch-db-pg--foreign-key-sql table schema))
           (result (clutch-db-pg--exec conn sql)))
      (clutch-db-pg--foreign-key-values (clutch-db-pg--metadata-rows result)))))

(cl-defmethod clutch-db-referencing-keys ((conn clutch-db-pg--connection) table
                                          &optional schema _catalog)
  "Return the foreign keys that reference TABLE in SCHEMA on PostgreSQL CONN.
A key declared on a partitioned table is reported once, not again for
each partition that inherits it."
  (clutch-db--translate-library-error pgsql-error
    (let* ((sql (clutch-db-pg--referencing-key-sql table schema))
           (result (clutch-db-pg--exec conn sql)))
      (clutch-db-pg--referencing-key-values (clutch-db-pg--metadata-rows result)))))

(cl-defmethod clutch-db-column-details ((conn clutch-db-pg--connection) table
                                        &optional schema _catalog)
  "Return detailed column info for TABLE in SCHEMA on PostgreSQL CONN."
  (clutch-db--translate-library-error pgsql-error
    (let* ((col-result
            (clutch-db-pg--exec
             conn
             (clutch-db-pg--column-details-sql table schema)))
           (col-rows (clutch-db-pg--metadata-rows col-result))
           (namespace (clutch-db--namespace-arguments schema nil))
           (pk-cols  (apply #'clutch-db-primary-key-columns conn table namespace))
           (fks      (apply #'clutch-db-foreign-keys conn table namespace)))
      (mapcar (lambda (row) (clutch-db-pg--column-details-row row pk-cols fks))
              col-rows))))

(defun clutch-db-pg--send-metadata (conn sql callback &optional background)
  "Send metadata SQL on CONN, delivering raw rows and error to CALLBACK.
BACKGROUND requests also defer while foreground work owns the connection."
  (let ((client (clutch-db-pg--connection-client conn)))
    (unless (or (pgsql-busy-p client)
                (and background (clutch-db--foreground-busy-p conn)))
      (pgsql-exec-async
       client sql
       (lambda (result error)
         (funcall callback (and result (clutch-db-pg--metadata-rows result)) error)))
      t)))

(cl-defmethod clutch-db-foreign-keys-async
    ((conn clutch-db-pg--connection) table callback &optional errback schema _catalog)
  "Read TABLE's outgoing keys in SCHEMA on PostgreSQL CONN asynchronously."
  (clutch-db-pg--metadata-async
   conn (list (clutch-db-pg--foreign-key-sql table schema))
   (lambda (results) (clutch-db-pg--foreign-key-values (car results)))
   callback errback nil t))

(defun clutch-db-pg--column-metadata-async (conn table schema outcome continue &optional background)
  "Read TABLE columns and key metadata on CONN in SCHEMA asynchronously.
Deliver OUTCOME while CONTINUE allows requests, retaining keys for ER.
BACKGROUND defers dispatch while foreground work owns the connection."
  (clutch-db--metadata-request-series
   (lambda (sql outcome) (clutch-db-pg--send-metadata conn sql outcome background))
   (list (clutch-db-pg--primary-key-sql table schema)
         (clutch-db-pg--foreign-key-sql table schema)
         (clutch-db-pg--column-details-sql table schema))
   (pcase-lambda (`(,primary ,foreign ,columns))
     (let ((primary (mapcar #'car primary))
           (foreign (clutch-db-pg--foreign-key-values foreign)))
       (list :columns
             (mapcar (lambda (row) (clutch-db-pg--column-details-row row primary foreign)) columns)
             :foreign-keys foreign)))
   outcome continue))

(cl-defmethod clutch-db-column-details-async
    ((conn clutch-db-pg--connection) table callback &optional errback schema _catalog)
  "Read TABLE's column details in SCHEMA on CONN asynchronously."
  (when (fboundp 'pgsql-exec-async)
    (clutch-db-pg--column-metadata-async
     conn table schema
     (lambda (metadata error)
       (funcall (clutch-db--metadata-outcome callback errback)
                (plist-get metadata :columns) error))
     (lambda () (clutch-db-live-p conn)) t)
    t))

(cl-defmethod clutch-db-referencing-keys-async
  ((conn clutch-db-pg--connection) table callback &optional errback schema _catalog continue)
  "Read PostgreSQL TABLE's incoming keys on CONN without blocking."
  (clutch-db-pg--metadata-async
   conn (list (clutch-db-pg--referencing-key-sql table schema))
   (lambda (rows) (clutch-db-pg--referencing-key-values (car rows)))
   callback errback continue))

(cl-defmethod clutch-db-table-relations-async
    ((conn clutch-db-pg--connection) table callback &optional errback schema _catalog continue)
  "Read TABLE's columns and relations in SCHEMA on CONN asynchronously."
  (when (fboundp 'pgsql-exec-async)
    (clutch-db--table-relations-async
     #'clutch-db-pg--column-metadata-async conn table schema callback errback continue)))

;;;; Re-entrancy guard

(cl-defmethod clutch-db-request-in-flight-p ((conn clutch-db-pg--connection))
  "Return non-nil while PostgreSQL CONN has a request in flight."
  (pgsql-busy-p (clutch-db-pg--connection-client conn)))

(cl-defmethod clutch-db-busy-p ((conn clutch-db-pg--connection))
  "Return non-nil if PostgreSQL CONN is executing a query."
  (pgsql-busy-p (clutch-db-pg--connection-client conn)))

;;;; Metadata methods

(cl-defmethod clutch-db-user ((conn clutch-db-pg--connection))
  "Return the user for PostgreSQL CONN."
  (pgsql-user (clutch-db-pg--connection-client conn)))

(cl-defmethod clutch-db-host ((conn clutch-db-pg--connection))
  "Return the host for PostgreSQL CONN."
  (pgsql-host (clutch-db-pg--connection-client conn)))

(cl-defmethod clutch-db-port ((conn clutch-db-pg--connection))
  "Return the port for PostgreSQL CONN."
  (pgsql-port (clutch-db-pg--connection-client conn)))

(cl-defmethod clutch-db-database ((conn clutch-db-pg--connection))
  "Return the database for PostgreSQL CONN."
  (pgsql-database (clutch-db-pg--connection-client conn)))

;;;; XTDB

;; XTDB 2 speaks the PostgreSQL wire protocol, so the xtdb backend is this
;; adapter with the methods below overridden where XTDB differs: its
;; catalog has no comment functions and no array casts, every table is
;; keyed by _id, it reports its own column types, and json for a result
;; column that PostgreSQL has no type for, it needs typed DML parameters,
;; it reports no affected-row counts, it has no savepoints, and it has no
;; objects but tables and no schema to switch to.

(cl-defstruct (clutch-db-pg--xtdb-connection
               (:include clutch-db-pg--connection)
               (:constructor clutch-db-pg--make-xtdb-connection)
               (:copier nil))
  "Clutch-owned state for one XTDB connection over pgsql.el.")

(defun clutch-db-pg-xtdb-connect (params)
  "Connect to XTDB using PARAMS, which take the PostgreSQL keys.
XTDB cannot switch its current schema, so PARAMS may set neither :schema
nor :search-path."
  (when (or (plist-get params :schema) (plist-get params :search-path))
    (user-error
     "XTDB cannot switch its current schema; remove :schema and :search-path"))
  (clutch-db-pg-connect params #'clutch-db-pg--make-xtdb-connection))

(cl-defmethod clutch-db-backend-key ((_conn clutch-db-pg--xtdb-connection))
  "Return the registered backend key for XTDB connections."
  'xtdb)

(cl-defmethod clutch-db-pg--ensure-foreground-transaction
    ((conn clutch-db-pg--xtdb-connection) sql)
  "Open a Manual transaction on XTDB CONN only for SQL that writes.
XTDB cannot mix queries and DML in a transaction.  A normal read stays
outside one, so it cannot make the next write's transaction read-only.
An ASSERT opens one too, since it guards the writes after it in the
same transaction.  Explicit transaction control is left to SQL."
  (let ((dialect (clutch-db-connection-sql-dialect conn)))
    (when (and (clutch-db-pg--connection-manual-commit conn)
               (or (clutch-db-sql-modifies-data-p sql dialect)
                   (clutch-db-sql-starts-with-keyword-p sql '("ASSERT") dialect))
               (not (clutch-db-pg--transaction-control-query-p sql dialect))
               (not (clutch-db-pg--tx-open-p conn)))
      (clutch-db-pg--exec conn "BEGIN READ WRITE"))))

(cl-defmethod clutch-db-busy-p ((conn clutch-db-pg--xtdb-connection))
  "Return non-nil when metadata must wait for XTDB CONN.
A running query or open transaction prevents metadata queries.
Even a transaction that has not chosen its type must be left alone:
the first catalog query would otherwise make it read-only."
  (or (cl-call-next-method) (clutch-db-pg--tx-open-p conn)))

(cl-defmethod clutch-db-namespace-switch-p
    ((_conn clutch-db-pg--xtdb-connection) _sql)
  "Return nil, since XTDB has no search_path to switch."
  nil)

(cl-defmethod clutch-db-stream-rows-async ((_conn clutch-db-pg--xtdb-connection) &rest _)
  "Use XTDB's paged grid export."
  nil)

(cl-defmethod clutch-db-delimited-export-async
    ((_conn clutch-db-pg--xtdb-connection) &rest _)
  "Return nil, since XTDB does not run COPY."
  nil)

(cl-defmethod clutch-db-resolution-context ((conn clutch-db-pg--xtdb-connection))
  "Return XTDB CONN's database and current schema, as it has no search_path."
  (list (clutch-db-database conn) (clutch-db-current-schema conn)))

(defconst clutch-db-pg--xtdb-types
  '((:utf8 "text" "text")
    (:i64 "bigint" "int8")
    (:i32 "integer" "int4")
    (:i16 "smallint" "int2")
    (:f64 "double precision" "float8")
    (:f32 "real" "float4")
    (:bool "boolean" "bool")
    (:decimal "numeric" "numeric")
    (:date "date" "date")
    (:instant "timestamp with time zone" "timestamptz")
    (:timestamp-tz "timestamp with time zone" "timestamptz")
    (:timestamp-local "timestamp without time zone" "timestamp")
    (:time-local "time without time zone" "time")
    (:uuid "uuid" "uuid")
    (:varbinary "bytea" "bytea"))
  "XTDB base types with their PostgreSQL type and parameter type names.
XTDB stores a parameter with the type it is sent as, so a column keeps its
own type only when each parameter names the matching one.")

(defconst clutch-db-pg--xtdb-system-columns
  '("_system_from" "_system_to" "_valid_from" "_valid_to")
  "Columns that XTDB maintains for every row.
No UPDATE may set them, though an INSERT may set _valid_from and _valid_to.")

(defun clutch-db-pg--xtdb-base-types (type)
  "Return the base type keywords of XTDB TYPE, as read from its printed form.
A nullable type such as [:? :date :day] has the type after `:?', and a
union has the base types of each member.  The :null that a union gains
when a NULL is stored only makes the column nullable, so it has none."
  (cond
   ((eq type :null) nil)
   ((keywordp type) (list type))
   ((and (vectorp type) (> (length type) 0))
    (pcase (aref type 0)
      (:? (and (> (length type) 1)
               (clutch-db-pg--xtdb-base-types (aref type 1))))
      (:union (mapcan #'clutch-db-pg--xtdb-base-types (cdr (append type nil))))
      (head (list head))))))

(defconst clutch-db-pg--xtdb-integer-ranges
  '(("int8" -9223372036854775808 9223372036854775807)
    ("int4" -2147483648 2147483647)
    ("int2" -32768 32767))
  "XTDB's integer parameter types with the least and greatest value each holds.")

(defconst clutch-db-pg--xtdb-fraction-types '("numeric" "float8" "float4")
  "XTDB's other number parameter types, the decimal type before the floats.")

(defun clutch-db-pg--xtdb-pg-type (xtdb-type)
  "Return (DATA-TYPE PARAMETER-TYPE) for the printed XTDB-TYPE, or nil.
A union maps when all of its members map to the same type.  A union of
number types has no DATA-TYPE, and its PARAMETER-TYPE is the list of its
members' types, of which each value takes one that holds it."
  (let* ((type (condition-case nil (car (read-from-string xtdb-type))
                 (error nil)))
         (mapped (delete-dups
                  (mapcar (lambda (base)
                            (cdr (assq base clutch-db-pg--xtdb-types)))
                          (clutch-db-pg--xtdb-base-types type)))))
    (cond
     ((null (cdr mapped)) (car mapped))
     ((cl-every (lambda (pg-type)
                  (let ((name (cadr pg-type)))
                    (or (assoc name clutch-db-pg--xtdb-integer-ranges)
                        (member name clutch-db-pg--xtdb-fraction-types))))
                mapped)
      (list nil (mapcar #'cadr mapped))))))

(defun clutch-db-pg--xtdb-number-type (value types)
  "Return the type among number TYPES that can hold VALUE, or nil.
An integer takes an integer type whose range holds it.  Any other number,
and an integer no such type holds, takes the decimal type, which keeps
every digit, before a float, which rounds.  NULL takes any of TYPES, and a
value that is no number takes none, which XTDB refuses."
  (let ((text (cond ((numberp value) (number-to-string value))
                    ((stringp value) (string-trim value)))))
    (cl-find-if
     (lambda (type) (member type types))
     (cond
      ((null value) types)
      ((not (and text (string-match-p clutch-db-number-regexp text))) nil)
      (t (append
          (and (string-match-p "\\`[+-]?[0-9]+\\'" text)
               (let ((number (string-to-number text)))
                 (cl-loop for (type least greatest)
                          in clutch-db-pg--xtdb-integer-ranges
                          when (<= least number greatest) collect type)))
          clutch-db-pg--xtdb-fraction-types))))))

(cl-defmethod clutch-db-pg--result-columns ((_conn clutch-db-pg--xtdb-connection)
                                           _pg-columns)
  "Return result columns, dropping the type of XTDB's json columns.
XTDB reports a column as json when PostgreSQL has no type for it, such as
a time or a union, and stores a json parameter as the value it decodes to.
A staged value for such a column takes its type from the column details
instead, or has none and is refused."
  (mapcar (lambda (column)
            (if (equal (plist-get column :backend-type) "json")
                (list :name (plist-get column :name))
              column))
          (cl-call-next-method)))

(cl-defmethod clutch-db-primary-key-columns ((_conn clutch-db-pg--xtdb-connection)
                                            _table &optional _schema _catalog)
  "Return _id, the key of every XTDB table."
  (list "_id"))

(cl-defmethod clutch-db-column-details ((conn clutch-db-pg--xtdb-connection) table
                                        &optional _schema _catalog)
  "Return detailed column info for TABLE on XTDB CONN.
Column types map to the PostgreSQL types that XTDB parameters take, so a
staged value is sent with its column's type; a type that does not map keeps
its XTDB name and no parameter type, which XTDB then refuses.  A union of
number types keeps its XTDB name too, with the list of its members' types
as the parameter type.  A row may omit any column but _id, so every other
column is nullable."
  (clutch-db--translate-library-error pgsql-error
    (let ((result (clutch-db-pg--exec
                   conn
                   (format "SELECT column_name, data_type
FROM information_schema.columns
WHERE table_name = %s AND table_schema = current_schema()
ORDER BY ordinal_position"
                           (pgsql-escape-literal table)))))
      (mapcar
       (lambda (row)
         (pcase-let* ((`(,name ,xtdb-type) row)
                      (`(,data-type ,parameter-type)
                       (clutch-db-pg--xtdb-pg-type xtdb-type))
                      (detail
                       (clutch-db-pg--column-details-row
                        (list name (or data-type xtdb-type) parameter-type
                              (if (equal name "_id") "NO" "YES")
                              nil nil nil nil
                              (and (member name clutch-db-pg--xtdb-system-columns)
                                   "ALWAYS")
                              nil)
                        '("_id") nil)))
           ;; The details row takes a single type name only.
           (if (consp parameter-type)
               (plist-put detail :backend-type parameter-type)
             detail)))
       (clutch-db-pg--metadata-rows result)))))

(cl-defmethod clutch-db-list-table-entries ((conn clutch-db-pg--xtdb-connection) &optional _all-schemas)
  "Return table entry plists for the current XTDB schema on CONN.
XTDB has no table comments."
  (let ((schema (clutch-db-current-schema conn)))
    (mapcar (lambda (name)
              (list :name name :type "TABLE"
                    :schema schema :source-schema schema))
            (clutch-db-list-tables conn))))

(clutch-db--define-idle-metadata-methods clutch-db-pg--xtdb-connection "XTDB")

(cl-defmethod clutch-db-list-columns-async
    ((conn clutch-db-pg--xtdb-connection) table callback &optional errback schema catalog)
  "Read XTDB TABLE's fields on CONN with the existing metadata fallback."
  (if schema
      (cl-call-next-method conn table callback errback schema catalog)
    (clutch-db--schedule-idle-metadata-call
     conn callback errback #'clutch-db-list-columns nil table)))

(cl-defmethod clutch-db-table-comment ((_conn clutch-db-pg--xtdb-connection) _table
                                       &optional _schema)
  "Return nil, since XTDB has no table comments."
  nil)

(cl-defmethod clutch-db-foreign-keys ((_conn clutch-db-pg--xtdb-connection) _table
                                      &optional _schema _catalog)
  "Return nil, since XTDB has no foreign keys."
  nil)

(cl-defmethod clutch-db-table-relations-async
  ((_conn clutch-db-pg--xtdb-connection) _table _callback
   &optional _errback _schema _catalog _continue)
  "Use XTDB's existing metadata methods instead of PostgreSQL catalogs."
  nil)

(cl-defmethod clutch-db-referencing-keys-async
  ((_conn clutch-db-pg--xtdb-connection) _table _callback
   &optional _errback _schema _catalog _continue)
  "Use XTDB's existing metadata methods instead of PostgreSQL catalogs."
  nil)

(cl-defmethod clutch-db-referencing-keys ((_conn clutch-db-pg--xtdb-connection)
                                          _table &optional _schema _catalog)
  "Return nil, since XTDB has no foreign keys."
  nil)

(cl-defmethod clutch-db-plan-sql ((_conn clutch-db-pg--xtdb-connection) _sql
                                  _analyze)
  "Return nil, since XTDB reports no PostgreSQL JSON plan."
  nil)

(cl-defmethod clutch-db-list-objects ((_conn clutch-db-pg--xtdb-connection) _category)
  "Return nil, since XTDB has no indexes, sequences, routines or triggers."
  nil)

(cl-defmethod clutch-db-table-objects
    ((_conn clutch-db-pg--xtdb-connection) _table _category &optional _schema _catalog)
  "XTDB has no PostgreSQL indexes or triggers."
  nil)

(cl-defmethod clutch-db-list-schemas ((_conn clutch-db-pg--xtdb-connection))
  "Return nil, since XTDB cannot switch its current schema."
  nil)

(cl-defmethod clutch-db-execute-params ((conn clutch-db-pg--xtdb-connection)
                                        sql params)
  "Execute SQL with PARAMS on XTDB CONN, leaving its affected-row count unknown.
XTDB reports zero rows for every INSERT, UPDATE and DELETE, so a staged
UPDATE or DELETE cannot be checked against its one row.  A parameter for a
union of number types, whose type is a list, takes a member that holds
its value."
  (let ((result
         (cl-call-next-method
          conn sql
          (mapcar (lambda (param)
                    (let ((type (clutch-db-param-type param))
                          (value (clutch-db-param-value param)))
                      (if (consp type)
                          (clutch-db-typed-param
                           value (clutch-db-pg--xtdb-number-type value type))
                        param)))
                  params))))
    (setf (clutch-db-result-affected-rows result) nil)
    result))

(cl-defmethod clutch-db-call-with-atomic-batch
    ((conn clutch-db-pg--xtdb-connection) _function)
  "Run a staged batch in a transaction on XTDB CONN.
Manual mode would run it inside the user's transaction through a
savepoint, which XTDB lacks, so it is refused there."
  (when (clutch-db-manual-commit-p conn)
    (user-error
     "XTDB has no savepoints; switch to Auto mode to submit staged changes"))
  (cl-call-next-method))

(provide 'clutch-db-pg)
;;; clutch-db-pg.el ends here
