;;; clutch-backend.el --- Database backend protocol facade -*- lexical-binding: t; -*-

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

;; Backend-agnostic database interface for clutch.
;;
;; Defines a generic API via `cl-defgeneric' that database backends
;; (MySQL, PostgreSQL, etc.) implement via `cl-defmethod'.
;; Also owns backend-neutral SQL helpers and database error normalization.
;;
;; Each backend provides a connection struct and methods dispatching
;; on that struct type.  clutch.el calls only these generics,
;; never backend-specific functions directly.

;;; Code:

(require 'cl-lib)
(require 'regexp-opt)
(require 'seq)
(require 'subr-x)

;;;; Configuration

(defcustom clutch-connect-timeout-seconds 10
  "Timeout in seconds for establishing a database connection.
Applies to networked backends.  SQLite ignores this setting."
  :type 'natnum
  :group 'clutch)

(defcustom clutch-read-idle-timeout-seconds 30
  "Idle timeout in seconds while waiting for query I/O.
Applies to MySQL and PostgreSQL I/O that Emacs waits for, and to the JDBC
network I/O of metadata lookups.  SQLite ignores this setting."
  :type 'natnum
  :group 'clutch)

(defcustom clutch-query-timeout-seconds nil
  "Timeout in seconds for database-side query execution, or nil for none.
With nil, Clutch adds no limit of its own: a statement runs until it
finishes or is cancelled, and a limit configured on the server still
applies.  A positive number limits PostgreSQL and JDBC statements; on
PostgreSQL, 0 also lifts a limit the server configures.  JDBC requests
that Emacs waits for, such as fetching a further page, stay within
`clutch-jdbc-rpc-timeout-seconds' regardless.  Native MySQL does not
enforce a server-side statement timeout."
  :type '(choice (const :tag "No limit" nil) natnum)
  :group 'clutch)

(defcustom clutch-jdbc-rpc-timeout-seconds 30
  "Timeout in seconds for round-trips to the JDBC agent process."
  :type 'natnum
  :group 'clutch)

;;;; Error types

(define-error 'clutch-db-error "Database error")
(define-error 'clutch-db-execution-not-started
  "Database operation did not start"
  'clutch-db-error)
(define-error 'clutch-db-cancelled-before-start
  "Query cancelled before execution" 'clutch-db-execution-not-started)
(define-error 'clutch-db-session-restore-error
  "Database session state was not restored after a known batch outcome"
  'clutch-db-error)
(define-error 'clutch-db-batch-outcome-uncertain
  "Atomic mutation batch outcome is uncertain"
  'clutch-db-error)
(define-error 'clutch-query-interrupted "Query interrupted" 'user-error)

(defconst clutch--db-error-hints
  '(;; ClickHouse
    ("Lightweight updates are not supported"
     . "enable lightweight update: ALTER TABLE ... MODIFY SETTING enable_block_number_column = 1")
    ("Lightweight deletes? \\(?:is\\|are\\) not supported"
     . "enable lightweight delete: SET allow_experimental_lightweight_delete = 1")
    ;; Oracle
    ("No suitable driver found for jdbc:oracle:"
     . "Oracle JDBC driver not installed; run M-x clutch-jdbc-install-driver RET oracle")
    ("ORA-00942" . "table or view does not exist; check name and privileges")
    ("ORA-01031" . "insufficient privileges")
    ("ORA-00904" . "invalid column name")
    ;; MySQL
    ("Access denied for user .* to database"
     . "insufficient privileges on that database")
    ("account is locked" . "account is locked; an administrator must unlock it")
    ("Access denied for user" . "wrong username or password")
    ("Unknown database" . "database does not exist; check its name")
    ("Unknown column" . "column does not exist; check spelling")
    ;; PostgreSQL
    ("relation .* does not exist" . "table does not exist; check schema and name")
    ("permission denied" . "insufficient privileges")
    ;; General
    ("Connection refused" . "cannot connect; check host and port")
    ("connect timed out\\|connection timeout" . "connection timed out; check network and firewall"))
  "Alist of (REGEX . HINT) for known database error patterns.")

(defun clutch--humanize-db-error-parts (msg)
  "Return structured human-facing parts for database error MSG.
The returned plist contains :summary and, when available, :hint."
  (let ((cleaned (or msg ""))
        (case-fold-search t))
    (setq cleaned (replace-regexp-in-string
                   "\\`Database error: " "" cleaned))
    (setq cleaned (replace-regexp-in-string
                   "[ \t]*(queryId=[^)]*)" "" cleaned))
    (setq cleaned (replace-regexp-in-string
                   "[ \t]*(version [^)]*([^)]*)[^)]*)" "" cleaned))
    (when (string-match "\n[ \t]*at " cleaned)
      (setq cleaned (substring cleaned 0 (match-beginning 0))))
    (setq cleaned (string-trim
                   (replace-regexp-in-string "[[:space:]\n\r]+" " " cleaned)))
    (list :summary cleaned
          :hint (cl-loop for (pattern . h) in clutch--db-error-hints
                         when (string-match-p pattern cleaned)
                         return h))))

(defun clutch--humanize-db-error (msg)
  "Return a user-friendly version of database error MSG.
Strips internal noise (queryId, version, stack traces) and appends
actionable hints for known error patterns."
  (let* ((parts (clutch--humanize-db-error-parts msg))
         (summary (plist-get parts :summary))
         (hint (plist-get parts :hint)))
    (if hint
        (format "%s [%s]" summary hint)
      summary)))

(defun clutch-db--error-message (err)
  "Return the message of database error ERR as plain text.
Client libraries signal their message as the first datum, which
`error-message-string' prints quoted after the error's label and before
any structured data, such as a PostgreSQL error's fields.  Emacs's SQLite
errors carry their message second in a list.  An error with more text
than one message, such as a file error, keeps `error-message-string'."
  (pcase (cdr err)
    (`((,(pred stringp) ,(and (pred stringp) message) . ,_)) message)
    (`(,(and (pred stringp) message) . ,rest)
     (if (seq-some #'stringp rest)
         (error-message-string err)
       message))
    (_ (error-message-string err))))

(cl-defgeneric clutch-db--error-data (err)
  "Return the `clutch-db-error' data for client library error ERR.
That is its message, see `clutch-db--error-message'; an adapter whose
library reports more adds it."
  (list (clutch-db--error-message err)))

(defmacro clutch-db--translate-library-error (condition &rest body)
  "Run BODY and translate backend CONDITION errors to `clutch-db-error'."
  (declare (indent 1) (debug t))
  `(condition-case err
       (progn ,@body)
     (,condition
      (signal 'clutch-db-error (clutch-db--error-data err)))))

(defun clutch-db--ensure-client-api (feature label functions)
  "Load FEATURE and verify that its public FUNCTIONS are available.
FEATURE is the client library's feature symbol, e.g. `redis' or `mongodb'.
LABEL names the backend in error messages, e.g. \"Redis\" or \"MongoDB\"."
  (unless (featurep feature)
    (condition-case err
        (require feature)
      (error
       (signal 'clutch-db-error
               (list (format "%s backend requires %s.el: %s"
                             label feature (error-message-string err)))))))
  (when-let* ((missing (seq-remove #'fboundp functions)))
    (signal 'clutch-db-error
            (list (format
                   (concat "%s backend requires current %s.el public API; "
                           "missing %s. Loaded library: %s. Update/install "
                           "LuciusChen/%s.el, clear stale native-compile cache, "
                           "and restart Emacs.")
                   label feature
                   (mapconcat #'symbol-name missing ", ")
                   (or (locate-library (symbol-name feature)) "not found")
                   feature)))))

(defun clutch-db--normalize-symbol-option (value)
  "Return VALUE normalized to a lowercase symbol, or nil when absent."
  (cond
   ((null value) nil)
   ((symbolp value)
    (intern (downcase (symbol-name value))))
   ((stringp value)
    (intern (downcase value)))
   (t value)))

(defvar clutch-backend--registry)

(defun clutch-backend-normalize (backend)
  "Return the canonical backend symbol for BACKEND.
Known aliases are read from `clutch-backend--registry'.  Unknown symbols are
returned unchanged so the normal backend lookup can report the final error."
  (let ((sym (clutch-db--normalize-symbol-option backend)))
    (or (and sym
             (cl-loop for (key . features) in clutch-backend--registry
                      when (or (eq sym key)
                               (memq sym (plist-get features :aliases)))
                      return key))
        (and sym
             (progn
               (require 'clutch-db-jdbc nil t)
               (cl-loop for (key . features) in clutch-backend--registry
                        when (or (eq sym key)
                                 (memq sym (plist-get features :aliases)))
                        return key)))
        sym)))

(defun clutch-db--reject-removed-connect-params (params)
  "Signal for removed connection PARAMS and return PARAMS otherwise."
  (when (plist-member params :read-timeout)
    (user-error "Connection parameter :read-timeout was removed; use :read-idle-timeout"))
  params)

(defun clutch-db--apply-connect-defaults (params defaults)
  "Return PARAMS with connection DEFAULTS filled in.
DEFAULTS is an alist of (KEY . VALUE).  Existing non-nil values in PARAMS win."
  (cl-loop with normalized = (copy-sequence params)
           for (key . value) in defaults
           do (setq normalized
                    (plist-put normalized key
                               (or (plist-get normalized key) value)))
           finally return normalized))

(defun clutch--json-serialize-text (value &optional context)
  "Return VALUE serialized as normal Emacs JSON text.
`json-serialize' returns a unibyte UTF-8 string.  Decode it back to a
regular multibyte Emacs string so non-ASCII JSON content remains readable.
When CONTEXT is non-nil, use it in the raised `clutch-db-error' message."
  (condition-case err
      (let ((json (json-serialize value)))
        (if (multibyte-string-p json)
            json
          (decode-coding-string json 'utf-8 t)))
    (error
     (signal 'clutch-db-error
             (list (format "Cannot serialize %s as JSON: %s"
                           (or context "value")
                           (error-message-string err)))))))

;;;; Result struct

(cl-defstruct clutch-db-value-preview
  "An incomplete result value with TYPE, original LENGTH and preview TEXT or BYTES.
This value may be displayed, but must not be used as complete database data."
  type length text bytes)

(defun clutch-db-require-complete-value (value)
  "Return VALUE, or reject an incomplete result preview."
  (when (clutch-db-value-preview-p value)
    (user-error "%s value is only a preview (%s total); complete content is unavailable"
                (upcase (symbol-name (clutch-db-value-preview-type value)))
                (clutch-db-value-preview-length value)))
  value)

(cl-defstruct clutch-db-result
  "A database query result.
CONNECTION is the backend connection object.
COLUMNS is a list of plists.  Required keys are :name STR and
:type-category SYM, where :type-category is one of: numeric, blob, json,
text, date, time, datetime, other.  Backends may add :backend-type metadata.
ROWS is a list of lists (one per row).  Incomplete values use
`clutch-db-value-preview' and cannot be treated as complete write/export data.
AFFECTED-ROWS, LAST-INSERT-ID, and WARNINGS are for DML results.
MESSAGES lists the notices the server sent while the statement ran, as
display strings in arrival order."
  connection columns rows affected-rows last-insert-id warnings messages)

(defun clutch-db-result-column-names (columns)
  "Return column names from result COLUMNS as strings."
  (mapcar (lambda (column)
            (let ((name (plist-get column :name)))
              (if (stringp name) name (format "%s" name))))
          columns))

(defun clutch-db-row-identity-values (row row-identity)
  "Return a vector of identity values from ROW using ROW-IDENTITY."
  (vconcat (mapcar (lambda (i) (nth i row))
                   (plist-get row-identity :indices))))

(defvar clutch-db--foreground-connections (make-hash-table :test 'eq)
  "Connections currently reserved by foreground Clutch commands.
Values are nesting counts.")

(defvar clutch-db--idle-metadata-connections (make-hash-table :test 'eq)
  "Connections currently executing an idle metadata call.")

(defun clutch-db--foreground-busy-p (conn)
  "Return non-nil when CONN is reserved by foreground Clutch work."
  (gethash conn clutch-db--foreground-connections))

(defun clutch-db-in-use-p (conn)
  "Return non-nil when CONN is in a statement or reserved for foreground work.
Between the statements of a batch the backend is idle, yet the batch still
owns CONN.  Work that queries CONN on its own, such as eldoc and completion,
checks this rather than `clutch-db-busy-p' and waits."
  (or (clutch-db-busy-p conn)
      (clutch-db--foreground-busy-p conn)))

(defun clutch-db--reserve-connection (conn)
  "Reserve CONN for foreground work; reservations nest."
  (puthash conn (1+ (or (gethash conn clutch-db--foreground-connections) 0))
           clutch-db--foreground-connections))

(defun clutch-db--release-connection (conn)
  "Release one foreground reservation of CONN."
  (let ((count (1- (or (gethash conn clutch-db--foreground-connections) 1))))
    (if (> count 0)
        (puthash conn count clutch-db--foreground-connections)
      (remhash conn clutch-db--foreground-connections))))

;;;; SQL helpers (literal-or-comment awareness)

(defun clutch-db-sql-strip-leading-comments (sql &optional dialect)
  "Strip leading SQL comments and whitespace from SQL using DIALECT."
  (substring sql (clutch-db-sql--skip-blank sql 0 dialect)))

(defun clutch-db-sql-trim-end (sql)
  "Return SQL without trailing whitespace and its final semicolon.
When the last line may end in a comment (-- or MySQL's #), keep a newline
after it, so a clause that a rewrite appends, or the parenthesis closing a
derived table around SQL, is not commented out along with it."
  (let ((trimmed (string-trim-right
                  (replace-regexp-in-string ";[ \t\n\r\f]*\\'" "" sql))))
    (if (string-match-p "\\(?:--\\|#\\)[^\n]*\\'" trimmed)
        (concat trimmed "\n")
      trimmed)))

(defun clutch-db-sql-normalize (sql &optional dialect)
  "Return SQL trimmed for clause-aware analysis and rewrite under DIALECT."
  (clutch-db-sql-trim-end (clutch-db-sql-strip-leading-comments sql dialect)))

(defun clutch-db-sql-dialect (product)
  "Return the lexical rules for SQL PRODUCT as a plist.
These describe how a statement is tokenized, not how it executes, so they
only cover constructs that change where a literal or statement ends:
`:dollar-quotes' for PostgreSQL dollar-quoted bodies, and
`:backslash-escapes' for the MySQL family, where a backslash escapes the
next character inside a string literal.  `:hash-comments' enables MySQL's
# line comments.  SQL Server and SQLite accept `:bracket-identifiers'.
Oracle recognizes alternative-quoted literals and slash-terminated PL/SQL units.
PRODUCT is the `sql-mode' symbol registered by `clutch-backend-sql-product'."
  (pcase product
    ((or 'ms 'sqlite) '(:bracket-identifiers t))
    ('postgres '(:dollar-quotes t))
    ('mysql '(:backslash-escapes t :hash-comments t))
    ('oracle '(:plsql t :oracle-quotes t))
    (_ nil)))

(cl-defgeneric clutch-db-connection-sql-dialect (conn)
  "Return the `clutch-db-sql-dialect' rules for CONN, or nil.
A backend registering explicit `:sql-dialect' rules wins; everything else
derives its rules from the registered `sql-mode' product.  The override
serves engines whose lexical rules have no product equivalent, such as
ClickHouse and Snowflake, differ from their product's, such as Redshift,
or change at runtime, such as MySQL's NO_BACKSLASH_ESCAPES mode.")

(cl-defmethod clutch-db-connection-sql-dialect ((conn t))
  "Return the registered `clutch-db-sql-dialect' rules for CONN, or nil."
  (when conn
    (let ((backend (clutch-db-backend-key conn)))
      (or (plist-get (clutch-backend-feature backend) :sql-dialect)
          (clutch-db-sql-dialect
           (clutch-backend-sql-product backend))))))

(defun clutch-db-sql-skip-literal-or-comment (sql pos &optional identifiers dialect)
  "If POS in SQL is at a string literal or comment, return position past it.
Handles single-quoted strings (with `''' escape), -- line comments, and
/* block comments */.  When IDENTIFIERS is non-nil, also skip double-quoted,
backtick-quoted, and bracket-quoted identifiers, including doubled closing
delimiter escapes.  DIALECT is a `clutch-db-sql-dialect' plist; its
`:backslash-escapes' rule additionally treats a backslash as escaping the
next character inside a literal, and its `:dollar-quotes' rule skips
dollar-quoted bodies.  Returns nil when POS is at normal code.  An
unterminated literal or comment extends to the end of SQL.  The body of a
literal or comment is searched, not walked character by character, and
match data is left untouched."
  (let ((len (length sql))
        (backslash (plist-get dialect :backslash-escapes))
        (ch (and (< pos (length sql)) (aref sql pos))))
    (cond
     ((and (eq ch ?\') (plist-get dialect :oracle-quotes) (> pos 0)
           (memq (aref sql (1- pos)) '(?q ?Q)) (< (1+ pos) len)
           ;; Q'...' and NQ'...' start a literal at a token boundary.
           (let ((start (- pos (if (and (> pos 1)
                                        (memq (aref sql (- pos 2)) '(?n ?N)))
                                   2 1))))
             (or (zerop start)
                 (not (string-match-p "[[:alnum:]_$#]" (substring sql (1- start) start))))))
      (let* ((open (aref sql (1+ pos)))
             (close (or (cdr (assq open '((?\[ . ?\]) (?\{ . ?\}) (?\( . ?\)) (?< . ?>)))) open))
             (end (string-search (string close ?\') sql (+ pos 2))))
        (if end (+ end 2) len)))
     ((and (eq ch ?$) (plist-get dialect :dollar-quotes))
      (clutch-db-sql--skip-dollar-quote sql pos))
     ((let ((delimiter
             (cond
              ((eq ch ?\') ?\')
              ((and identifiers (memq ch '(?\" ?`))) ch)
              ((and identifiers (eq ch ?\[)
                    (or (null dialect) (plist-get dialect :bracket-identifiers))) ?\]))))
        (when delimiter
          ;; Bracket-quoted identifiers have no backslash escape even in
          ;; dialects that use one inside quoted strings.
          (let* ((escaping (and backslash (not (eq delimiter ?\]))))
                 (stop (if escaping
                           (string ?\[ ?\\ delimiter ?\])
                         (string delimiter)))
                 (from (1+ pos))
                 end)
            (while (and (null end) (< from len))
              (let ((hit (if escaping
                             (save-match-data (string-match stop sql from))
                           (string-search stop sql from))))
                (cond
                 ((null hit) (setq end len))
                 ((and escaping (= (aref sql hit) ?\\))
                  (setq from (+ hit 2)))
                 ((and (< (1+ hit) len)
                       (= (aref sql (1+ hit)) delimiter))
                  (setq from (+ hit 2)))
                 (t (setq end (1+ hit))))))
            (or end len)))))
     ((or (and (eq ch ?-) (< (1+ pos) len) (= (aref sql (1+ pos)) ?-))
          (and (eq ch ?#) (plist-get dialect :hash-comments)))
      (if-let* ((newline (string-search "\n" sql (1+ pos))))
          (1+ newline)
        len))
     ((and (eq ch ?/) (< (1+ pos) len))
      (pcase (aref sql (1+ pos))
        (?* (if-let* ((close (string-search "*/" sql (+ pos 2))))
                (+ close 2)
              len))
        (?/ (when (plist-get dialect :cql)
              (if-let* ((newline (string-search "\n" sql (+ pos 2))))
                  (1+ newline)
                len))))))))

(defun clutch-db-sql--skip-dollar-quote (sql pos)
  "Return the end of a PostgreSQL dollar-quoted body at POS, or nil.
Only PostgreSQL identifier-style tags are accepted.  An opener immediately
following an identifier character is rejected, as PostgreSQL requires lexical
separation there.  An unterminated opener consumes the rest of SQL so statement
selection fails closed.  This parser is linear and does not alter match data."
  (let ((len (length sql)))
    (when (and (< pos len)
               (= (aref sql pos) ?$)
               (or (zerop pos)
                   (not (let ((previous (aref sql (1- pos))))
                          (or (and (>= previous ?A) (<= previous ?Z))
                              (and (>= previous ?a) (<= previous ?z))
                              (and (>= previous ?0) (<= previous ?9))
                              (memq previous '(?_ ?$)))))))
      (let ((tag-end
             (cond
              ((and (< (1+ pos) len) (= (aref sql (1+ pos)) ?$))
               (+ pos 2))
              ((and (< (1+ pos) len)
                    (let ((first (aref sql (1+ pos))))
                      (or (and (>= first ?A) (<= first ?Z))
                          (and (>= first ?a) (<= first ?z))
                          (= first ?_))))
               (let ((index (+ pos 2)))
                 (while (and (< index len)
                             (let ((char (aref sql index)))
                               (or (and (>= char ?A) (<= char ?Z))
                                   (and (>= char ?a) (<= char ?z))
                                   (and (>= char ?0) (<= char ?9))
                                   (= char ?_))))
                   (setq index (1+ index)))
                 (and (< index len)
                      (= (aref sql index) ?$)
                      (1+ index)))))))
        (when tag-end
          (let* ((delimiter (substring sql pos tag-end))
                 (close (string-search delimiter sql tag-end)))
            (if close (+ close (length delimiter)) len)))))))

(defun clutch-db-sql-mask-literal-or-comment (sql &optional dialect mask-identifiers)
  "Return a string the same length as SQL with literals/comments blanked.
Single-quoted content (between the quotes) and comment text become spaces.
Quote delimiters are preserved.  Double-quoted and backtick-quoted
identifiers are left intact, and a quote or `--' inside one opens nothing.
Brackets are not taken for quoted identifiers, since they also index
arrays.  With MASK-IDENTIFIERS, mask the contents of quoted identifiers
as well for keyword-only analysis.  Array brackets then become parentheses
so subsequent keyword scans preserve subscript nesting.
DIALECT is a `clutch-db-sql-dialect' plist deciding where a literal ends.
Code between literals is copied by searching for the next possible opener."
  (let ((pieces nil)
        (openers (if mask-identifiers (rx (in "-#'/$\"`[]")) "[-#'/$\"`]"))
        (copy-from 0)
        (pos 0)
        (len (length sql)))
    (save-match-data
      (while (and (< pos len)
                  (setq pos (string-match openers sql pos)))
        (let* ((ch (aref sql pos))
               (array-bracket (and mask-identifiers (memq ch '(?\[ ?\]))
                                   (not (plist-get dialect :bracket-identifiers))))
               (skip (unless array-bracket
                       (clutch-db-sql-skip-literal-or-comment sql pos t dialect))))
          (cond
           (array-bracket
            (push (substring sql copy-from pos) pieces)
            (push (if (= ch ?\[) "(" ")") pieces)
            (setq copy-from (cl-incf pos)))
           ((null skip) (cl-incf pos))
           ((and (not mask-identifiers) (memq ch '(?\" ?`)))
            (setq pos skip))
           ((memq ch '(?\' ?\" ?` ?\[))
            (let* ((close (if (eq ch ?\[) ?\] ch))
                   (closed (and (> skip (1+ pos)) (= (aref sql (1- skip)) close))))
              (push (substring sql copy-from (1+ pos)) pieces)
              (push (make-string (- skip pos (if closed 2 1)) ?\s) pieces)
              (when closed (push (string close) pieces))
              (setq copy-from skip pos skip)))
           (t
            (push (substring sql copy-from pos) pieces)
            (push (make-string (- skip pos) ?\s) pieces)
            (setq copy-from skip pos skip))))))
    (push (substring sql copy-from) pieces)
    (apply #'concat (nreverse pieces))))

(defun clutch-db-sql-map-placeholders (sql fn &optional dialect)
  "Replace each `?' placeholder in SQL with FN's result.
FN receives the zero-based placeholder ordinal and returns the replacement
string.  `??' collapses to a literal question mark and `?|' / `?&' pass
through untouched, so operators that spell themselves with a question mark
are not taken for placeholders.  Literals, comments, and (per DIALECT)
dollar-quoted bodies are copied verbatim.  Returns a cons of the rewritten
string and the number of placeholders replaced."
  (let ((len (length sql))
        (pos 0)
        (count 0)
        (copy-from 0)
        parts)
    (cl-flet ((emit (upto next)
                (push (substring sql copy-from upto) parts)
                (setq copy-from next pos next)))
      (while (< pos len)
        (if-let* ((skip (clutch-db-sql-skip-literal-or-comment
                         sql pos t dialect)))
            (setq pos skip)
          (let ((ch (aref sql pos))
                (next (and (< (1+ pos) len) (aref sql (1+ pos)))))
            (cond
             ((not (eq ch ??))
              (cl-incf pos))
             ((eq next ??)
              ;; Escaped literal question mark: emit one of the pair.
              (emit (1+ pos) (+ pos 2)))
             ((memq next '(?| ?&))
              (setq pos (+ pos 2)))
             (t
              (emit pos (1+ pos))
              (push (funcall fn count) parts)
              (cl-incf count))))))
      (emit len len))
    (cons (apply #'concat (nreverse parts)) count)))

(defconst clutch-db-sql--code-structure-chars "()'\"`[/-$#"
  "Characters that change scanner state in SQL code.
Parentheses change depth and the rest can open a literal or comment.")

(defun clutch-db-sql-scan-code (sql start end fn &optional dialect interest)
  "Scan SQL code characters from START to END, skipping strings/comments.
FN is called with (POS CHAR DEPTH), where DEPTH is the parenthesis depth before
CHAR is applied.  When FN returns non-nil, stop and return that value.
DIALECT is a `clutch-db-sql-dialect' plist selecting the lexical rules that
decide where literals end.

INTEREST restricts where FN is called.  When nil, FN sees every code
character.  A string calls FN only at code characters that appear in it.  A
hash table, as returned by `clutch-db-sql-code-match-positions', calls FN
only at its keys that turn out to be code, in ascending order.  Either
restriction lets the scanner jump between structural characters with a
regexp search, so the cost follows the number of literals, parentheses and
interesting characters instead of the length of SQL."
  (if (null interest)
      (clutch-db-sql--scan-every-code-char sql start end fn dialect)
    (let* ((pos start)
           (end (or end (length sql)))
           (depth 0)
           (chars (and (stringp interest) (append interest nil)))
           (positions (and (hash-table-p interest)
                           (sort (hash-table-keys interest) #'<)))
           (regexp (regexp-opt-charset
                    (append clutch-db-sql--code-structure-chars chars)))
           result)
      (save-match-data
        (while (and (< pos end) (not result))
          (let ((next (min end (or (string-match regexp sql pos) end))))
            ;; Text before NEXT is plain code at the current depth, so
            ;; interesting positions there need no further checks.
            (while (and positions (< (car positions) next) (not result))
              (let ((candidate (pop positions)))
                (when (>= candidate pos)
                  (setq result (funcall fn candidate (aref sql candidate)
                                        depth)))))
            (setq pos next)
            (when (and (not result) (< pos end))
              (let ((skip (clutch-db-sql-skip-literal-or-comment
                           sql pos t dialect))
                    (ch (aref sql pos)))
                (cond
                 (skip (setq pos (min skip end)))
                 (t
                  (when (if chars
                            (memq ch chars)
                          (and positions (= (car positions) pos)
                               (pop positions)))
                    (setq result (funcall fn pos ch depth)))
                  (unless result
                    (cond
                     ((= ch ?\() (cl-incf depth))
                     ((= ch ?\)) (setq depth (max 0 (1- depth)))))
                    (cl-incf pos)))))))))
      result)))

(defun clutch-db-sql--scan-every-code-char (sql start end fn dialect)
  "Call FN at every code character of SQL from START to END.
See `clutch-db-sql-scan-code' for FN and DIALECT."
  (let ((pos start)
        (end (or end (length sql)))
        (depth 0)
        result)
    (while (and (< pos end) (not result))
      (if-let* ((skip (clutch-db-sql-skip-literal-or-comment
                       sql pos t dialect)))
          (setq pos (min skip end))
        (let ((ch (aref sql pos)))
          (setq result (funcall fn pos ch depth))
          (unless result
            (cond
             ((= ch ?\() (cl-incf depth))
             ((= ch ?\)) (setq depth (max 0 (1- depth)))))
            (cl-incf pos)))))
    result))

(defun clutch-db-sql-matching-paren-position (sql open-pos &optional dialect)
  "Return matching close-paren position for OPEN-POS in SQL under DIALECT.
Return nil when OPEN-POS has no matching closing parenthesis."
  (clutch-db-sql-scan-code
   sql open-pos nil
   (lambda (pos _ch depth)
     (and (= depth 1) pos))
   dialect ")"))

;;;; SQL helpers (statement boundaries)

(defun clutch-db-sql-plsql-unit-kind (sql start)
  "Return `anonymous' or `stored' for an Oracle PL/SQL unit at START in SQL."
  (let ((pos (clutch-db-sql--skip-blank sql start)))
    (cl-flet ((word ()
                (when-let* (((< pos (length sql)))
                            ((<= ?A (upcase (aref sql pos)) ?Z))
                            (end (clutch-db-sql--token-end sql pos)))
                  (prog1 (upcase (substring sql pos end))
                    (setq pos (clutch-db-sql--skip-blank sql end))))))
      (if (and (< (1+ pos) (length sql))
               (= (aref sql pos) ?<) (= (aref sql (1+ pos)) ?<))
          'anonymous
        (pcase (word)
          ((or "BEGIN" "DECLARE") 'anonymous)
          ("CREATE"
           (let ((kind (word)))
             (when (and (equal kind "OR") (equal (word) "REPLACE"))
               (setq kind (word)))
             (when (member kind '("EDITIONABLE" "NONEDITIONABLE"))
               (setq kind (word)))
             (when (member kind '("PROCEDURE" "FUNCTION" "PACKAGE" "TRIGGER" "TYPE"))
               'stored))))))))

(defun clutch-db-sql--oracle-statement-breaks (sql dialect start)
  "Find SQL terminators and PL/SQL slash lines in SQL from START under DIALECT."
  (let* ((from (or start 0))
         (unit (clutch-db-sql-plsql-unit-kind sql from))
         breaks)
    (clutch-db-sql-scan-code
     sql from nil
     (lambda (pos ch depth)
       (when (and (zerop depth)
                  (if unit
                      (and (= ch ?/)
                           (let ((left pos))
                             (while (and (> left 0) (memq (aref sql (1- left)) '(?\s ?\t)))
                               (cl-decf left))
                             (or (zerop left) (= (aref sql (1- left)) ?\n)))
                           (let ((end (string-match "[^ \t\r]" sql (1+ pos))))
                             (or (null end) (= (aref sql end) ?\n))))
                    (= ch ?\;)))
         (push pos breaks)
         (setq unit (clutch-db-sql-plsql-unit-kind sql (1+ pos))))
       nil)
     dialect ";/")
    (nreverse breaks)))

(defun clutch-db-sql-statement-breaks (sql &optional dialect start)
  "Return zero-based offsets of statement delimiters in SQL.
Semicolons inside strings and comments do not count.  DIALECT is a
`clutch-db-sql-dialect' plist; its rules decide where a literal ends, so a
semicolon inside one is not a break.  A CQL batch's inner separators
are skipped; an Oracle PL/SQL unit ends at a slash on its own line.
START, when non-nil, is the offset just past a statement delimiter."
  (cond
   ((plist-get dialect :plsql) (clutch-db-sql--oracle-statement-breaks sql dialect start))
   ((plist-get dialect :cql) (clutch-db-sql--cql-statement-breaks sql dialect start))
   (t
    (let (breaks)
      (clutch-db-sql-scan-code
       sql (or start 0) nil
       (lambda (pos _ch depth)
         (when (zerop depth)
           (push pos breaks))
         nil)
       dialect ";")
      (nreverse breaks)))))

(defun clutch-db-sql--cql-statement-breaks (sql dialect start)
  "Return CQL statement breaks in SQL using DIALECT, scanning from START.
The inner semicolons of a batch stay in its statement."
  (let* ((statement-start (or start 0))
         (interest (clutch-db-sql-code-match-positions
                    sql statement-start nil ";\\|\\_<\\(?:BEGIN\\|APPLY\\)\\_>"))
         batch breaks)
    (clutch-db-sql-scan-code
     sql statement-start nil
     (lambda (pos ch depth)
       (when (zerop depth)
         (pcase ch
           (?\; (unless batch
                  (push pos breaks)
                  (setq statement-start (1+ pos))))
           ((or ?B ?b)
            (when (= pos (clutch-db-sql--skip-blank sql statement-start dialect))
              (setq batch t)))
           ((or ?A ?a)
            (when batch
              (let* ((token (clutch-db-sql--skip-blank sql (+ pos 5) dialect))
                     (end (clutch-db-sql--token-end sql token)))
                (when (and end (eq t (compare-strings sql token end "BATCH" 0 nil t)))
                  (setq batch nil)))))))
       nil)
     dialect interest)
    (nreverse breaks)))

(defun clutch-db-sql-statement-effective-offset (text offset)
  "Return insertion OFFSET in TEXT for semicolon-edge statement selection.
When point is on or immediately after a semicolon, treat it as belonging to the
preceding statement."
  (let ((len (length text)))
    (cond
     ((and (< offset len)
           (= (aref text offset) ?\;))
      offset)
     ((and (> offset 0)
           (= (aref text (1- offset)) ?\;))
      (1- offset))
     (t offset))))

(defun clutch-db-sql-statement-start (sql offset)
  "Return the offset where the statement starting at OFFSET in SQL begins.
OFFSET follows a top-level semicolon.  A comment that ends the line of that
semicolon belongs to the statement before it, so the next statement begins on
the following line.  Executable comments (/*! and /*M!) are code and stay.
Only the text up to the comment's end is read, so a line of many short
statements costs no more than separate lines."
  (let ((len (length sql))
        (pos offset))
    (while (and (< pos len) (memq (aref sql pos) '(?\s ?\t)))
      (cl-incf pos))
    (cond
     ((and (< (1+ pos) len)
           (eq (aref sql pos) ?-) (eq (aref sql (1+ pos)) ?-))
      (let ((eol (string-search "\n" sql pos)))
        (if eol (1+ eol) len)))
     ((and (< (1+ pos) len)
           (eq (aref sql pos) ?/) (eq (aref sql (1+ pos)) ?*)
           (not (eq (and (< (+ pos 2) len) (aref sql (+ pos 2))) ?!))
           (not (and (eq (and (< (+ pos 2) len) (aref sql (+ pos 2))) ?M)
                     (eq (and (< (+ pos 3) len) (aref sql (+ pos 3))) ?!))))
      (let ((close (string-search "*/" sql (+ pos 2)))
            (after nil))
        (if (not (and close
                      (not (string-search "\n" (substring sql pos close)))))
            offset
          (setq after (+ close 2))
          (while (and (< after len) (memq (aref sql after) '(?\s ?\t ?\r)))
            (cl-incf after))
          (cond ((>= after len) len)
                ((eq (aref sql after) ?\n) (1+ after))
                (t offset)))))
     (t offset))))

(defun clutch-db-sql--bounds-from-breaks (text offset breaks)
  "Return zero-based statement bounds around OFFSET in TEXT given BREAKS.
BREAKS are zero-based top-level semicolon offsets in TEXT, as returned by
`clutch-db-sql-statement-breaks'.  A comment after a semicolon on its line
belongs to the statement before it, so only the semicolons next to OFFSET
need their statement starts computed."
  (let ((effective-offset
         (clutch-db-sql-statement-effective-offset text offset))
        before before-that)
    (while (and breaks (< (car breaks) effective-offset)
                (not (and (= (aref text (car breaks)) ?/)
                          (= (1+ (car breaks)) offset))))
      (setq before-that before
            before (car breaks)
            breaks (cdr breaks)))
    (let ((start (and before (clutch-db-sql-statement-start text (1+ before)))))
      (if (and start (> start effective-offset))
          ;; OFFSET is in the trailing comment of the statement BEFORE ends.
          (cons (if before-that
                    (clutch-db-sql-statement-start text (1+ before-that))
                  0)
                before)
        (cons (or start 0) (or (car breaks) (length text)))))))

(defun clutch-db-sql--trim-bounds (text beg end)
  "Return non-whitespace bounds in TEXT between BEG and END, or nil."
  (while (and (< beg end)
              (memq (aref text beg) '(?\s ?\t ?\r ?\n)))
    (cl-incf beg))
  (while (and (< beg end)
              (memq (aref text (1- end)) '(?\s ?\t ?\r ?\n)))
    (cl-decf end))
  (when (< beg end)
    (cons beg end)))

(defun clutch-db-sql-semicolon-statement-bounds-at-offset
    (text offset &optional dialect)
  "Return zero-based semicolon statement bounds around OFFSET in TEXT.
When OFFSET is before the trimmed statement body, return an empty range at
OFFSET.  This lets execute-at-point avoid running the previous statement from
blank space between semicolon delimited statements.  DIALECT is a
`clutch-db-sql-dialect' plist."
  (let* ((bounds (clutch-db-sql--bounds-from-breaks
                  text offset (clutch-db-sql-statement-breaks text dialect)))
         (effective-offset (clutch-db-sql-statement-effective-offset text offset))
         (semicolon-edge (or (/= effective-offset offset)
                             (and (< offset (length text))
                                  (= (aref text offset) ?\;)))))
    (if (and (not semicolon-edge)
             (not (when-let* ((trimmed (clutch-db-sql--trim-bounds
                                        text (car bounds) (cdr bounds))))
                    (>= offset (car trimmed)))))
        (cons offset offset)
      bounds)))

(defun clutch-db-sql-blank-line-statement-bounds (text offset)
  "Return zero-based blank-line-delimited bounds in TEXT around OFFSET."
  (let ((len (length text))
        (beg 0)
        (end nil)
        (pos 0))
    ;; Visit only blank lines: the search is linear in C, whereas testing
    ;; every line from Lisp costs a substring and a match per line.
    (save-match-data
      (while (and (not end)
                  (< pos len)
                  (string-match "^[ \t\r]*$" text pos)
                  ;; Text after a final newline is no line of its own.
                  (< (match-beginning 0) len))
        (let ((line-start (match-beginning 0))
              (line-end (match-end 0)))
          (cond
           ((<= line-end offset)
            (setq beg (min len (1+ line-end))))
           ((> line-start offset)
            (setq end line-start)))
          (setq pos (1+ line-end)))))
    (cons beg (or end len))))

(defun clutch-db-sql-context-bounds-from-breaks (text offset breaks)
  "Return context statement bounds in TEXT at OFFSET from its BREAKS.
BREAKS are the top-level semicolon offsets of TEXT, as returned by
`clutch-db-sql-statement-breaks'; a caller holding them for unchanged text
avoids scanning TEXT again.  With no BREAKS, blank lines delimit statements."
  (if breaks
      (clutch-db-sql--bounds-from-breaks text offset breaks)
    (clutch-db-sql-blank-line-statement-bounds text offset)))

;;;; SQL helpers (top-level clause detection)

(defconst clutch-db-sql--syntax-table
  (let ((table (make-syntax-table)))
    (dolist (char '(?_ ?# ?@))
      (modify-syntax-entry char "w" table))
    table)
  "Syntax table for matching SQL keywords with regexps.
The `\\s-' and `\\b' regexp classes follow the current buffer's syntax
table.  In `sql-mode' a newline ends comments rather than counting as
whitespace, which would hide a clause split across lines.  Characters that
can appear inside a name are word constituents, so a keyword never matches
inside one: `_' as in valid_from, `#' as in the Oracle name valid#where,
and `@' as in the SQL Server variable @where.  `$' is already one in the
standard table.")

(defun clutch-db-sql-code-match-positions (sql start end regexp)
  "Return a hash mapping REGEXP match positions in SQL to their match ends.
Matching runs case-insensitively under `clutch-db-sql--syntax-table' from
START to END without interpreting SQL structure, so callers must still
confirm each position is top-level code through `clutch-db-sql-scan-code'.
Collecting candidates in one pass keeps that confirmation linear; retrying
REGEXP at every scanned position instead searches the remainder of SQL each
time, which is quadratic."
  (let ((case-fold-search t)
        (limit (or end (length sql)))
        (positions (make-hash-table :test 'eq))
        (pos start))
    (with-syntax-table clutch-db-sql--syntax-table
      (while (and (< pos limit)
                  (string-match regexp sql pos)
                  (< (match-beginning 0) limit))
        (when (<= (match-end 0) limit)
          (puthash (match-beginning 0) (match-end 0) positions))
        (setq pos (1+ (match-beginning 0)))))
    positions))

(defun clutch-db-sql--clause-match-positions (sql start patterns)
  "Return a hash mapping match position to pattern for PATTERNS in SQL.
START is the initial search offset.  PATTERNS are case-insensitive regex
fragments matched with word boundaries; earlier patterns win a position."
  (let ((positions (make-hash-table :test 'eq)))
    (dolist (pattern (reverse patterns))
      (maphash (lambda (pos _end) (puthash pos pattern positions))
               (clutch-db-sql-code-match-positions
                sql start nil (format "\\b%s\\b" pattern))))
    positions))

(defun clutch-db-sql--top-level-clause-match (sql start patterns &optional dialect)
  "Return (POS . PATTERN) for the first top-level PATTERNS match in SQL.
START is the initial search offset.  PATTERNS are case-insensitive regex
fragments matched with word boundaries under DIALECT."
  ;; Collect candidate positions in one pass per pattern, then walk the code
  ;; once.  Testing each pattern at every scanned position instead searches
  ;; the remainder of SQL per position, which is quadratic on long statements.
  (let ((positions (clutch-db-sql--clause-match-positions sql start patterns)))
    (unless (zerop (hash-table-count positions))
      (clutch-db-sql-scan-code
       sql start nil
       (lambda (pos _ch depth)
         (and (zerop depth)
              (cons pos (gethash pos positions))))
       dialect positions))))

(defun clutch-db-sql-find-top-level-clause (sql pattern &optional start dialect)
  "Return start position of top-level PATTERN in SQL, or nil.
PATTERN is matched case-insensitively with word boundaries under DIALECT.
START defaults to 0."
  (car (clutch-db-sql--top-level-clause-match
        sql (or start 0) (list pattern) dialect)))

(defconst clutch-db-sql--keyword-gap-regexp
  (concat "\\(?:"
          (rx (or (in " \t\r\n\f")
                  (seq "/*"
                       (* (or (not (in "*"))
                              (seq (+ "*") (not (in "*/")))))
                       (+ "*") "/")
                  (seq "--" (* (not (in "\n"))) "\n")))
          "\\)")
  "Regexp matching one blank between SQL keywords: a space or a comment.")

(defun clutch-db-sql-has-top-level-row-limit-p (sql &optional dialect)
  "Return non-nil when SQL has a top-level row-limit clause under DIALECT.
Check TOP's SELECT modifier position and FETCH's FIRST/NEXT count syntax.
Preserve the established LIMIT and OFFSET checks across dialects.
Quoted text, comments and nested queries do not contribute clauses."
  (let* ((masked (clutch-db-sql-mask-literal-or-comment sql dialect t))
         (pattern
          (concat "\\b\\(?:LIMIT\\b\\|OFFSET\\b\\|FETCH[ \t\r\n\f]+"
                  "\\(?:FIRST\\|NEXT\\)[ \t\r\n\f]+"
                  "\\(?:[0-9]+\\b\\|ROWS?\\b\\|[?@$(:]\\)"
                  "\\|SELECT[ \t\r\n\f]+\\(?:\\(?:ALL\\|DISTINCT\\)[ \t\r\n\f]+\\)?"
                  "TOP\\b[ \t\r\n\f]*\\(?:[0-9]+\\b\\|(\\)\\)"))
         (positions (clutch-db-sql-code-match-positions masked 0 nil pattern)))
    (unless (zerop (hash-table-count positions))
      (clutch-db-sql-scan-code
       masked 0 nil
       (lambda (pos _char depth)
         (and (zerop depth) (gethash pos positions)))
       dialect positions))))

(defun clutch-db-sql-starts-with-keyword-p (sql keywords &optional dialect)
  "Return non-nil for SQL with one of KEYWORDS as leading token under DIALECT."
  (let ((trimmed (clutch-db-sql-strip-leading-comments sql dialect)))
    (string-match-p (concat "\\`" (regexp-opt keywords) "\\b")
                    (upcase trimmed))))

(defun clutch-db-sql-leading-keyword (sql &optional dialect)
  "Return the leading keyword for SQL using DIALECT, or nil."
  (let ((trimmed (clutch-db-sql-strip-leading-comments sql dialect)))
    (when (string-match "\\`\\([[:alpha:]]+\\)" trimmed)
      (upcase (match-string 1 trimmed)))))

(defun clutch-db-sql--main-op-match (normalized &optional dialect)
  "Return (POS . KEYWORD) for the main operation of NORMALIZED SQL under DIALECT."
  (clutch-db-sql--top-level-clause-match
   normalized 0 '("UPDATE" "DELETE" "SELECT" "INSERT" "REPLACE" "MERGE") dialect))

(defun clutch-db-sql-main-op-keyword (sql &optional dialect)
  "Return main top-level operation keyword for SQL under DIALECT, or nil."
  (cdr (clutch-db-sql--main-op-match (clutch-db-sql-normalize sql dialect) dialect)))

(defun clutch-db-sql-split-with-clause (sql &optional dialect)
  "Return (WITH-CLAUSE . MAIN) for SQL, normalized under DIALECT.
WITH-CLAUSE is SQL's leading WITH clause as written, up to its main
statement MAIN, or nil when SQL has none."
  (let ((normalized (clutch-db-sql-normalize sql dialect)))
    (if-let* (((clutch-db-sql-starts-with-keyword-p normalized '("WITH") dialect))
              (main (car (clutch-db-sql--main-op-match normalized dialect))))
        (cons (substring normalized 0 main) (substring normalized main))
      (cons nil normalized))))

(defun clutch-db-sql--skip-blank (sql pos &optional dialect)
  "Return the first position at or after POS in SQL past blanks.
Whitespace and comments recognized by DIALECT are blanks."
  (let ((len (length sql))
        next)
    (while (and (< pos len)
                (setq next (if (memq (aref sql pos) '(?\s ?\t ?\n ?\r ?\f))
                               (1+ pos)
                             (and (memq (aref sql pos) '(?- ?/ ?#))
                                  (clutch-db-sql-skip-literal-or-comment
                                   sql pos nil dialect)))))
      (setq pos next))
    pos))

(defun clutch-db-sql--token-end (sql pos &optional bare-pattern)
  "Return the end of the name or keyword at POS in SQL, or nil.
A quoted identifier counts as one name.  BARE-PATTERN matches unquoted names."
  (cond
   ((>= pos (length sql)) nil)
   ((memq (aref sql pos) '(?\" ?` ?\[))
    (clutch-db-sql-skip-literal-or-comment sql pos t))
   ((eq (string-match (or bare-pattern "[[:alpha:]_][[:alnum:]_$#@]*") sql pos) pos)
    (match-end 0))))

(defun clutch-db-sql-cte-definitions (sql &optional dialect)
  "Return CTE definitions in the leading WITH clause of normalized SQL.
DIALECT supplies lexical rules for literals and comments.  Each is a
plist: :name as written; :columns, the names its column list gives, or
nil without one; :columns-end, the position of that list's closing
parenthesis; and :start and :end, the bounds of its body.  Return nil
for a recursive WITH clause or one this parser does not follow."
  (when-let* (((clutch-db-sql-starts-with-keyword-p sql '("WITH") dialect))
              (main (car (clutch-db-sql--main-op-match sql dialect))))
    (let ((pos 4)                       ; Past the leading WITH.
          definitions)
      (cl-labels
          ((token ()
             (setq pos (clutch-db-sql--skip-blank sql pos dialect))
             (when-let* ((end (clutch-db-sql--token-end sql pos)))
               (prog1 (substring sql pos end)
                 (setq pos end))))
           (keyword (word)
             ;; Move past WORD when it comes next.
             (let ((start pos)
                   (next (token)))
               (or (and next (string-equal-ignore-case next word))
                   (progn (setq pos start) nil))))
           (group ()
             ;; Move past the parenthesized group that comes next and return
             ;; the bounds of its contents.
             (setq pos (clutch-db-sql--skip-blank sql pos dialect))
             (when-let* (((< pos (length sql)))
                         ((eq (aref sql pos) ?\())
                         (close (clutch-db-sql-matching-paren-position
                                 sql pos dialect)))
               (prog1 (cons (1+ pos) close)
                 (setq pos (1+ close)))))
           (names (start end)
             (let ((from start)
                   result)
               (clutch-db-sql-scan-code
                sql start end
                (lambda (comma _char depth)
                  (when (zerop depth)
                    (push (string-trim (substring sql from comma)) result)
                    (setq from (1+ comma)))
                  nil)
                dialect ",")
               (nreverse (cons (string-trim (substring sql from end))
                               result)))))
        (unless (keyword "RECURSIVE")
          (catch 'unsupported
            (while (< pos main)
              (let* ((name (or (token) (throw 'unsupported nil)))
                     (columns (group))
                     (body (and (keyword "AS")
                                (progn (keyword "NOT")
                                       (keyword "MATERIALIZED")
                                       (group)))))
                (unless body
                  (throw 'unsupported nil))
                (push (list :name name
                            :columns (and columns
                                          (names (car columns) (cdr columns)))
                            :columns-end (cdr columns)
                            :start (car body)
                            :end (cdr body))
                      definitions)
                (setq pos (clutch-db-sql--skip-blank sql pos dialect))
                (cond
                 ((and (< pos main) (eq (aref sql pos) ?,))
                  (cl-incf pos))
                 ((/= pos main)
                  (throw 'unsupported nil)))))
            (nreverse definitions)))))))

(defun clutch-db-sql--same-identifier-p (a b &optional conn)
  "Compare identifiers A and B as written.
Return t when they name the same object, nil when they differ, and
`ambiguous' when their case cannot be resolved.  CONN supplies its fold rule."
  (let ((name-a (clutch-db-sql--unquote-identifier a))
        (name-b (clutch-db-sql--unquote-identifier b)))
    (cond
     ((string= a b) t)
     ((not (string-equal-ignore-case name-a name-b)) nil)
     ((and conn (eq (clutch-db-identifier-case conn) 'ascii-insensitive))
      (with-case-table ascii-case-table (string-equal-ignore-case name-a name-b)))
     ((and conn (clutch-db-identifier-case conn))
      (equal (clutch-db-sql-fold-identifier conn a)
             (clutch-db-sql-fold-identifier conn b)))
     ((and (equal a name-a) (equal b name-b)) t)
     ((and conn (string= name-a name-b)) t)
     (t 'ambiguous))))

(defun clutch-db-sql-source-chain (sql &optional dialect)
  "Return the path from normalized SQL's main statement to its table.
SQL starts with a WITH clause parsed under DIALECT.  The value is a
plist.  :levels lists (START END DEFINITION) for each SELECT on the way,
from the main statement inward, where DEFINITION is the CTE whose body
it is, or nil for the main statement.  :token is the table the last of
them reads, as written.  Each SELECT must read a single relation.
Return nil when that does not lead to a table, including when whether a
name refers to a CTE depends on the database, through its case folding
or because the CTE is the reader itself or defined after it."
  (when-let* ((definitions (clutch-db-sql-cte-definitions sql dialect)))
    (let ((start (car (clutch-db-sql--main-op-match sql dialect)))
          (end (length sql))
          (visible definitions)
          definition
          levels)
      (catch 'done
        (while t
          (let ((token (clutch-db-sql--source-table-token
                        (substring sql start end) t dialect)))
            (unless token
              (throw 'done nil))
            (push (list start end definition) levels)
            (setq definition
                  (and (not (clutch-db-sql-table-schema token))
                       (cl-loop for candidate in definitions
                                for same = (clutch-db-sql--same-identifier-p
                                            token (plist-get candidate :name))
                                when (eq same 'ambiguous)
                                do (throw 'done nil)
                                when same return candidate)))
            (unless definition
              (throw 'done (list :levels (nreverse levels) :token token)))
            ;; Whether a CTE can read itself or a later one depends on the
            ;; database: SQLite lets it, PostgreSQL reads a table instead.
            (unless (memq definition visible)
              (throw 'done nil))
            (setq visible (seq-take definitions
                                    (cl-position definition definitions))
                  start (plist-get definition :start)
                  end (plist-get definition :end))))))))

(defun clutch-db-sql-embedded-statements (sql &optional dialect)
  "Return the statements embedded in SQL under DIALECT, each normalized.
These are the bodies of the CTEs in its leading WITH clause and the
statements of its data change tables, as in DB2's or H2's SELECT * FROM
FINAL TABLE (INSERT ...)."
  (let* ((normalized (clutch-db-sql-normalize sql dialect))
         (data-change-tables
          (clutch-db-sql-code-match-positions
           normalized 0 nil
           (concat "\\b\\(?:FINAL\\|NEW\\|OLD\\)"
                   clutch-db-sql--keyword-gap-regexp "+TABLE"
                   clutch-db-sql--keyword-gap-regexp "*(")))
         statements)
    (cl-flet ((collect (open)
                (push (clutch-db-sql-normalize
                       (substring normalized (1+ open)
                                  (clutch-db-sql-matching-paren-position
                                   normalized open dialect))
                       dialect)
                      statements)))
      (when (clutch-db-sql-starts-with-keyword-p normalized '("WITH") dialect)
        (let ((masked (clutch-db-sql-mask-literal-or-comment normalized dialect))
              (case-fold-search t))
          ;; Before the main statement, a parenthesized group after AS, or
          ;; PostgreSQL's AS [NOT] MATERIALIZED, is a CTE body; any other
          ;; group lists a CTE's columns.
          (clutch-db-sql-scan-code
           normalized 0 (car (clutch-db-sql--main-op-match normalized dialect))
           (lambda (pos _char depth)
             (when (and (zerop depth)
                        (with-syntax-table clutch-db-sql--syntax-table
                          (string-match-p
                           "\\bAS\\(?:[ \t\n\r]+\\(?:NOT[ \t\n\r]+\\)?MATERIALIZED\\)?[ \t\n\r]*\\'"
                           (substring masked 0 pos))))
               (collect pos))
             nil)
           dialect "(")))
      (unless (zerop (hash-table-count data-change-tables))
        (clutch-db-sql-scan-code
         normalized 0 nil
         (lambda (pos _char _depth)
           (collect (1- (gethash pos data-change-tables)))
           nil)
         dialect data-change-tables)))
    (nreverse statements)))

(defun clutch-db-sql-modifies-data-p (sql &optional dialect)
  "Return non-nil when SQL modifies table data under DIALECT.
That is an INSERT, UPDATE, DELETE, MERGE or REPLACE, either as SQL's main
statement or embedded in it, as PostgreSQL allows in a WITH clause and
DB2 in a data change table, XTDB's ERASE, or a SELECT INTO a table.
MySQL's SELECT INTO a file or variables is not."
  (or (clutch-db-sql-starts-with-keyword-p sql '("ERASE") dialect)
      (cl-some (lambda (statement)
                 (member (clutch-db-sql-main-op-keyword statement dialect)
                         '("INSERT" "UPDATE" "DELETE" "MERGE" "REPLACE")))
               (cons sql (clutch-db-sql-embedded-statements sql dialect)))
      (when-let* ((into (clutch-db-sql-find-top-level-clause
                         sql "INTO" nil dialect)))
        (let ((case-fold-search t))
          (not (eq (string-match-p
                    "INTO[ \t\n\r]+\\(?:OUTFILE\\|DUMPFILE\\|@\\)" sql into)
                   into))))))

(defun clutch-db-sql-top-level-comma-p (sql start end &optional dialect)
  "Return non-nil when SQL has a top-level comma between START and END.
DIALECT supplies lexical rules for literals and comments."
  (clutch-db-sql-scan-code
   sql start end
   (lambda (_pos _ch depth)
     (zerop depth))
   dialect ","))

(defun clutch-db-sql-next-top-level-clause-position (sql start patterns &optional dialect)
  "Return earliest top-level clause match in SQL after START for PATTERNS.
PATTERNS is a list of case-insensitive regex fragments passed to
`clutch-db-sql-find-top-level-clause' under DIALECT."
  (car (clutch-db-sql--top-level-clause-match sql start patterns dialect)))

(defun clutch-db-sql-from-body-range (sql from-pos &optional dialect)
  "Return `(START END)' for the top-level FROM body in SQL after FROM-POS.
DIALECT supplies lexical rules for literals and comments."
  (let ((start (+ from-pos 4)))
    (list start
          (or (clutch-db-sql-next-top-level-clause-position
               sql start
               '("WHERE" "GROUP\\s-+BY" "HAVING" "ORDER\\s-+BY"
                 "LIMIT" "OFFSET" "FETCH" "FOR" "UNION" "INTERSECT"
                 "EXCEPT")
               dialect)
              (length sql)))))

(defconst clutch-db-sql--identifier-token-pattern
  "\\(?:`[^`]+`\\|\"[^\"]+\"\\|\\[[^]]+\\]\\|[^ \t\n\r\f,();.]+\\)"
  "SQL identifier token pattern accepted by source-table helpers.
Whitespace is spelled as literal characters because `[:space:]' follows
the current buffer's syntax table, and in `sql-mode' buffers a newline
ends comments instead of counting as whitespace.")

(defconst clutch-db-sql--table-token-pattern
  (concat clutch-db-sql--identifier-token-pattern
          "\\(?:\\."
          clutch-db-sql--identifier-token-pattern
          "\\)*")
  "SQL table token pattern accepted by source-table helpers.")

(defun clutch-db-sql-from-body-parts (body)
  "Return `(TABLE ALIAS)' from simple FROM BODY."
  (let ((case-fold-search t)
        (pattern (concat "\\`[ \t\n\r]*\\("
                         clutch-db-sql--table-token-pattern
                         "\\)"
                         "\\(?:[ \t\n\r]+\\(?:AS[ \t\n\r]+\\)?"
                         "\\(\"[^\"]+\"\\|`[^`]+`\\|\\[[^]]+\\]\\|[^ \t\n\r]+\\)"
                         "\\)?[ \t\n\r]*\\'")))
    (and (string-match pattern body)
         (list (match-string 1 body)
               (match-string 2 body)))))

(defun clutch-db-sql--table-raw-parts (table)
  "Return delimiter-preserving identifier parts from TABLE, or nil."
  (let ((len (length table))
        (pos 0)
        parts
        valid)
    (while (< pos len)
      (let* ((start pos)
             (quoted-end (clutch-db-sql-skip-literal-or-comment table pos t))
             (end (or quoted-end
                      (cl-loop for i from pos below len
                               when (= (aref table i) ?.) return i
                               finally return len))))
        (if (= start end)
            (setq pos len parts nil)
          (push (string-trim-right (substring table start end)) parts)
          (setq pos (clutch-db-sql--skip-blank table end))
          (cond
           ((= pos len)
            (setq valid t))
           ((= (aref table pos) ?.)
            (setq pos (clutch-db-sql--skip-blank table (1+ pos))))
           (t
            (setq pos len parts nil))))))
    (and valid (nreverse parts))))

(defun clutch-db-sql-table-qualifier (table)
  "Return the exposed table qualifier from TABLE."
  (car (last (clutch-db-sql--table-raw-parts table))))

(defun clutch-db-sql--unquote-identifier (identifier)
  "Return IDENTIFIER without SQL identifier delimiters.
A doubled closing delimiter inside, as in \"a\"\"b\", stands for one."
  (cond
   ;; A bare name, by far the most common, has no delimiters to remove.
   ((not (and (> (length identifier) 1)
              (memq (aref identifier 0) '(?\" ?` ?\[))))
    identifier)
   ((string-match "\\`\"\\(\\(?:[^\"]\\|\"\"\\)+\\)\"\\'" identifier)
    (string-replace "\"\"" "\"" (match-string 1 identifier)))
   ((string-match "\\``\\(\\(?:[^`]\\|``\\)+\\)`\\'" identifier)
    (string-replace "``" "`" (match-string 1 identifier)))
   ((string-match "\\`\\[\\(\\(?:[^]]\\|]]\\)+\\)]\\'" identifier)
    (string-replace "]]" "]" (match-string 1 identifier)))
   (t identifier)))

(defun clutch-db-sql-table-name (table)
  "Return the unquoted table name represented by TABLE."
  (when-let* ((name (clutch-db-sql-table-qualifier table)))
    (clutch-db-sql--unquote-identifier name)))

(defun clutch-db-sql-table-schema (table)
  "Return the unquoted schema qualifier represented by TABLE, or nil."
  (let ((parts (clutch-db-sql--table-raw-parts table)))
    (when (> (length parts) 1)
      (clutch-db-sql--unquote-identifier (nth (- (length parts) 2) parts)))))

(defun clutch-db-sql-table-catalog (table)
  "Return the unquoted catalog qualifier represented by TABLE, or nil."
  (let ((parts (clutch-db-sql--table-raw-parts table)))
    (when (> (length parts) 2)
      (clutch-db-sql--unquote-identifier (nth (- (length parts) 3) parts)))))

(defun clutch-db-sql--source-table-token (sql &optional simple-only dialect)
  "Return the top-level source table token for SQL under DIALECT, or nil.
When SIMPLE-ONLY is non-nil, require a direct single-table SELECT.  Derived
tables, joins, comma joins, CTEs, UNION/INTERSECT/EXCEPT, and other ambiguous
relations return nil.  The returned token preserves identifier quoting."
  (let* ((normalized (clutch-db-sql-normalize sql dialect))
         (from-pos (clutch-db-sql-find-top-level-clause
                    normalized "FROM" nil dialect)))
    (when from-pos
      (pcase-let* ((`(,start ,end)
                    (clutch-db-sql-from-body-range normalized from-pos dialect))
                   (body (string-trim (substring normalized start end))))
        (when (or (not simple-only)
                  (and (clutch-db-sql-starts-with-keyword-p
                        normalized '("SELECT") dialect)
                       (not (string-prefix-p "(" body))
                       (not (clutch-db-sql-top-level-comma-p
                             normalized start end dialect))
                       (not (clutch-db-sql-next-top-level-clause-position
                             normalized 0 '("UNION" "INTERSECT" "EXCEPT")
                             dialect))
                       (not (let ((join-pos
                                   (clutch-db-sql-find-top-level-clause
                                    normalized "JOIN" start dialect)))
                              (and join-pos (< join-pos end))))))
          (if simple-only
              (car (clutch-db-sql-from-body-parts body))
            (when (string-match (concat "\\`[ \t\n\r]*\\("
                                        clutch-db-sql--table-token-pattern
                                        "\\)")
                                body)
              (match-string 1 body))))))))

(defun clutch-db-sql-source-table (sql &optional simple-only dialect)
  "Return the top-level source table name for SQL under DIALECT, or nil.
When SIMPLE-ONLY is non-nil, require a direct single-table SELECT.  Derived
tables, joins, comma joins, CTEs, UNION/INTERSECT/EXCEPT, and other ambiguous
relations return nil."
  (when-let* ((token (clutch-db-sql--source-table-token sql simple-only dialect)))
    (clutch-db-sql-table-name token)))

(defun clutch-db-sql-simple-source-token (sql &optional dialect)
  "Return the table token of simple query SQL under DIALECT as written, or nil.
A query with a WITH clause can read the table through its CTEs."
  (or (clutch-db-sql--source-table-token sql t dialect)
      (plist-get (clutch-db-sql-source-chain
                  (clutch-db-sql-normalize sql dialect) dialect)
                 :token)))

(defun clutch-db-sql-destructive-p (sql)
  "Return non-nil if SQL is a destructive operation.
A DELETE counts after a WITH clause, and embedded in a CTE or in a data
change table.  XTDB's ERASE removes rows with their history."
  (or (clutch-db-sql-starts-with-keyword-p
       sql '("DELETE" "DROP" "TRUNCATE" "ALTER" "ERASE"))
      (and (clutch-db-sql-starts-with-keyword-p sql '("WITH"))
           (equal (clutch-db-sql-main-op-keyword sql) "DELETE"))
      (cl-some (lambda (statement)
                 (equal (clutch-db-sql-main-op-keyword statement) "DELETE"))
               (clutch-db-sql-embedded-statements sql))))

(defconst clutch-db-sql--table-history-regexp
  (let ((gap "[ \t\r\n\f]+"))
    (concat "\\bFOR" gap "\\(?:ALL" gap "\\)?"
            "\\(?:SYSTEM_TIME\\|VALID_TIME\\|BUSINESS_TIME\\|APPLICATION_TIME\\)\\b"
            "\\|\\bAS" gap "OF" gap "\\(?:TIMESTAMP\\|SCN\\)\\b"
            "\\|\\bVERSIONS" gap "BETWEEN\\b"))
  "Regexp matching a temporal clause in comment-and-literal-masked SQL.")

(defconst clutch-db-sql--row-lock-regexp
  (let ((gap "[ \t\r\n\f]+"))
    (concat "\\bFOR" gap "\\(?:NO" gap "KEY" gap "UPDATE\\|KEY" gap "SHARE\\|UPDATE\\|SHARE\\)\\b"
            "\\|\\bLOCK" gap "IN" gap "SHARE" gap "MODE\\b"))
  "Regexp matching an explicit row-locking clause in masked SQL.")

(defun clutch-db-sql--contains-code-p (sql regexp &optional dialect)
  "Return non-nil when REGEXP matches SQL code masked under DIALECT.
Masking blanks strings, quoted identifiers and comments using DIALECT's
rules, so comments between keywords become whitespace."
  (let ((case-fold-search t))
    (with-syntax-table clutch-db-sql--syntax-table
      (string-match-p
       regexp
       (clutch-db-sql-mask-literal-or-comment sql dialect t)))))

(defun clutch-db-sql-locks-rows-p (sql &optional dialect)
  "Return non-nil if SQL explicitly locks selected rows under DIALECT."
  (or (clutch-db-sql--contains-code-p sql clutch-db-sql--row-lock-regexp dialect)
      (and (plist-get dialect :backslash-escapes-optional)
           (clutch-db-sql--contains-code-p
            sql clutch-db-sql--row-lock-regexp
            (plist-put (copy-sequence dialect) :backslash-escapes nil)))))

(defun clutch-db-sql-reads-table-history-p (sql &optional dialect)
  "Return non-nil when SQL is a query of a table as of another time.
That is a temporal clause, as in FOR SYSTEM_TIME ALL of SQL:2011, SQL
Server, MariaDB, DB2 and XTDB, or Oracle's AS OF TIMESTAMP, anywhere in
SQL, or XTDB's SETTING before a query.  A row of such a result may be a
past version, which an edit by key would not reach.  The clause must
start in code, not in a literal, a quoted identifier or a comment under
DIALECT, and comments between its keywords count as blanks."
  (or (clutch-db-sql-starts-with-keyword-p sql '("SETTING") dialect)
      (clutch-db-sql--contains-code-p
       sql clutch-db-sql--table-history-regexp dialect)))

(defun clutch-db-sql-schema-affecting-p (sql)
  "Return non-nil if SQL is likely to invalidate cached schema."
  (clutch-db-sql-starts-with-keyword-p
   sql '("CREATE" "ALTER" "DROP" "TRUNCATE" "RENAME")))

(defun clutch-db-sql-pageable-query-p (sql &optional dialect)
  "Return non-nil when SQL is a SELECT accepting a pagination tail under DIALECT.
A SELECT that writes does not.  The tail would cut SELECT INTO short, and
each page would run a modification embedded in the SELECT again."
  (and (or (clutch-db-sql-starts-with-keyword-p sql '("SELECT") dialect)
           (and (clutch-db-sql-starts-with-keyword-p sql '("WITH") dialect)
                (equal (clutch-db-sql-main-op-keyword sql dialect) "SELECT")))
       (not (clutch-db-sql-find-top-level-clause sql "INTO" nil dialect))
       (not (clutch-db-sql-modifies-data-p sql dialect))))

(defun clutch-db-sql-select-query-p (sql &optional dialect)
  "Return non-nil for SQL yielding a result set without writing under DIALECT.
Rows returned by a statement that writes, such as INSERT ... RETURNING or
a SELECT whose WITH clause modifies data, display all the same."
  (or (clutch-db-sql-pageable-query-p sql dialect)
      (clutch-db-sql-starts-with-keyword-p
       sql '("DESCRIBE" "DESC" "SHOW" "EXPLAIN") dialect)))

(defun clutch-db-sql-strip-top-level-order-by (sql &optional dialect)
  "Strip a top-level ORDER BY tail from SQL under DIALECT.
Leaves nested ORDER BY clauses inside subqueries or window functions intact."
  (if-let* ((order-pos (clutch-db-sql-find-top-level-clause
                        sql "ORDER\\s-+BY" nil dialect)))
      (clutch-db-sql-trim-end (substring sql 0 order-pos))
    sql))

(defun clutch-db-sql-derived-table-body (sql &optional dialect)
  "Return SQL normalized for derived-table wrapping under DIALECT.
Top-level ORDER BY is removed when there is no top-level row limit because
it is invalid inside derived tables on some dialects and cannot change the
derived row set.  Limited result sets keep their tail clauses so wrapping
targets the user's visible result set."
  (let ((normalized (clutch-db-sql-normalize sql dialect)))
    (if (clutch-db-sql-has-top-level-row-limit-p normalized dialect)
        normalized
      (clutch-db-sql-strip-top-level-order-by normalized dialect))))

(defun clutch-db-build-count-sql (conn sql)
  "Return a COUNT(*) query for SQL using CONN's derived-table syntax.
Top-level ORDER BY is removed when there is no top-level row limit because it
cannot affect the row count.  Limited result sets keep their tail clauses so
counts target the user's visible result set.  A leading WITH clause stays in
front, as in `clutch-db-apply-where'."
  (let ((dialect (clutch-db-connection-sql-dialect conn)))
    (pcase-let ((`(,with . ,main) (clutch-db-sql-split-with-clause sql dialect)))
      (concat with
              (format "SELECT COUNT(*) FROM (%s) %s"
                      (clutch-db-sql-derived-table-body main dialect)
                      (clutch-db-derived-table-alias conn "_clutch_count"))))))

(defun clutch-db-apply-where (conn sql filter)
  "Return SQL wrapped as a derived table with outer WHERE FILTER.
CONN supplies the dialect-specific derived-table alias syntax.  Only the
main statement is wrapped: a leading WITH clause stays in front, because
SQL Server rejects WITH inside a derived table."
  (let ((dialect (clutch-db-connection-sql-dialect conn)))
    (pcase-let ((`(,with . ,main) (clutch-db-sql-split-with-clause sql dialect)))
      (concat with
              (format "SELECT * FROM (%s) %s WHERE %s"
                      (clutch-db-sql-derived-table-body main dialect)
                      (clutch-db-derived-table-alias conn "_clutch_filter")
                      filter)))))

;;;; Generic interface

;; Lifecycle

(cl-defgeneric clutch-db-disconnect (conn)
  "Disconnect CONN from the database server.")

(cl-defgeneric clutch-db-live-p (conn)
  "Return non-nil if CONN is still connected and usable."
  (ignore conn)
  nil)

(cl-defgeneric clutch-db-error-details (conn)
  "Return structured error details for CONN, or nil."
  (ignore conn)
  nil)

(cl-defgeneric clutch-db-clear-error-details (conn)
  "Forget any backend-local structured error details for CONN."
  (ignore conn)
  nil)

(cl-defgeneric clutch-db-init-connection (conn)
  "Perform post-connect initialization on CONN.
For example, SET NAMES utf8mb4 on MySQL.")

(cl-defmethod clutch-db-init-connection ((_conn t))
  "Default: no post-connect initialization is needed."
  nil)

(cl-defgeneric clutch-db-backend-key (conn)
  "Return the registered backend key for CONN, or nil when unknown.")

(cl-defmethod clutch-db-backend-key ((_conn t))
  "Fallback implementation for opaque connection objects."
  nil)

(cl-defgeneric clutch-db-manual-commit-p (conn)
  "Return non-nil when CONN is in manual-commit mode.")

(cl-defmethod clutch-db-manual-commit-p ((_conn t))
  "Fallback implementation for backends without manual-commit mode."
  nil)

(cl-defgeneric clutch-db-manual-commit-supported-p (conn)
  "Return non-nil when CONN supports Clutch-managed manual commit.")

(cl-defmethod clutch-db-manual-commit-supported-p ((_conn t))
  "Fallback implementation for backends without manual-commit support."
  nil)

(cl-defgeneric clutch-db-transaction-open-p (conn)
  "Return t when CONN's server reported an open transaction, nil when not.
The report came with the reply to the last statement that succeeded.
Return `unknown' when the backend cannot tell.")

(cl-defmethod clutch-db-transaction-open-p ((_conn t))
  "Return `unknown', as the backend reports no transaction status."
  'unknown)

(cl-defgeneric clutch-db-commit (conn)
  "Finish the current transaction on CONN.
Return `rolled-back' when the backend had to roll back an already failed
transaction instead of committing it.  Other successful commits may return
any value except `rolled-back'.")

(cl-defmethod clutch-db-commit ((_conn t))
  "Fallback implementation for backends without explicit commit support."
  nil)

(cl-defgeneric clutch-db-rollback (conn)
  "Roll back the current transaction on CONN.")

(cl-defmethod clutch-db-rollback ((_conn t))
  "Fallback implementation for backends without explicit rollback support."
  nil)

(cl-defgeneric clutch-db-set-auto-commit (conn auto-commit)
  "Set CONN's auto-commit mode.
AUTO-COMMIT non-nil enables auto-commit; nil enables manual-commit.")

(cl-defmethod clutch-db-set-auto-commit ((_conn t) _auto-commit)
  "Signal unsupported runtime auto-commit toggling for this backend."
  (user-error "Manual commit is not supported by this connection"))

(defun clutch-db--signal-batch-outcome-uncertain
    (phase original-error &optional recovery-error)
  "Signal that a mutation batch outcome is uncertain.
PHASE is either `commit' or `recovery'.  ORIGINAL-ERROR is the condition that
started that phase.  RECOVERY-ERROR is the failed recovery condition, when
PHASE is `recovery'."
  (signal
   'clutch-db-batch-outcome-uncertain
   (list
    (if recovery-error
        (format "Mutation batch failed (%s); recovery also failed (%s); outcome is uncertain"
                (clutch-db--error-message original-error)
                (clutch-db--error-message recovery-error))
      (format "Mutation batch commit failed (%s); commit outcome is uncertain"
              (clutch-db--error-message original-error)))
    :phase phase
    :original original-error
    :recovery recovery-error)))

(defun clutch-db--recover-batch-or-signal-uncertain
    (original-error recover)
  "Call RECOVER after ORIGINAL-ERROR or signal an uncertain batch outcome."
  (condition-case recovery-error
      (funcall recover)
    ((error quit)
     (clutch-db--signal-batch-outcome-uncertain
      'recovery original-error recovery-error))))

(defun clutch-db--call-batch-body-with-recovery (function recover)
  "Call FUNCTION, using RECOVER if it signals.
After successful recovery, re-signal FUNCTION's original condition."
  (condition-case original-error
      (funcall function)
    ((error quit)
     (clutch-db--recover-batch-or-signal-uncertain
      original-error recover)
     (signal (car original-error) (cdr original-error)))))

(defun clutch-db--call-with-transaction-boundary
    (open function commit rollback)
  "Call FUNCTION inside a transaction opened by OPEN.
COMMIT finishes successful work.  ROLLBACK recovers a FUNCTION failure before
the original condition is re-signaled.  A failed rollback or any COMMIT error
signals `clutch-db-batch-outcome-uncertain'; COMMIT errors are never followed
by rollback because the server may already have committed."
  (funcall open)
  (let ((result
         (clutch-db--call-batch-body-with-recovery function rollback)))
    (condition-case commit-error
        (progn
          (funcall commit)
          result)
      ((error quit)
       (clutch-db--signal-batch-outcome-uncertain
        'commit commit-error)))))

(defun clutch-db--call-with-savepoint-boundary
    (open function release recover)
  "Call FUNCTION inside a savepoint opened by OPEN.
RELEASE finishes successful work.  RECOVER rolls back to the savepoint after a
FUNCTION or RELEASE failure, then the original condition is re-signaled.  A
failed recovery signals `clutch-db-batch-outcome-uncertain'."
  (funcall open)
  (let ((result
         (clutch-db--call-batch-body-with-recovery function recover)))
    (condition-case release-error
        (progn
          (funcall release)
          result)
      ((error quit)
       (clutch-db--recover-batch-or-signal-uncertain
        release-error recover)
       (signal (car release-error) (cdr release-error))))))

(defvar clutch-db--savepoint-sequence 0
  "Sequence used to generate collision-resistant staged-submit savepoint names.")

(defconst clutch-db--savepoint-namespace
  (format "%d_%d" (emacs-pid) (random most-positive-fixnum))
  "Process-local namespace for staged-submit SQL savepoints.")

(defun clutch-db--call-with-sql-savepoint (conn function ensure-transaction)
  "Call FUNCTION inside a SQL savepoint on CONN.
ENSURE-TRANSACTION is called before creating the savepoint and must leave an
outer transaction open without committing user work."
  (let ((name (format "clutch_submit_%s_%d"
                      clutch-db--savepoint-namespace
                      (cl-incf clutch-db--savepoint-sequence))))
    (clutch-db--call-with-savepoint-boundary
     (lambda ()
       (funcall ensure-transaction)
       (clutch-db-query conn (format "SAVEPOINT %s" name)))
     function
     (lambda ()
       (clutch-db-query conn (format "RELEASE SAVEPOINT %s" name)))
     (lambda ()
       (clutch-db-query conn (format "ROLLBACK TO SAVEPOINT %s" name))
       (clutch-db-query conn (format "RELEASE SAVEPOINT %s" name))))))

(cl-defgeneric clutch-db-call-with-atomic-batch (conn function)
  "Call zero-argument FUNCTION as one atomic mutation batch on CONN.
In Auto mode, use a backend-owned transaction and commit all work when FUNCTION
returns.  In Manual mode, use a savepoint inside the user-owned transaction and
leave that outer transaction uncommitted.  In either mode, roll back all work
performed by FUNCTION when it signals and preserve the selected transaction
mode.  A backend that cannot restore its original session mode after a known
outcome may signal `clutch-db-session-restore-error' with an `:outcome' of
`committed' or `rolled-back'.  An unknown commit outcome or failed recovery
signals `clutch-db-batch-outcome-uncertain'.")

(cl-defmethod clutch-db-call-with-atomic-batch ((_conn t) _function)
  "Reject atomic mutation batches on unsupported connections."
  (user-error "Atomic mutation submission is not supported by this connection"))

(cl-defgeneric clutch-db-schema-transaction-effect (conn sql)
  "Return dirty-cache effect for successful schema SQL on CONN.
SQL is known to affect schema metadata.  Return `dirty' when the SQL leaves
uncommitted work, `clear' when it commits the transaction, or nil when the
backend should preserve the current dirty state.")

(cl-defmethod clutch-db-schema-transaction-effect ((_conn t) _sql)
  "Preserve dirty state for backends without declared DDL transaction semantics."
  nil)

(cl-defgeneric clutch-db-eager-schema-refresh-p (conn)
  "Return non-nil when CONN should refresh schema synchronously on connect.")

(cl-defmethod clutch-db-eager-schema-refresh-p ((_conn t))
  "Most backends refresh schema immediately after connect."
  t)

(cl-defgeneric clutch-db-object-name-search-p (conn)
  "Return non-nil when CONN matches an object name by prefix search.
Only a backend whose `clutch-db-search-table-entries' returns the same
entries for a name as `clutch-db-browseable-object-entries' would, and whose
full listing is too slow for a per-command lookup, should say so.")

(cl-defmethod clutch-db-object-name-search-p ((_conn t))
  "Most backends match an object name against their full listing."
  nil)

(cl-defgeneric clutch-db-completion-sync-columns-p (conn)
  "Return non-nil when completion may load a table's full column list on CONN.")

(cl-defmethod clutch-db-completion-sync-columns-p ((_conn t))
  "Allow full column lists by default."
  t)

(cl-defgeneric clutch-db-completion-deferred-columns-p (conn)
  "Return non-nil when CONN defers uncached completion column metadata.")

(cl-defmethod clutch-db-completion-deferred-columns-p ((_conn t))
  "Allow interactive completion to wait for column names by default."
  nil)

(cl-defgeneric clutch-db-refresh-schema-async (conn callback &optional errback
                                                   idle-delay)
  "Start an asynchronous schema refresh for CONN.
CALLBACK receives the table name list on success.  ERRBACK receives
an error message string on failure.  Return non-nil when async refresh
was started, nil when unsupported.
IDLE-DELAY, when non-nil, delays low-priority idle refresh work by at least
that many seconds before it may run.")

(cl-defmethod clutch-db-refresh-schema-async ((_conn t) _callback
                                              &optional _errback _idle-delay)
  "Backends without asynchronous schema refresh support return nil."
  nil)

(cl-defgeneric clutch-db-referencing-keys-async
    (conn table callback &optional errback schema catalog continue)
  "Read TABLE's incoming keys on CONN without blocking, observing CONTINUE.
CALLBACK receives the keys; ERRBACK receives an error message on failure.
SCHEMA and CATALOG qualify TABLE.  Return nil without calling CALLBACK when
unsupported; otherwise return non-nil.")

(cl-defmethod clutch-db-referencing-keys-async
  ((_conn t) _table _callback &optional _errback _schema _catalog _continue)
  "Decline asynchronous incoming keys on this backend."
  nil)

(cl-defgeneric clutch-db-table-relations-async
    (conn table callback &optional errback schema catalog continue)
  "Read TABLE's columns and both directions of keys on CONN without blocking.
CALLBACK receives a plist with :columns, :foreign-keys and :referencing-keys.
ERRBACK receives an error message on failure.  SCHEMA and CATALOG qualify TABLE.
CONTINUE, when non-nil, is called before each request; nil stops the load.
Return non-nil when started, nil without calling CALLBACK when unsupported.")

(cl-defmethod clutch-db-table-relations-async
  ((_conn t) _table _callback &optional _errback _schema _catalog _continue)
  "Decline asynchronous relation metadata on this backend."
  nil)

(defun clutch-db--metadata-outcome (callback errback)
  "Return an outcome handler using metadata CALLBACK and ERRBACK contracts."
  (lambda (data error)
    (if error
        (when errback (funcall errback (clutch-db--error-message error)))
      (funcall callback data))))

(defun clutch-db--metadata-request-series (send requests decode callback continue)
  "Run metadata REQUESTS through asynchronous SEND, then DECODE.
SEND takes a request and an outcome function receiving its result and an
error.  Return non-nil after dispatch, or nil while the transport is busy
without calling the outcome function.
CALLBACK receives decoded data and nil, or nil and an error condition.
CONTINUE, when supplied, decides whether another request may be sent."
  (let (results settled)
    (cl-labels
        ((fail (err)
           (unless settled
             (setq settled t)
             (funcall callback nil err)))
         (next ()
           (unless settled
             (cond
              ((and continue (not (funcall continue)))
               (fail '(clutch-db-error "Metadata load cancelled")))
              ((null requests)
               (let ((outcome (condition-case err
                                  (cons (funcall decode (nreverse results)) nil)
                                (error (cons nil err)))))
                 (setq settled t)
                 (funcall callback (car outcome) (cdr outcome))))
              (t
               (condition-case err
                   (let ((request (pop requests)))
                     (unless (funcall send request
                                      (lambda (result error)
                                        (if error (fail error)
                                          (push result results)
                                          (next))))
                       (push request requests)
                       (run-with-timer 0.02 nil #'next)))
                 (error
                  (if settled (signal (car err) (cdr err))
                    (fail err)))))))))
      (next))))

(cl-defgeneric clutch-db-column-details-async
    (conn table callback &optional errback schema catalog)
  "Start an asynchronous column-detail fetch for TABLE on CONN.
CALLBACK receives the column detail plist list on success.  ERRBACK
receives an error message string on failure.  SCHEMA and CATALOG qualify
TABLE as in `clutch-db-column-details'.  Return non-nil when async fetch
was started, nil when unsupported.")

(cl-defmethod clutch-db-column-details-async ((_conn t) _table _callback
                                              &optional _errback _schema _catalog)
  "Backends without asynchronous column detail support return nil."
  nil)

(cl-defgeneric clutch-db-list-columns-async
    (conn table callback &optional errback schema catalog)
  "Start an asynchronous column-name fetch for TABLE on CONN.
CALLBACK receives the column name list on success.  ERRBACK receives an
error message string on failure.  SCHEMA and CATALOG qualify TABLE as in
`clutch-db-column-details'.  Return non-nil when async fetch was started,
nil when unsupported.")

(cl-defmethod clutch-db-list-columns-async ((_conn t) _table _callback
                                            &optional _errback _schema _catalog)
  "Backends without asynchronous column-name support return nil."
  nil)

(cl-defgeneric clutch-db-foreign-keys-async
    (conn table callback &optional errback schema catalog)
  "Start an asynchronous foreign-key fetch for TABLE on CONN.
CALLBACK receives the foreign-key alist on success.  ERRBACK receives an
error message string on failure.  SCHEMA and CATALOG qualify TABLE as in
`clutch-db-column-details'.  Return nil when unsupported.  An idle fetch
returns a function that cancels it before dispatch and returns non-nil
on success.  Other backends return non-nil when started.")

(cl-defmethod clutch-db-foreign-keys-async ((_conn t) _table _callback
                                             &optional _errback _schema _catalog)
  "Backends without asynchronous foreign-key metadata support return nil."
  nil)

(defun clutch-db--schedule-idle-metadata-call (conn callback errback fn
                                                    &optional initial-delay
                                                    &rest args)
  "Schedule metadata FN for CONN on the main thread once Emacs is idle.
CALLBACK receives the result of calling FN with CONN and ARGS.
ERRBACK receives an error-message string when the work fails.
INITIAL-DELAY, when positive, is the idle delay before the first attempt.
Return a function that cancels the call if it is still queued."
  (let (timer)
    (cl-labels
        ((schedule (delay)
           (setq timer (run-with-idle-timer delay nil #'run)))
         (run ()
           (setq timer nil)
           (if (clutch-db-live-p conn)
               (if (or (clutch-db-in-use-p conn)
                       (gethash conn clutch-db--idle-metadata-connections))
                   (schedule 0.1)
                 (puthash conn t clutch-db--idle-metadata-connections)
                 (unwind-protect
                     (condition-case err
                         (funcall callback (apply fn conn args))
                       (error
                        (when errback
                          (funcall errback (clutch-db--error-message err)))))
                   (remhash conn clutch-db--idle-metadata-connections)))
             (when errback (funcall errback "Connection closed")))))
      (schedule (or initial-delay 0))
      (lambda ()
        (when timer
          (cancel-timer timer)
          (setq timer nil)
          t)))))

;; Query

(cl-defgeneric clutch-db-query (conn sql)
  "Execute SQL on CONN and return a `clutch-db-result'.")

(cl-defgeneric clutch-db-query-async (conn sql callback)
  "Start SQL on CONN without blocking Emacs and return non-nil.
CALLBACK is later called once with RESULT and ERROR: a
`clutch-db-result' and nil, or nil and a `clutch-db-error' condition.
Return nil, without calling CALLBACK, when CONN cannot run SQL without
blocking.")

(cl-defmethod clutch-db-query-async ((_conn t) _sql _callback)
  "Return nil because this backend cannot run SQL without blocking."
  nil)

(cl-defgeneric clutch-db--stream-export-rows (conn sql emit callback)
  "Stream SQL on CONN, calling EMIT with rows and column names, then CALLBACK.
The file writer needs names for its header.  A grid already owns its columns."
  (:method (_conn _sql _emit _callback) nil))

(cl-defgeneric clutch-db-delimited-export-async
    (conn sql delimiter header null-text function callback)
  "Start streaming the result of SQL on CONN as text and return non-nil.
Fields are separated by DELIMITER, a character, and quoted when they
contain it, a double quote or a line break, or equal NULL-TEXT, with
double quotes doubled; SQL NULL is NULL-TEXT, unquoted.  HEADER non-nil
starts the text with the column names.  FUNCTION is called in order,
from timers, with the next part of the text and the number of rows it
holds, or with decoded rows, nil and their column names for the writer
to format.  It may wait, as writing a remote file does, and is not called
again until it returns.  A row consumer returning \='stop needs no more
cursor batches.  CALLBACK is later called once, as for
`clutch-db-query-async', after FUNCTION's last call has returned.
Return nil, calling neither, when CONN cannot stream SQL.")

(cl-defmethod clutch-db-delimited-export-async
    (conn sql _delimiter _header _null-text function callback)
  "Stream SQL on CONN for the file writer, passing its rows to FUNCTION.
Deliver completion to CALLBACK."
  (clutch-db--stream-export-rows
   conn sql (lambda (rows names) (funcall function rows nil names)) callback))

(cl-defgeneric clutch-db-stream-rows-async (conn sql function callback)
  "Stream SQL on CONN, calling FUNCTION with each batch of decoded rows.
CALLBACK receives the final result without accumulated rows, or an error,
as in `clutch-db-query-async'.  Return nil to decline before starting.")

(cl-defmethod clutch-db-stream-rows-async (conn sql function callback)
  "Stream SQL on CONN, delivering rows to FUNCTION and completion to CALLBACK."
  (clutch-db--stream-export-rows
   conn sql (lambda (rows _names) (funcall function rows)) callback))

(cl-defgeneric clutch-db-result-query-p (conn sql)
  "Return non-nil when SQL should render as a tabular result for CONN.")

(cl-defmethod clutch-db-result-query-p ((conn t) sql)
  "Return non-nil when SQL is a normal SQL result-set query for CONN."
  (let ((trimmed (clutch-db-sql-strip-leading-comments sql)))
    (when (or (string-prefix-p "#" trimmed)
              (string-prefix-p "//" trimmed)
              (string-match-p
               "\\`\\(?:SELECT\\|WITH\\|DESCRIBE\\|DESC\\|SHOW\\|EXPLAIN\\)\\b"
               (upcase trimmed)))
      (clutch-db-sql-select-query-p
       sql (clutch-db-connection-sql-dialect conn)))))

(cl-defgeneric clutch-db-query-result-context (conn sql)
  "Return result-buffer context plist for SQL on CONN.")

(cl-defmethod clutch-db-query-result-context ((_conn t) _sql)
  "Default: return no additional result-buffer context."
  nil)

(cl-defgeneric clutch-db-execute-params (conn sql params)
  "Execute SQL on CONN with positional PARAMS.
SQL uses `?' placeholders.  PARAMS is a list of Elisp values.
Return the same shape as `clutch-db-query'.")

(cl-defmethod clutch-db-execute-params ((conn t) sql params)
  "Fallback parameter execution for CONN by literal substitution.
Substitute PARAMS into SQL before calling `clutch-db-query'."
  (clutch-db-query
   conn
   (clutch-db-substitute-params sql params
                                (lambda (param)
                                  (clutch-db-value-to-literal
                                   conn param))
                                (clutch-db-connection-sql-dialect conn))))

(cl-defgeneric clutch-db-interrupt-query (conn)
  "Interrupt the current query on CONN.
Return non-nil when the query was handed off to a backend-specific
interrupt path and the connection should remain usable.")

(cl-defmethod clutch-db-interrupt-query ((_conn t))
  "Backends without query interrupt support return nil."
  nil)

(cl-defgeneric clutch-db-interrupt-metadata (conn)
  "Interrupt the current metadata request on CONN when supported.
Return non-nil if cancellation was requested, nil to wait for its reply."
  (clutch-db-interrupt-query conn))

(cl-defgeneric clutch-db-build-paged-sql (conn base-sql page-num page-size
                                          &optional order-by page-offset)
  "Build a paginated SQL query for CONN's dialect.
BASE-SQL is the original query.  PAGE-NUM is 0-based, PAGE-SIZE is
the row limit.  ORDER-BY is (COL-NAME . DIRECTION) or nil.  PAGE-OFFSET,
when non-nil, overrides PAGE-NUM for last-window pagination.")

(cl-defmethod clutch-db-build-paged-sql ((conn t) base-sql page-num page-size
                                         &optional order-by page-offset)
  "Build a LIMIT/OFFSET paginated SQL query for CONN from BASE-SQL.
PAGE-NUM is zero-based, PAGE-SIZE limits each page, and ORDER-BY
controls the optional sort clause.  PAGE-OFFSET overrides PAGE-NUM
when non-nil."
  (let ((dialect (clutch-db-connection-sql-dialect conn)))
    (if (clutch-db-sql-has-top-level-row-limit-p base-sql dialect)
        base-sql
      (let* ((trimmed (clutch-db-sql-trim-end base-sql))
             (sortable-sql (if order-by
                               (clutch-db-sql-strip-top-level-order-by
                                trimmed dialect)
                             trimmed))
             (offset (or page-offset (* page-num page-size)))
             (order-clause (when order-by
                             (format " ORDER BY %s %s"
                                     (clutch-db-escape-identifier
                                      conn (car order-by))
                                     (cdr order-by)))))
        (format "%s%s LIMIT %d OFFSET %d"
                sortable-sql (or order-clause "") page-size offset)))))

(cl-defgeneric clutch-db-paged-sql-requires-unique-labels-p (conn)
  "Return non-nil when paged SQL for CONN wraps the query in a view.
A view wrapper, such as Oracle's ROWNUM pagination at non-zero offsets,
rejects duplicate column names.")

(cl-defmethod clutch-db-paged-sql-requires-unique-labels-p ((_conn t))
  "Return nil because LIMIT/OFFSET and OFFSET/FETCH do not wrap in a view."
  nil)

(cl-defgeneric clutch-db-paged-sql-ambiguous-column-error-p (conn error)
  "Return non-nil when ERROR on CONN is a view-wrapper duplicate-column error.
For example, Oracle's ROWNUM pagination fails with ORA-00918 on a valid
top-level JOIN whose projected columns share a name.")

(cl-defmethod clutch-db-paged-sql-ambiguous-column-error-p ((_conn t) _error)
  "Return nil when CONN's paged SQL does not wrap projections in a view."
  nil)

;; SQL dialect

(cl-defgeneric clutch-db-escape-identifier (conn name)
  "Escape NAME as a SQL identifier for CONN's dialect.")

(cl-defgeneric clutch-db-identifier-case (conn)
  "Return the identifier case rule for CONN.
`upper' and `lower' fold bare identifiers only.  `ascii-insensitive'
compares even quoted identifiers ignoring ASCII case.  The lower fold
only changes ASCII letters.  Return nil when
the backend has no fixed rule.")

(cl-defmethod clutch-db-identifier-case ((_conn t))
  "Return nil for an unspecified identifier case rule."
  nil)

(defun clutch-db-assoc-column (conn name alist)
  "Find resolved column NAME in ALIST using CONN's identifier case rule."
  (when name
    (if (eq (clutch-db-identifier-case conn) 'ascii-insensitive)
        (with-case-table ascii-case-table (assoc-string name alist t))
      (assoc name alist))))

(defun clutch-db-sql-fold-identifier (conn token)
  "Return identifier TOKEN as named in the catalog of CONN's database.
A quoted TOKEN keeps its case, and an unquoted one folds as
`clutch-db-identifier-case' states."
  (let ((name (clutch-db-sql--unquote-identifier token)))
    (if (not (equal name token))
        name
      (pcase (clutch-db-identifier-case conn)
        ('upper (upcase name))
        ('lower (with-case-table ascii-case-table (downcase name)))
        (_ name)))))

(cl-defgeneric clutch-db--source-table-name (conn token)
  "Return source table name for CONN and SQL table TOKEN.")

(cl-defmethod clutch-db--source-table-name ((conn t) token)
  "Return the name of the table that SQL table TOKEN names on CONN.
It is folded as `clutch-db-sql-fold-identifier' folds it."
  (when-let* ((name (clutch-db-sql-table-qualifier token)))
    (clutch-db-sql-fold-identifier conn name)))

(cl-defgeneric clutch-db--source-table-schema (conn token)
  "Return source schema for CONN and SQL table TOKEN, or nil.")

(cl-defmethod clutch-db--source-table-schema ((_conn t) token)
  "Return nil because TOKEN has no default schema-aware metadata scope."
  (ignore token)
  nil)

(cl-defgeneric clutch-db--source-table-catalog (conn token)
  "Return source catalog for CONN and SQL table TOKEN, or nil.")

(cl-defmethod clutch-db--source-table-catalog ((_conn t) token)
  "Return nil because TOKEN has no default catalog-aware metadata scope."
  (ignore token)
  nil)

(cl-defgeneric clutch-db-escape-literal (conn value)
  "Escape VALUE as a SQL string literal for CONN's dialect.")

(cl-defgeneric clutch-db-derived-table-alias (conn alias)
  "Return CONN's derived-table alias clause for ALIAS.")

(cl-defmethod clutch-db-derived-table-alias ((_conn t) alias)
  "Return the default SQL derived-table alias clause for ALIAS."
  (format "AS %s" alias))

(defconst clutch-db-number-regexp
  "\\`[+-]?\\(?:[0-9]+\\(?:\\.[0-9]*\\)?\\|\\.[0-9]+\\)\\(?:[eE][+-]?[0-9]+\\)?\\'"
  "Regexp matching a number typed as text, with an optional fraction and exponent.")

(cl-defstruct (clutch-db-param
               (:constructor clutch-db-param-create)
               (:conc-name clutch-db-param--))
  "A SQL parameter value with optional backend type metadata.
VALUE is the raw Elisp value.  TYPE is backend-specific metadata such as a
PostgreSQL type name."
  value type)

(defun clutch-db-typed-param (value type)
  "Return VALUE tagged with backend TYPE for parameterized SQL.
When TYPE is nil, return VALUE unchanged."
  (if type
      (clutch-db-param-create :value value :type type)
    value))

(defun clutch-db-param-value (param)
  "Return PARAM's raw value, ignoring type metadata."
  (if (clutch-db-param-p param)
      (clutch-db-param--value param)
    param))

(defun clutch-db-param-type (param)
  "Return PARAM's backend type metadata, or nil."
  (when (clutch-db-param-p param)
    (clutch-db-param--type param)))

(defun clutch-db-param-values (params)
  "Return PARAMS with backend type metadata removed."
  (mapcar #'clutch-db-param-value params))

(defun clutch-db--basic-value-to-literal (conn value &optional fallback-format-fn)
  "Render VALUE as a SQL literal for CONN.
FALLBACK-FORMAT-FN formats non-scalar result values before string escaping.
When absent, non-scalar values fall back to `format' with `%S'."
  (cond
   ((null value) "NULL")
   ((numberp value) (number-to-string value))
   ((stringp value) (clutch-db-escape-literal conn value))
   ((clutch-db-format-temporal value)
    (clutch-db-escape-literal conn (clutch-db-format-temporal value)))
   ((or (hash-table-p value) (vectorp value))
    (clutch-db-escape-literal
     conn
     (clutch--json-serialize-text value "parameter value")))
   (t
    (clutch-db-escape-literal
     conn
     (if fallback-format-fn
         (funcall fallback-format-fn value)
       (format "%S" value))))))

(cl-defgeneric clutch-db-value-to-typed-literal
    (conn value type fallback-format-fn)
  "Render VALUE as a SQL literal for CONN using backend TYPE metadata.")

(cl-defmethod clutch-db-value-to-typed-literal
    ((conn t) value _type fallback-format-fn)
  "Render VALUE for CONN, ignoring backend TYPE metadata by default."
  (clutch-db--basic-value-to-literal conn value fallback-format-fn))

(defun clutch-db-value-to-literal (conn param &optional fallback-format-fn)
  "Render PARAM as a SQL literal for CONN.
PARAM may be a raw value or a `clutch-db-param' with backend type metadata.
FALLBACK-FORMAT-FN formats non-scalar result values before string escaping."
  (let ((value (clutch-db-param-value param))
        (type (clutch-db-param-type param)))
    (if type
        (clutch-db-value-to-typed-literal conn value type fallback-format-fn)
      (clutch-db--basic-value-to-literal conn value fallback-format-fn))))

(defun clutch-db-substitute-params (sql params render-fn &optional dialect)
  "Return SQL with PARAMS substituted using RENDER-FN.
SQL uses `?' positional placeholders; `clutch-db-sql-map-placeholders'
decides which question marks are placeholders.  PARAMS is a list of
parameter values.  RENDER-FN is called once per parameter and must return
the replacement string.  DIALECT is a `clutch-db-sql-dialect' plist
deciding where literals end."
  (let* ((remaining params)
         (rendered
          (clutch-db-sql-map-placeholders
           sql
           (lambda (_index)
             (unless remaining
               (signal 'clutch-db-error
                       (list (format "Not enough parameters for SQL template: %s" sql))))
             (prog1 (funcall render-fn (car remaining))
               (setq remaining (cdr remaining))))
           dialect)))
    (when remaining
      (signal 'clutch-db-error
              (list (format "Too many parameters for SQL template: %s" sql))))
    (car rendered)))

;; Schema

(cl-defgeneric clutch-db-list-tables (conn)
  "Return a list of table name strings for CONN's current database.")

(cl-defgeneric clutch-db-schema-tables-async (conn schema callback &optional errback)
  "Fetch table names in SCHEMA on CONN without changing the session's schema.
Call CALLBACK with the names, or ERRBACK with an error message.  Return
non-nil when started, nil when unsupported.")

(cl-defmethod clutch-db-schema-tables-async ((_conn t) _schema _callback
                                             &optional _errback)
  "Return nil for backends without scoped table completion."
  nil)

(cl-defgeneric clutch-db-list-schemas (conn)
  "Return switchable schema/database names for CONN, or nil when unsupported.")

(cl-defmethod clutch-db-list-schemas ((_conn t))
  "Backends without schema enumeration support return nil."
  nil)

(cl-defgeneric clutch-db-current-schema (conn)
  "Return CONN's effective current schema/database, or nil when not applicable.")

(cl-defmethod clutch-db-current-schema ((_conn t))
  "Default: no current schema abstraction."
  nil)

(cl-defgeneric clutch-db-resolution-context (conn)
  "Return what an unqualified table name on CONN resolves in.
The value comes from the server where it can, and is only compared with
`equal', to tell whether a name resolves as it did when a result was
produced.")

(cl-defmethod clutch-db-resolution-context ((conn t))
  "Return CONN's database and current schema."
  (list (clutch-db-database conn) (clutch-db-current-schema conn)))

(cl-defgeneric clutch-db-set-current-schema (conn schema)
  "Switch CONN to SCHEMA for subsequent metadata and query context.")

(cl-defmethod clutch-db-set-current-schema ((_conn t) _schema)
  "Default: runtime schema switching is unsupported."
  (user-error "This backend does not support switching schemas"))

(cl-defgeneric clutch-db-namespace-switch-p (conn sql)
  "Return non-nil when SQL, having succeeded on CONN, may have moved it.
CONN's current schema then names the namespace that CONN is in, and
`clutch-db-update-namespace-params' gives it.")

(cl-defmethod clutch-db-namespace-switch-p ((_conn t) _sql)
  "Backends whose statements never switch the namespace return nil."
  nil)

(cl-defgeneric clutch-db-update-namespace-params (conn params)
  "Return connection PARAMS updated with CONN's current namespace.")

(cl-defmethod clutch-db-update-namespace-params ((conn t) params)
  "Store CONN's current schema in a copy of connection PARAMS."
  (let ((schema (clutch-db-current-schema conn)))
    (unless schema
      (error "Backend switched namespace without reporting a current schema"))
    (plist-put (copy-sequence params) :schema schema)))

(cl-defgeneric clutch-db-metadata-scope (conn)
  "Return the scope of CONN's metadata when its current schema is not all of it.
Return an alist of catalog, schema or search-path entries, as applicable,
from the last server reply without asking again.  It is read before each
statement to tell whether the statement moved CONN.")

(cl-defmethod clutch-db-metadata-scope ((_conn t))
  "Return nil, as CONN's current schema is the scope of its metadata."
  nil)

(cl-defgeneric clutch-db-unreachable-namespace (conn)
  "Return the namespace CONN is in when a new connection cannot return to it.
Return nil when the parameters recorded for the session lead back there.")

(cl-defmethod clutch-db-unreachable-namespace ((_conn t))
  "Return nil, as the recorded parameters lead back to the namespace."
  nil)

(cl-defgeneric clutch-db-namespace-reconnect-params (conn params namespace)
  "Return replacement PARAMS when switching CONN to NAMESPACE needs reconnecting.")

(cl-defmethod clutch-db-namespace-reconnect-params ((_conn t) _params _namespace)
  "Default to switching the namespace within the existing connection."
  nil)

(cl-defgeneric clutch-db-list-table-entries (conn &optional all-schemas)
  "Return browseable table-like object entries for CONN.
With ALL-SCHEMAS, include tables in other visible schemas when supported.
Each entry is a plist containing at least :name and :type, and may also
include :schema, :source-schema, :target-schema, :target-name, and :comment.")

(cl-defmethod clutch-db-list-table-entries ((conn t) &optional _all-schemas)
  "Default table-entry implementation for CONN.
Derived from `clutch-db-list-tables'."
  (mapcar (lambda (table)
            (list :name table
                  :type "TABLE"))
          (clutch-db-list-tables conn)))

(cl-defgeneric clutch-db-list-columns (conn table)
  "Return a list of column name strings for TABLE on CONN.")

(cl-defgeneric clutch-db-completion-prefix-fetcher (conn)
  "Return a background prefix search function for CONN, or nil.
The function takes CONN, TABLE (nil for table names), PREFIX, a callback
receiving names, and an error callback receiving a message.")

(cl-defmethod clutch-db-completion-prefix-fetcher ((_conn t))
  "Use ordinary completion on backends without background prefix search."
  nil)

(cl-defgeneric clutch-db-complete-tables (conn prefix)
  "Return table name candidates for PREFIX on CONN, or nil when unsupported.")

(cl-defmethod clutch-db-complete-tables ((_conn t) _prefix)
  "Backends without direct completion support return nil."
  nil)

(cl-defgeneric clutch-db-search-table-entries (conn prefix)
  "Return table entry plists matching PREFIX on CONN, or nil when unsupported.")

(cl-defmethod clutch-db-search-table-entries ((conn t) prefix)
  "Default table entry search for CONN and PREFIX.
Derived from `clutch-db-complete-tables'."
  (mapcar (lambda (name) (list :name name :type "TABLE"))
          (clutch-db-complete-tables conn prefix)))

(cl-defgeneric clutch-db-find-table-entry (conn name)
  "Return the exact table-like entry named NAME on CONN, or nil.")

(cl-defmethod clutch-db-find-table-entry ((conn t) name)
  "Find NAME exactly in the table-entry search results for CONN."
  (cl-find-if
   (lambda (entry)
     (string= name (or (plist-get entry :name) "")))
   (clutch-db-search-table-entries conn name)))

(cl-defgeneric clutch-db-browseable-object-entries (conn)
  "Return the base browseable object entry list for CONN.
This is the fast object-discovery snapshot used by clutch's object picker.")

(cl-defmethod clutch-db-browseable-object-entries ((conn t))
  "Default browseable-object snapshot for CONN.
Merges direct table-like entries with empty-prefix search-discovered entries."
  (append (clutch-db-list-table-entries conn)
          (clutch-db-search-table-entries conn "")))

(cl-defgeneric clutch-db-complete-columns (conn table prefix)
  "Return column candidates for TABLE and PREFIX on CONN.
Return nil when the backend does not support direct column completion.")

(cl-defmethod clutch-db-complete-columns ((_conn t) _table _prefix)
  "Backends without direct column completion support return nil."
  nil)

(cl-defgeneric clutch-db-list-objects (conn category)
  "Return object entry plists for CATEGORY on CONN.
CATEGORY is one of: indexes, sequences, procedures, functions, triggers.")

(cl-defmethod clutch-db-list-objects ((_conn t) _category)
  "Default: return nil when CATEGORY is unsupported."
  nil)

(cl-defgeneric clutch-db-table-objects (conn table category)
  "Return object entry plists for CATEGORY that belong to TABLE on CONN.
CATEGORY is indexes or triggers.  A backend that can ask for one table's
objects implements this; the default returns nil rather than list the
whole category, which is the object warmup's job.")

(cl-defmethod clutch-db-table-objects ((_conn t) _table _category)
  "Default: return nil for TABLE's CATEGORY, as CONN has no such lookup."
  nil)

(cl-defgeneric clutch-db-list-objects-async (conn category callback &optional errback)
  "Fetch object entry plists for CATEGORY on CONN asynchronously.
CALLBACK receives the entry plist list on success.  ERRBACK receives an error
message string on failure.  Return non-nil when an async fetch was started.")

(cl-defmethod clutch-db-list-objects-async ((_conn t) _category _callback &optional _errback)
  "Default: asynchronous object loading is unsupported."
  nil)

(cl-defgeneric clutch-db-object-details (conn entry)
  "Return detail data for object ENTRY on CONN.
ENTRY is the full entry plist so the backend can use :identity or
other backend-specific keys as needed.")

(cl-defmethod clutch-db-object-details ((_conn t) _entry)
  "Default: return nil when no detail loader is available."
  nil)

(cl-defgeneric clutch-db-object-entry-metadata (conn entry)
  "Return object ENTRY augmented with display metadata for CONN.
Backends may add cheap, caller-facing metadata used by object pickers.")

(cl-defmethod clutch-db-object-entry-metadata ((_conn t) entry)
  "Default: return ENTRY unchanged."
  entry)

(cl-defgeneric clutch-db-object-definition (conn entry)
  "Return definition or source text for object ENTRY on CONN.")

(cl-defmethod clutch-db-object-definition ((_conn t) _entry)
  "Default: return nil when object definition is unavailable."
  nil)

(cl-defgeneric clutch-db-object-browse-query (conn entry)
  "Return query-console text to browse object ENTRY on CONN.
Return nil to browse it with SQL, as `SELECT * FROM' its name; a backend
that does not run SQL defines a method.")

(cl-defmethod clutch-db-object-browse-query ((_conn t) _entry)
  "Default: object browsing is built by the Clutch UI."
  nil)

(cl-defgeneric clutch-db-collection-profile (conn collection)
  "Return schema/profile metadata text for COLLECTION on CONN.")

(cl-defmethod clutch-db-collection-profile ((_conn t) _collection)
  "Default: return nil when collection profile metadata is unavailable."
  nil)

(cl-defgeneric clutch-db-object-action-supported-p (conn entry action-id)
  "Return non-nil when ACTION-ID is supported for object ENTRY on CONN.")

(cl-defmethod clutch-db-object-action-supported-p ((_conn t) _entry _action-id)
  "Default: backend-specific object actions are unsupported."
  nil)

(cl-defgeneric clutch-db-object-action-metadata (conn entry action-id)
  "Return metadata text for backend ACTION-ID on object ENTRY using CONN.")

(cl-defmethod clutch-db-object-action-metadata ((_conn t) _entry _action-id)
  "Default: return nil when backend-specific action metadata is unavailable."
  nil)

(cl-defgeneric clutch-db-document-mutation-supported-p (conn action)
  "Return non-nil when CONN can build document mutation ACTION snippets.")

(cl-defmethod clutch-db-document-mutation-supported-p ((_conn t) _action)
  "Default: document mutation snippets are unsupported."
  nil)

(cl-defgeneric clutch-db-document-mutation-snippets
    (conn action collection documents &optional fields)
  "Return document mutation snippets for ACTION on COLLECTION using CONN.
DOCUMENTS is a list of backend-native documents.  FIELDS is an optional list of
field names for field-scoped actions.")

(cl-defmethod clutch-db-document-mutation-snippets
  ((_conn t) action _collection _documents &optional _fields)
  "Default: signal that ACTION is unsupported for document mutation snippets."
  (user-error "Document mutation %s is not available for this backend" action))

(cl-defgeneric clutch-db-explain-query (conn query)
  "Return explain metadata text for QUERY on CONN.")

(cl-defmethod clutch-db-explain-query ((_conn t) _query)
  "Default: return nil when query explain is unavailable."
  nil)

(cl-defgeneric clutch-db-plan-sql (conn sql analyze)
  "Return SQL that asks CONN for the plan of SQL, or nil when it has none.
ANALYZE non-nil asks for a plan measured by running SQL; return nil when
CONN cannot measure one.  `clutch-db-plan' reads the result.")

(cl-defmethod clutch-db-plan-sql ((_conn t) _sql _analyze)
  "Default: CONN has no plans."
  nil)

(cl-defgeneric clutch-db-plan (conn result)
  "Return the plan in RESULT of the SQL `clutch-db-plan-sql' made for CONN.
The plan is a plist.  :unit is `ms' for times measured by running the
statement, `cost' for the planner's estimate, or nil when nodes carry
neither.  :roots lists nodes, each a plist with :label, one line naming
the step, :total, its time or cost including its children's, or nil,
:rows, the rows it produced or is expected to, or nil, and :children.")

;;;; Plan formats shared by adapters

(defun clutch-db-postgres-plan-sql (sql analyze)
  "Return SQL asking PostgreSQL for the plan of SQL as JSON.
ANALYZE non-nil runs SQL to measure the plan."
  (format "EXPLAIN (FORMAT JSON%s) %s" (if analyze ", ANALYZE" "") sql))

(defun clutch-db--postgres-plan-node (plan)
  "Return the plan node of PostgreSQL JSON PLAN, with its children.
A plan measured with ANALYZE reports its time per loop, so the node's
total is that time times its loops."
  (let* ((type (gethash "Node Type" plan))
         (join (gethash "Join Type" plan))
         (relation (gethash "Relation Name" plan))
         (alias (gethash "Alias" plan))
         (index (gethash "Index Name" plan))
         (time (gethash "Actual Total Time" plan))
         (loops (gethash "Actual Loops" plan)))
    (list :label (concat (if (and join (not (equal join "Inner")))
                             (replace-regexp-in-string
                              "Join\\'" (concat join " Join") type t t)
                           type)
                         (and index (format " using %s" index))
                         (and relation (format " on %s" relation))
                         (and alias (not (equal alias relation))
                              (format " %s" alias)))
          :total (if time (* time loops) (gethash "Total Cost" plan))
          :rows (or (gethash "Actual Rows" plan) (gethash "Plan Rows" plan))
          :children (mapcar #'clutch-db--postgres-plan-node
                            (gethash "Plans" plan)))))

(defun clutch-db-postgres-plan (value)
  "Return the plan in VALUE, PostgreSQL's JSON plan as text or decoded.
See `clutch-db-plan' for the plan's shape."
  (let* ((plans (if (stringp value)
                    (json-parse-string value :object-type 'hash-table)
                  value))
         (plan (gethash "Plan" (aref plans 0))))
    (list :unit (if (gethash "Actual Total Time" plan) 'ms 'cost)
          :roots (list (clutch-db--postgres-plan-node plan)))))

(defun clutch-db-mysql-plan-sql (sql analyze)
  "Return SQL asking MySQL for the plan of SQL in its tree format.
ANALYZE non-nil runs SQL to measure the plan."
  (concat (if analyze "EXPLAIN ANALYZE " "EXPLAIN FORMAT=TREE ") sql))

(defun clutch-db--mysql-plan-node (text measured)
  "Return the plan node of one MySQL tree plan line TEXT, without children.
TEXT follows the arrow, as \"Table scan on t  (cost=1.2 rows=10) (actual
time=0.04..0.06 rows=10 loops=1)\".  When MEASURED, the node's total is
its last row's time per loop times its loops, and zero for a step that
never ran, whose rows are unknown; otherwise it is the planner's cost."
  (let* ((number "\\([0-9]+\\(?:\\.[0-9]+\\)?\\(?:e[+-]?[0-9]+\\)?\\)")
         (cut (string-match "  (\\(?:cost\\|actual\\|never\\)" text))
         (label (substring text 0 cut))
         ;; Newer servers write the cost as a range, STARTUP..TOTAL.
         (cost (and (string-match (concat "(cost=\\(?:[^ ]*?\\.\\.\\)?"
                                          number " rows=" number)
                                  text)
                    (list (string-to-number (match-string 1 text))
                          (string-to-number (match-string 2 text)))))
         (actual (and (string-match
                       (concat "(actual time=[^ ]+\\.\\." number
                               " rows=" number " loops=" number ")")
                       text)
                      (list (string-to-number (match-string 1 text))
                            (string-to-number (match-string 2 text))
                            (string-to-number (match-string 3 text))))))
    (list :label label
          :total (cond (actual (* (nth 0 actual) (nth 2 actual)))
                       (measured 0)
                       (t (car cost)))
          :rows (cond (actual (nth 1 actual))
                      ((not measured) (cadr cost)))
          :children nil)))

(defun clutch-db-mysql-plan (text)
  "Return the plan of MySQL's tree format TEXT.
Each step is a line \"-> STEP\", indented four spaces deeper than its
parent."
  (let ((measured (string-match-p "(actual time=" text))
        roots stack)
    (dolist (line (split-string text "\n" t))
      (when (string-match "\\`\\( *\\)-> \\(.*\\)" line)
        (let ((depth (/ (length (match-string 1 line)) 4))
              (node (clutch-db--mysql-plan-node (match-string 2 line)
                                                measured)))
          (setq stack (last stack depth))
          (if-let* ((up (car stack)))
              (plist-put up :children (nconc (plist-get up :children)
                                             (list node)))
            (push node roots))
          (push node stack))))
    (list :unit (if measured 'ms 'cost)
          :roots (nreverse roots))))

(cl-defgeneric clutch-db-table-comment (conn table &optional schema)
  "Return TABLE's comment on CONN, or nil if none.
SCHEMA, when non-nil, identifies TABLE's namespace.")

(cl-defgeneric clutch-db-symbol-help (conn symbol)
  "Return backend-specific help for SYMBOL on CONN.
The return value is a plist with :sig and :desc, or nil when unsupported or
unknown.")

(cl-defmethod clutch-db-symbol-help ((_conn t) _symbol)
  "Fallback implementation for backends without live symbol help."
  nil)

(cl-defgeneric clutch-db-symbol-help-async (conn symbol callback)
  "Start looking up SYMBOL on CONN without blocking.
Call CALLBACK with the help plist and an error condition, either of which
may be nil.  Return non-nil when dispatched.")

(cl-defmethod clutch-db-symbol-help-async ((_conn t) _symbol _callback)
  "Decline background help on backends without a server help facility."
  nil)

(cl-defgeneric clutch-db-table-comment-async (conn table callback &optional errback)
  "Start an asynchronous table-comment fetch for TABLE on CONN.
CALLBACK receives the comment string or nil on success.  ERRBACK receives an
error message string on failure.  Return non-nil when async fetch was started,
nil when unsupported.")

(cl-defmethod clutch-db-table-comment-async ((_conn t) _table _callback
                                             &optional _errback)
  "Backends without asynchronous table-comment support return nil."
  nil)

(defmacro clutch-db--define-idle-metadata-methods (type backend-name)
  "Define idle metadata async methods for connection TYPE.
BACKEND-NAME is used only in generated docstrings."
  `(progn
     (cl-defmethod clutch-db-refresh-schema-async ((conn ,type) callback
                                                   &optional errback
                                                   idle-delay)
       ,(format "Refresh %s schema names on the main thread when idle."
                backend-name)
       (clutch-db--schedule-idle-metadata-call
        conn callback errback #'clutch-db-list-tables idle-delay))

     (cl-defmethod clutch-db-column-details-async ((conn ,type) table callback
                                                   &optional errback
                                                   schema catalog)
       ,(format "Fetch %s column details on the main thread when idle."
                backend-name)
       (apply #'clutch-db--schedule-idle-metadata-call
              conn callback errback #'clutch-db-column-details nil table
              (clutch-db--namespace-arguments schema catalog)))

     (cl-defmethod clutch-db-table-comment-async ((conn ,type) table callback
                                                  &optional errback)
       ,(format "Fetch %s table comments on the main thread when idle."
                backend-name)
       (clutch-db--schedule-idle-metadata-call
        conn callback errback #'clutch-db-table-comment nil table))

     (cl-defmethod clutch-db-foreign-keys-async ((conn ,type) table callback
                                                 &optional errback
                                                 schema catalog)
       ,(format "Fetch %s foreign keys on the main thread when idle."
                backend-name)
       (apply #'clutch-db--schedule-idle-metadata-call
              conn callback errback #'clutch-db-foreign-keys nil table
              (clutch-db--namespace-arguments schema catalog)))

     (cl-defmethod clutch-db-list-objects-async ((conn ,type) category callback
                                                 &optional errback)
       ,(format "Fetch %s object entries on the main thread when idle."
                backend-name)
       (clutch-db--schedule-idle-metadata-call
        conn callback errback #'clutch-db-list-objects nil category))))

(defun clutch-db--namespace-arguments (schema catalog)
  "Return the optional arguments that qualify a table by SCHEMA and CATALOG.
A table qualified by neither passes none, so it reaches every metadata
method as before."
  (and (or schema catalog) (list schema catalog)))

(cl-defgeneric clutch-db-primary-key-columns (conn table &optional schema catalog)
  "Return a list of primary key column name strings for TABLE on CONN.
SCHEMA and CATALOG qualify TABLE as in `clutch-db-column-details'.")

(cl-defmethod clutch-db-primary-key-columns ((_conn t) _table
                                             &optional _schema _catalog)
  "Return nil because CONN has no default primary-key metadata support."
  nil)

(cl-defgeneric clutch-db-row-identity-candidates (conn table &optional schema catalog)
  "Return row identity candidate plists for TABLE on CONN.
SCHEMA identifies TABLE's namespace when the SQL source was qualified.
CATALOG identifies the enclosing JDBC catalog when present.
Candidates are ordered from most stable to least stable.  A candidate with
:kind `primary-key' or `unique-key' has :columns as source column names.  A
candidate with :kind `row-locator' has :select-expressions as SQL expressions
that can be hidden in SELECT results and :where-sql as the predicate used by
UPDATE and DELETE.")

(cl-defmethod clutch-db-row-identity-candidates ((conn t) table
                                                 &optional schema catalog)
  "Return the primary-key row identity candidate for CONN and TABLE.
SCHEMA and CATALOG qualify TABLE."
  (when-let* ((pk-cols (apply #'clutch-db-primary-key-columns conn table
                              (clutch-db--namespace-arguments schema catalog))))
    (list (list :kind 'primary-key
                :name "PRIMARY"
                :columns pk-cols))))

(cl-defgeneric clutch-db-foreign-keys (conn table &optional schema catalog)
  "Return foreign key info for TABLE on CONN.
SCHEMA and CATALOG qualify TABLE as in `clutch-db-column-details'.
Returns an alist of (COLUMN-NAME . (:ref-table T :ref-column C)), with
:ref-schema S when the referenced table is known to be in schema S.
A backend that tells keys apart adds :constraint K, a value the columns
of one key share, and lists those columns together in the key's order;
a column in two keys then has two entries.")

(cl-defgeneric clutch-db-referencing-keys (conn table &optional schema catalog)
  "Return the foreign keys of other tables that reference TABLE on CONN.
SCHEMA and CATALOG qualify TABLE as in `clutch-db-column-details'.
Returns a list of plists (:table T :schema S :column C :ref-column R
:constraint K), one per column of a referencing key: column C of table T
in schema S references column R of TABLE.  The columns of one key share
K and come together in the key's order.")

(cl-defmethod clutch-db-referencing-keys ((_conn t) _table &optional _schema _catalog)
  "Refuse, as this connection cannot list the keys that reference a table."
  (user-error "This connection does not report which tables reference a table"))

(cl-defgeneric clutch-db-column-details (conn table &optional schema catalog)
  "Return detailed column info for TABLE on CONN.
SCHEMA and CATALOG name the namespace of a table that the SQL qualified;
without them TABLE is the one CONN's current namespace resolves.
Returns a list of plists with keys:
  :name STR  :type STR  :nullable BOOL
  :primary-key BOOL  :foreign-key PLIST-OR-NIL  :comment STR-OR-NIL
Optional keys:
  :default STR-OR-NIL  :backend-type ANY
  :generated BOOL  the database fills the column on INSERT
  :read-only BOOL  the database computes the column and refuses UPDATE")

(defun clutch-db-source-column-detail (name details &optional op)
  "Find NAME in DETAILS, allowing a unique match in another case.
Signal ambiguity for a write operation OP."
  (let ((key (lambda (detail) (plist-get detail :name))))
    (or (cl-find name details :key key :test #'string=)
        (pcase (cl-remove-if-not (lambda (detail)
                                   (string-equal-ignore-case name (funcall key detail)))
                                 details)
          (`(,match) match)
          ((and (pred consp) (guard op))
           (user-error "Cannot %s: source column %s is ambiguous in table metadata"
                       op name))))))

(defun clutch-db--column-binding-select (conn names source-token)
  "Select identifiers NAMES directly from SQL SOURCE-TOKEN on CONN."
  (format "SELECT %s FROM %s"
          (mapconcat (lambda (name) (if (eq name 'star) "*" (clutch-db-escape-identifier conn name)))
                     names ", ")
          source-token))

(defun clutch-db--column-bindings (names columns)
  "Pair requested NAMES with COLUMNS in result order.
A trailing `star' represents all remaining columns in the projection."
  (cl-loop for name in names while columns
           collect (cons name (if (eq name 'star) columns (pop columns)))))

(cl-defgeneric clutch-db-resolve-column-names (conn names source-token)
  "Resolve competing spellings in NAMES on CONN against SQL SOURCE-TOKEN.
Return an alist mapping each resolved spelling to its physical column name.
A trailing `star' asks for the ordered column names SELECT * actually returns.")

(cl-defgeneric clutch-db-resolve-column-names-async (conn names source-token callback)
  "Resolve NAMES on SOURCE-TOKEN for display using CONN's metadata session.
Call CALLBACK with the bindings, or nil and an error message on failure.
Return nil if unsupported."
  (:method ((_conn t) _names _source-token _callback) nil))

(cl-defmethod clutch-db-resolve-column-names ((conn t) names source-token)
  "Match NAMES to the columns of SOURCE-TOKEN visible in CONN's session."
  (let ((columns (clutch-db-result-columns
                  (clutch-db-query conn (format "SELECT * FROM %s WHERE 1=0" source-token)))))
    (cl-loop for name in names
             if (eq name 'star) collect (cons name (clutch-db-result-column-names columns))
             else append (when-let* ((detail (clutch-db-source-column-detail name columns)))
                           (list (cons name (plist-get detail :name)))))))

;; Re-entrancy guard

(cl-defgeneric clutch-db-busy-p (conn)
  "Return non-nil when CONN must defer automatic metadata queries.
A running query is busy; a backend may also protect an open transaction
that cannot accept metadata queries.  Foreground SQL can still run in
such a transaction once its preceding statement has finished.")

(cl-defgeneric clutch-db-request-in-flight-p (conn)
  "Return non-nil while a request to CONN's server has not finished.
Unlike `clutch-db-busy-p', an open transaction does not count.  A request
still in flight makes the driver refuse another command on CONN.  Backends
that run requests in the background provide a method.")

(cl-defmethod clutch-db-request-in-flight-p ((_conn t))
  "Return nil; backends without background requests never have one in flight."
  nil)

;; Metadata

(cl-defgeneric clutch-db-user (conn)
  "Return the username string for CONN.")

(cl-defgeneric clutch-db-host (conn)
  "Return the host string for CONN.")

(cl-defgeneric clutch-db-port (conn)
  "Return the port number for CONN.")

(cl-defgeneric clutch-db-database (conn)
  "Return the current database name string for CONN.")

(cl-defgeneric clutch-db-display-name (conn)
  "Return a display name string for CONN's backend type.
E.g., \"MySQL\" or \"PostgreSQL\".")

(cl-defmethod clutch-db-display-name ((conn t))
  "Default: return CONN's registered backend display name."
  (clutch-backend-display-name (clutch-db-backend-key conn)))

;;;; Connect dispatcher

(defvar clutch-backend--registry
  '((mysql  . (:require clutch-db-mysql
               :aliases (mariadb)
               :connect-fn clutch-db-mysql-connect
               :display-name "MySQL"
               :default-port 3306
               :support-level core
               :data-model relational
               :update-default t
               :sql-product mysql))
    (pg     . (:require clutch-db-pg
               :aliases (postgres postgresql)
               :connect-fn clutch-db-pg-connect
               :display-name "PostgreSQL"
               :default-port 5432
               :support-level core
               :data-model relational
               :update-default t
               :sql-product postgres))
    (xtdb   . (:require clutch-db-pg
               :connect-fn clutch-db-pg-xtdb-connect
               :display-name "XTDB"
               :default-port 5432
               :support-level basic
               :data-model relational
               :update-default t
               :sql-product postgres))
    (sqlite . (:require clutch-db-sqlite
               :connect-fn clutch-db-sqlite-connect
               :display-name "SQLite"
               :support-level core
               :data-model relational
               :sql-product sqlite))
    (mongodb . (:require clutch-mongodb
                :aliases (mongo)
                :connect-fn clutch-mongodb-connect
                :display-name "MongoDB"
                :default-port 27017
                :support-level basic
                :data-model document
                :query-mode clutch-mongodb-mode
                :query-mode-require clutch-document
                :surfaces ((sql-interface . (:query-mode clutch-mode
                                              :execution-model sql
                                              :transport jdbc)))))
    (redis . (:require clutch-redis
              :connect-fn clutch-redis-connect
              :display-name "Redis"
              :default-port 6379
              :support-level basic
              :data-model key-value
              :query-mode clutch-redis-mode)))
  "Alist mapping backend symbols to their feature plists.
Each plist has :require (the feature to load), :connect-fn (a function taking
a plist of connection params and returning a conn), and optional :aliases
plus UI metadata such as :display-name, :default-port, :support-level,
:data-model, :query-mode, :surfaces, and :manual-choice, plus capability
metadata such as :update-default.
Surface entries may set :execution-model and :transport for non-default
execution paths.")

(defun clutch-backend-feature (backend)
  "Return the registered feature plist for BACKEND.
Load optional registries if needed."
  (or (alist-get backend clutch-backend--registry)
      (progn
        (require 'clutch-db-jdbc nil t)
        (alist-get backend clutch-backend--registry))))

(defun clutch-backends ()
  "Return registered backend symbols in user-facing order.
Load optional backend registries such as JDBC before returning the list."
  (require 'clutch-db-jdbc nil t)
  (mapcar #'car clutch-backend--registry))

(defun clutch-backend-display-name (backend)
  "Return registered display name for BACKEND, or nil."
  (and backend
       (plist-get (clutch-backend-feature backend) :display-name)))

(defun clutch-backend-default-port (backend)
  "Return registered default TCP port for BACKEND, or nil."
  (and backend
       (plist-get (clutch-backend-feature backend) :default-port)))

(defun clutch-backend-support-level (backend)
  "Return registered support level for BACKEND, or nil."
  (and backend
       (plist-get (clutch-backend-feature backend) :support-level)))

(defun clutch-backend-data-model (backend)
  "Return registered data model for BACKEND, or nil."
  (and backend
       (plist-get (clutch-backend-feature
                   (clutch-backend-normalize backend))
                  :data-model)))

(defun clutch-backend-update-default-p (backend)
  "Return non-nil when BACKEND supports DEFAULT in UPDATE assignments."
  (plist-get (clutch-backend-feature backend) :update-default))

(defun clutch-backend-surface-feature (backend surface)
  "Return registered feature plist for BACKEND SURFACE, or nil."
  (let* ((backend (clutch-backend-normalize backend))
         (surface (clutch-db--normalize-symbol-option surface))
         (features (and backend (clutch-backend-feature backend))))
    (and surface
         (alist-get surface (plist-get features :surfaces)))))

(defun clutch-backend-sql-execution-p (backend params)
  "Return non-nil if BACKEND with PARAMS is configured for SQL execution."
  (let* ((backend (clutch-backend-normalize backend))
         (surface-features
          (clutch-backend-surface-feature backend (plist-get params :surface))))
    (or (eq (clutch-backend-data-model backend) 'relational)
        (eq (plist-get surface-features :execution-model) 'sql))))

(defun clutch-backend-jdbc-transport-p (backend params)
  "Return non-nil when BACKEND with PARAMS connects through JDBC."
  (let* ((backend (clutch-backend-normalize backend))
         (features (and backend (clutch-backend-feature backend)))
         (surface-features
          (clutch-backend-surface-feature backend (plist-get params :surface))))
    (or (eq (plist-get features :require) 'clutch-db-jdbc)
        (eq (plist-get surface-features :transport) 'jdbc))))

(defun clutch-db-native-document-surface-p (conn params)
  "Return non-nil when CONN and PARAMS describe a native document surface."
  (let ((backend (and conn (clutch-db-backend-key conn))))
    (and (eq (clutch-backend-data-model backend) 'document)
         (not (clutch-backend-sql-execution-p backend params)))))

(defun clutch-db-sql-surface-p (conn params)
  "Return non-nil when CONN and PARAMS describe a SQL execution surface."
  (let ((backend (or (and conn (clutch-db-backend-key conn))
                     (clutch-db--normalize-symbol-option
                      (or (plist-get params :backend)
                          (plist-get params :driver))))))
    (clutch-backend-sql-execution-p backend params)))

(defun clutch-backend-manual-choice-p (backend)
  "Return non-nil if manual connection UI should include BACKEND."
  (when-let* ((features (clutch-backend-feature backend)))
    (if (plist-member features :manual-choice)
        (plist-get features :manual-choice)
      t)))

(defun clutch-backend-sql-product (backend)
  "Return registered `sql-product' symbol for BACKEND, or nil."
  (and backend
       (plist-get (clutch-backend-feature backend) :sql-product)))

(defun clutch-backend-query-mode (backend &optional params)
  "Return query-console major mode for BACKEND and PARAMS, or nil.
Backends may register a default :query-mode and optional surface-specific
entries in :surfaces.  Each surface entry is an alist element whose car is a
surface symbol and whose cdr may contain :query-mode and
:query-mode-require."
  (when-let* ((features (and backend (clutch-backend-feature backend))))
    (let* ((surface (clutch-db--normalize-symbol-option
                     (plist-get params :surface)))
           (surface-features
            (and surface (alist-get surface (plist-get features :surfaces))))
           (require-feature
            (if surface-features
                (plist-get surface-features :query-mode-require)
              (plist-get features :query-mode-require)))
           (query-mode
            (or (plist-get surface-features :query-mode)
                (plist-get features :query-mode))))
      (when require-feature
        (require require-feature))
      query-mode)))

(defun clutch-db-connect (backend params)
  "Connect to a database using BACKEND with PARAMS.
BACKEND is a symbol (e.g., \\='mysql, \\='pg).
PARAMS is a plist of connection parameters (:host, :port, :user,
:password, :database, etc.).
Returns a backend-specific connection object."
  (if-let* ((feature-plist
             (clutch-backend-feature backend))
            (connect-fn
             (progn
               (require (plist-get feature-plist :require))
               (plist-get feature-plist :connect-fn))))
      (condition-case err
          ;; Initialization runs statements, so it can fail or be quit after
          ;; the backend already holds a socket.  Close that connection rather
          ;; than losing the only reference to it.
          (let (conn established)
            (unwind-protect
                (progn
                  (setq conn (funcall connect-fn params))
                  (clutch-db-init-connection conn)
                  (setq established t)
                  conn)
              (when (and conn (not established))
                (ignore-errors (clutch-db-disconnect conn)))))
        (clutch-db-error
         (signal (car err) (cdr err)))
        (error
         (signal 'clutch-db-error
                 (list (format "Connection failed (%s): %s"
                               backend (error-message-string err))))))
    (user-error "Unknown backend: %s" backend)))

;;;; Temporal value formatting

(defun clutch-db-format-temporal (val)
  "Format temporal plist VAL as a string, or nil if VAL is not temporal.
Handles datetime (with :year and :hours), date (with :year only), and
time (with :hours only) plists returned by the protocol layers."
  (when (listp val)
    (let ((year (plist-get val :year))
          (month (plist-get val :month))
          (day (plist-get val :day))
          (hours (plist-get val :hours))
          (minutes (plist-get val :minutes))
          (seconds (plist-get val :seconds))
          (negative (plist-get val :negative)))
      (when hours
        (setq seconds (if (= seconds (truncate seconds))
                          (format "%02d" seconds)
                        (string-trim-right (format "%09.6f" seconds) "0+"))))
      (cond
       ((and year hours)
        (format "%04d-%02d-%02d %02d:%02d:%s"
                year month day hours minutes seconds))
       (year
        (format "%04d-%02d-%02d" year month day))
       (hours
        (format "%s%02d:%02d:%s"
                (if negative "-" "")
                hours minutes seconds))))))

(provide 'clutch-backend)
;;; clutch-backend.el ends here
