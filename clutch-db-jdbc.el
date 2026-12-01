;;; clutch-db-jdbc.el --- JDBC backend over the Java sidecar -*- lexical-binding: t; -*-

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

;; JDBC backend for the clutch generic database interface.
;; Delegates to clutch-jdbc-agent (a JVM sidecar process) via a
;; single-line JSON protocol on stdin/stdout.
;;
;; Usage:
;;   (require 'clutch-db-jdbc)
;;   (clutch-connect '(:driver oracle :host db.corp.com :port 1521
;;                     :database ORCL :user scott :pass-entry my-entry))
;;
;; The agent jar is downloaded on first use.  JDBC drivers must be placed
;; manually in `clutch-jdbc-drivers-dir' (Oracle, DB2) or installed via
;; `clutch-jdbc-install-driver' (drivers available on Maven Central).

;;; Code:

(require 'cl-lib)
(require 'clutch-backend)
(require 'json)
(require 'seq)
(require 'sql)
(require 'url-util)

;;;; Configuration

(defgroup clutch-jdbc nil
  "JDBC backend for clutch."
  :group 'clutch)

(defcustom clutch-jdbc-agent-dir
  (expand-file-name "clutch-jdbc" user-emacs-directory)
  "Directory containing clutch-jdbc-agent.jar and drivers/ subdirectory."
  :type 'directory
  :group 'clutch-jdbc)

(defcustom clutch-jdbc-agent-version "0.2.36"
  "Version of clutch-jdbc-agent to use."
  :type 'string
  :group 'clutch-jdbc)

(defcustom clutch-jdbc-agent-sha256
  "ca23e30148f991497f21ca2a7bf2001c1b359a8f08fce76440dffaeb63f77257"
  "Expected SHA-256 for the configured clutch-jdbc-agent jar.
Set this to nil to disable checksum verification for a locally built jar."
  :type '(choice (const :tag "Disable verification" nil) string)
  :group 'clutch-jdbc)

(defcustom clutch-jdbc-agent-java-executable "java"
  "Java executable used to launch clutch-jdbc-agent."
  :type 'string
  :group 'clutch-jdbc)

(defcustom clutch-jdbc-agent-jvm-args '("-Xss512k"
                                        "-Dpolyglot.engine.WarnInterpreterOnly=false")
  "Extra JVM arguments passed when starting clutch-jdbc-agent.
Examples:
  (\"-Xss512k\")          — use a smaller thread stack
  (\"-Xss512k\" \"-Xmx256m\") — also cap heap at 256 MB"
  :type '(repeat string)
  :group 'clutch-jdbc)

(defcustom clutch-jdbc-fetch-size 500
  "Number of rows fetched per batch from the agent, from 1 through 10000."
  :type 'integer
  :group 'clutch-jdbc)

(defcustom clutch-jdbc-validate-after-idle-seconds 300
  "Validate a JDBC primary session before executing after this idle period.
The agent validates immediately before statement creation.  When that check
proves the session dead, Clutch may reconnect and execute once on a clean
transaction.  The agent checks an idle metadata or bulk session the same way
before a metadata request and replaces it when the check fails.  Set this to
nil or 0 to disable idle validation."
  :type '(choice (const :tag "Disable" nil) natnum)
  :group 'clutch-jdbc)

(defconst clutch-jdbc--max-fetch-size 10000
  "Maximum batch size accepted by the JDBC agent protocol.")

(defcustom clutch-jdbc-oracle-manual-commit t
  "When non-nil, Oracle JDBC connections default to manual-commit mode.
Set this to nil to keep Oracle in auto-commit by default.  Per-connection
`:manual-commit' still overrides this default when explicitly present."
  :type 'boolean
  :group 'clutch-jdbc)

(defvar clutch-jdbc-cancel-timeout-seconds 5
  "Seconds to wait for a cancel acknowledgement from the JDBC agent.
Shorter than `clutch-jdbc-rpc-timeout-seconds' because a slow cancel
should degrade to disconnect, not block the user.")

(defvar clutch-jdbc-disconnect-timeout-seconds 5
  "Seconds to wait for a disconnect acknowledgement from the JDBC agent.
A stuck disconnect should not block the user or kill the agent.")

(defvar clutch-debug-mode nil
  "Forward declaration; defined as a global minor mode in clutch-diagnostics.el.")

(defvar clutch-debug-buffer-name "*clutch-debug*"
  "Forward declaration; defined in clutch-diagnostics.el.")

;;;; Driver sources (for automatic installation from Maven Central)

(defconst clutch-jdbc--driver-sources
  '((sqlserver . (:maven "com.microsoft.sqlserver:mssql-jdbc:13.4.0.jre11"
                  :filename "mssql-jdbc.jar"
                  :class "com.microsoft.sqlserver.jdbc.SQLServerDriver"))
    (snowflake . (:maven "net.snowflake:snowflake-jdbc:3.14.4"
                  :filename "snowflake-jdbc.jar"
                  :class "net.snowflake.client.jdbc.SnowflakeDriver"))
    ;; ojdbc8 (19c driver) is the safest default across Oracle 11g/12c/19c.
    (oracle    . (:maven "com.oracle.database.jdbc:ojdbc8:19.21.0.0"
                  :filename "ojdbc8.jar"
                  :class "oracle.jdbc.OracleDriver"
                  :companions (oracle-i18n)))
    (oracle-8  . (:maven "com.oracle.database.jdbc:ojdbc8:19.21.0.0"
                  :filename "ojdbc8.jar"
                  :class "oracle.jdbc.OracleDriver"
                  :companions (oracle-i18n)))
    ;; ojdbc11 remains available for users who explicitly want the newer line.
    (oracle-11 . (:maven "com.oracle.database.jdbc:ojdbc11:21.13.0.0"
                  :filename "ojdbc11.jar"
                  :class "oracle.jdbc.OracleDriver"
                  :companions (oracle-i18n)))
    (oracle-i18n . (:maven "com.oracle.database.nls:orai18n:21.13.0.0"
                    :filename "orai18n.jar"))
    (db2       . (:manual "https://www.ibm.com/support/pages/db2-jdbc-driver-versions-and-downloads"
                  :filename "db2jcc4.jar"
                  :class "com.ibm.db2.jcc.DB2Driver"))
    (redshift  . (:maven "com.amazon.redshift:redshift-jdbc42:2.1.0.30"
                  :filename "redshift-jdbc42.jar"
                  :class "com.amazon.redshift.jdbc.Driver"))
    (clickhouse . (:maven "com.clickhouse:clickhouse-jdbc:0.9.8:all"
                   :filename "clickhouse-jdbc.jar"
                   :class "com.clickhouse.jdbc.ClickHouseDriver"
                   :companions (slf4j-api slf4j-nop)))
    (cassandra . (:manual "https://github.com/ing-bank/cassandra-jdbc-wrapper/releases/tag/v5.0.5"
                  :filename "cassandra-jdbc-wrapper-5.0.5-bundle.jar"
                  :class "com.ing.data.cassandra.jdbc.CassandraDriver"))
    (duckdb     . (:maven "org.duckdb:duckdb_jdbc:1.5.3.0"
                  :filename "duckdb_jdbc.jar"
                  :class "org.duckdb.DuckDBDriver"))
    (mongodb    . (:maven "org.mongodb:mongodb-jdbc:3.0.6:all"
                  :filename "mongodb-jdbc.jar"
                  :class "com.mongodb.jdbc.MongoDriver"))
    (slf4j-api  . (:maven "org.slf4j:slf4j-api:2.0.16"
                   :filename "slf4j-api.jar"
                   :internal t))
    (slf4j-nop  . (:maven "org.slf4j:slf4j-nop:2.0.16"
                   :filename "slf4j-nop.jar"
                   :internal t)))
  "Known JDBC driver sources.
Entries without Maven coordinates require manual installation.")

(defconst clutch-jdbc--driver-metadata
  '((jdbc       . (:display-name "JDBC"
                  :support-level basic
                  :data-model relational
                  :manual-choice nil))
    (oracle     . (:display-name "Oracle"
                  :default-port 1521
                  :support-level core
                  :data-model relational
                  :update-default t
                  :sql-product oracle))
    (sqlserver  . (:display-name "SQL Server"
                  :default-port 1433
                  :support-level core
                  :data-model relational
                  :update-default t
                  :sql-product ms))
    (db2        . (:display-name "DB2"
                  :default-port 50000
                  :support-level basic
                  :data-model relational
                  :update-default t
                  :sql-product db2))
    ;; Snowflake and ClickHouse have no `sql-mode' product, and Redshift's
    ;; PostgreSQL 8.0 lineage predates standard_conforming_strings, so all
    ;; three read a backslash as an escape and support dollar-quoted bodies.
    ;; Their `:sql-dialect' entries state that directly.
    (snowflake  . (:display-name "Snowflake"
                  :default-port 443
                  :support-level basic
                  :data-model relational
                  :update-default t
                  :sql-dialect (:backslash-escapes t :dollar-quotes t)))
    (redshift   . (:display-name "Redshift"
                  :default-port 5439
                  :support-level basic
                  :data-model relational
                  :update-default t
                  :sql-product postgres
                  :sql-dialect (:backslash-escapes t :dollar-quotes t)))
    (cassandra . (:display-name "Cassandra"
                  :default-port 9042
                  :support-level basic
                  :data-model wide-column
                  :sql-dialect (:cql t)
                  :manual-choice nil))
    (clickhouse . (:display-name "ClickHouse"
                  :default-port 8123
                  :support-level basic
                  :data-model relational
                  :sql-dialect (:backslash-escapes t :dollar-quotes t))))
  "Metadata for JDBC-backed concrete drivers.")

(defconst clutch-jdbc--oracle-driver-filenames
  '("ojdbc8.jar" "ojdbc11.jar")
  "Oracle JDBC driver jar filenames that conflict with each other.")

;;;; Connection struct

(cl-defstruct clutch-jdbc-conn
  "A JDBC connection managed by clutch-jdbc-agent."
  process   ; the shared agent process
  conn-id   ; integer handle in the agent's ConnectionManager
  driver    ; internal JDBC driver implementation symbol
  reports-catalog ; the agent reports the primary database with foreground replies
  describe-source-columns ; the agent can bind a SQL Server metadata projection
  params    ; original connection plist (for metadata)
  busy)     ; t during execution, or the state of an active foreground fetch

(defun clutch-jdbc--conn-driver (conn)
  "Return the internal JDBC driver implementation for CONN."
  (or (clutch-jdbc-conn-driver conn)
      (plist-get (clutch-jdbc-conn-params conn) :driver)
      'jdbc))

;;;; Agent process (one shared process for all JDBC connections)

(defvar clutch-jdbc--agent-process nil
  "The running clutch-jdbc-agent process, or nil if not started.")

(defvar clutch-jdbc--protocol-error nil
  "Why the agent's output could not be read, or nil.
Unreadable output stops the agent, and the requests that were waiting
report this message.")

(defvar-local clutch-jdbc--agent-scan-position nil
  "Buffer position where the JDBC agent filter should resume line scanning.")

(defvar clutch-jdbc--async-callbacks (make-hash-table :test 'eql)
  "Map of JDBC request ids to the requests waiting for their replies.
A synchronous request's entry holds a :reply cell, a foreground
request's a :handler, and a metadata request's callbacks and timer.")

(defvar clutch-jdbc--busy-request-ids (make-hash-table :test 'eq)
  "Map of JDBC connection objects to their current in-flight request id.")

(defvar clutch-jdbc--connections-by-id (make-hash-table :test 'eql)
  "Map of JDBC connection ids to their live connection structs.")

(defvar clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq :weakness 'key)
  "Map of JDBC connection objects to their latest structured error details.")

(defconst clutch-jdbc--json-false (make-symbol "clutch-jdbc-json-false")
  "Sentinel used to represent JSON false distinctly from nil.")

(defconst clutch-jdbc--object-category-specs
  '((indexes . (:op "get-indexes" :key :indexes))
    (sequences . (:op "get-sequences" :key :sequences))
    (procedures . (:op "get-procedures" :key :procedures))
    (functions . (:op "get-functions" :key :functions))
    (triggers . (:op "get-triggers" :key :triggers)))
  "JDBC object category to agent operation/result-key mapping.")

(defun clutch-jdbc--agent-jar ()
  "Return the path to the clutch-jdbc-agent jar."
  (expand-file-name
   (format "clutch-jdbc-agent-%s.jar" clutch-jdbc-agent-version)
   clutch-jdbc-agent-dir))

(defun clutch-jdbc--drivers-dir ()
  "Return the drivers/ directory path."
  (expand-file-name "drivers" clutch-jdbc-agent-dir))

(defun clutch-jdbc--agent-jar-sha256 (jar)
  "Return the SHA-256 of JAR."
  (with-temp-buffer
    (set-buffer-multibyte nil)
    (insert-file-contents-literally jar)
    (secure-hash 'sha256 (current-buffer))))

(defun clutch-jdbc--agent-jar-valid-p (jar)
  "Return non-nil if JAR matches `clutch-jdbc-agent-sha256'.
If verification is disabled, return non-nil."
  (or (null clutch-jdbc-agent-sha256)
      (string-equal (clutch-jdbc--agent-jar-sha256 jar)
                    clutch-jdbc-agent-sha256)))

(defun clutch-jdbc--validate-agent-jar (jar)
  "Signal `user-error' unless JAR exists and passes checksum verification."
  (unless (file-exists-p jar)
    (user-error "JDBC agent jar not found: %s\nRun M-x clutch-jdbc-ensure-agent" jar))
  (unless (clutch-jdbc--agent-jar-valid-p jar)
    (user-error (concat "JDBC agent checksum mismatch: %s\n"
                        "Run M-x clutch-jdbc-ensure-agent to refresh it,\n"
                        "or set `clutch-jdbc-agent-sha256' to nil for a custom jar")
                jar)))

(defun clutch-jdbc--cleanup-stale-agent-jars ()
  "Delete stale versioned clutch-jdbc-agent jars from `clutch-jdbc-agent-dir'."
  (let ((current (file-name-nondirectory (clutch-jdbc--agent-jar)))
        (files (directory-files clutch-jdbc-agent-dir t
                                "\\`clutch-jdbc-agent-.*\\.jar\\'")))
    (dolist (file files)
      (unless (string-equal (file-name-nondirectory file) current)
        (delete-file file)))))

(defun clutch-jdbc--agent-live-p ()
  "Return non-nil if the agent process is running."
  (and clutch-jdbc--agent-process
       (process-live-p clutch-jdbc--agent-process)))

(defun clutch-jdbc--clear-async-callbacks (&optional conn)
  "Finish pending asynchronous JDBC callbacks.
When CONN is non-nil, clear only callbacks for that connection."
  (let (entries)
    (maphash (lambda (id entry)
               (when (or (null conn) (eq conn (plist-get entry :conn)))
                 (when-let* ((timer (plist-get entry :timer)))
                   (cancel-timer timer))
                 (push (cons id entry) entries)))
             clutch-jdbc--async-callbacks)
    (pcase-dolist (`(,id . ,entry) entries)
      (remhash id clutch-jdbc--async-callbacks)
      (cond ((plist-get entry :handler)
             (run-at-time 0 nil (plist-get entry :handler) nil))
            ((plist-get entry :errback)
             (run-at-time 0 nil (plist-get entry :errback) "JDBC connection closed"))))))

(defun clutch-jdbc--agent-sentinel (proc _event)
  "Finish pending requests when agent PROC is no longer running."
  (when (and (eq proc clutch-jdbc--agent-process) (not (process-live-p proc)))
    (clutch-jdbc--clear-async-callbacks)))

(defun clutch-jdbc--clear-request-state ()
  "Clear connections and request bookkeeping owned by the retired agent."
  (clrhash clutch-jdbc--busy-request-ids)
  (clrhash clutch-jdbc--connections-by-id))

(defun clutch-jdbc--dispatch-async-response (response)
  "Deliver RESPONSE to the request registered under its id.
Return non-nil when a request was waiting for it."
  (let* ((id (plist-get response :id))
         (entry (and id (gethash id clutch-jdbc--async-callbacks))))
    (when entry
      (remhash id clutch-jdbc--async-callbacks)
      (when-let* ((timer (plist-get entry :timer)))
        (cancel-timer timer))
      (cond
       ((plist-get entry :reply)
        (setcar (plist-get entry :reply) response))
       ;; A foreground request is told even when its connection is gone.
       ((plist-get entry :handler)
        (let ((conn (plist-get entry :conn)))
          (when (eql id (gethash conn clutch-jdbc--busy-request-ids))
            ;; The workflow still owns CONN, but this RPC has replied.
            (remhash conn clutch-jdbc--busy-request-ids)
            (setf (clutch-jdbc-conn-busy conn) t)))
        (run-at-time 0 nil (plist-get entry :handler) response))
       (t
        (let ((callback (plist-get entry :callback))
              (errback (plist-get entry :errback))
              (conn (plist-get entry :conn))
              (op (plist-get entry :op)))
          (run-at-time
           0 nil
           (lambda ()
             (when (or (not (clutch-jdbc-conn-p conn))
                       (eq conn
                           (gethash (clutch-jdbc-conn-conn-id conn)
                                    clutch-jdbc--connections-by-id)))
               (condition-case err
                   (progn
                     (when (clutch-jdbc--connection-invalidated-p response)
                       (clutch-jdbc--retire-invalidated-connection conn))
                     (if (eq t (plist-get response :ok))
                         (when callback
                           (funcall callback (plist-get response :result)))
                       (clutch-jdbc--remember-error-response conn op response)
                       (let ((message (clutch-jdbc--rpc-error-message op response)))
                         (if errback
                             (funcall errback message)
                           (message "clutch-jdbc async error: %s" message)))))
                 (error
                  (message "clutch-jdbc async callback failed: %s"
                           (error-message-string err))))))))))
      t)))

(defun clutch-jdbc--agent-filter (proc string)
  "Process filter: deliver complete JSON lines from PROC output STRING."
  (let ((buf (process-buffer proc)))
    (when (and (eq proc clutch-jdbc--agent-process) (buffer-live-p buf))
      (with-current-buffer buf
        (goto-char (point-max))
        (insert string)
        (goto-char (min (or clutch-jdbc--agent-scan-position (point-min))
                        (point-max)))
        (while (and (not clutch-jdbc--protocol-error)
                    (search-forward "\n" nil t))
          (let ((line (string-trim (buffer-substring (point-min) (point)))))
            (delete-region (point-min) (point))
            (goto-char (point-min))
            (unless (string-empty-p line)
              (let ((response
                     (condition-case err
                         (json-parse-string line :object-type 'plist
                                            :array-type 'list
                                            :null-object nil
                                            :false-object clutch-jdbc--json-false)
                       (error
                        (setq clutch-jdbc--protocol-error
                              (format "clutch-jdbc-agent emitted invalid JSON: %s"
                                      (error-message-string err)))
                        nil))))
                ;; A reply that nobody waits for, as to an abandoned
                ;; request, is dropped.
                (when response
                  (clutch-jdbc--dispatch-async-response response))))))
        (setq clutch-jdbc--agent-scan-position (point-max)))
      ;; Unreadable output leaves the protocol unsynchronized.
      (when clutch-jdbc--protocol-error
        (clutch-jdbc--stop-agent)))))

(defun clutch-jdbc--start-agent ()
  "Start the clutch-jdbc-agent process and wait for its ready signal."
  (let ((jar (clutch-jdbc--agent-jar)))
    (clutch-jdbc--validate-agent-jar jar)
    (unless (executable-find clutch-jdbc-agent-java-executable)
      (user-error "Java not found.  Set `clutch-jdbc-agent-java-executable'"))
    (let* ((buf (generate-new-buffer " *clutch-jdbc-agent*"))
           (stderr (get-buffer-create "*clutch-jdbc-agent-stderr*"))
           (proc (progn
                   ;; The stderr buffer is reused across agent restarts, and
                   ;; startup diagnostics read its tail.  Drop the previous
                   ;; agent's output so it cannot be reported as this one's.
                   (with-current-buffer stderr
                     (let ((inhibit-read-only t))
                       (erase-buffer)))
                   (make-process
                    :name "clutch-jdbc-agent"
                    :buffer buf
                    :command (append (list clutch-jdbc-agent-java-executable)
                                     clutch-jdbc-agent-jvm-args
                                     (list "-jar" jar (clutch-jdbc--drivers-dir)))
                    :connection-type 'pipe
                    ;; The protocol is line-delimited JSON, so both directions
                    ;; are UTF-8 regardless of the locale Emacs was started in.
                    :coding '(utf-8-unix . utf-8-unix)
                    :filter #'clutch-jdbc--agent-filter
                    :sentinel #'clutch-jdbc--agent-sentinel
                    :stderr stderr
                    :noquery t))))
      (setq clutch-jdbc--agent-process proc
            clutch-jdbc--protocol-error nil)
      (clutch-jdbc--clear-async-callbacks)
      (clutch-jdbc--clear-request-state)
      ;; Wait for the ready message (id=0).
      (let (started)
        (unwind-protect
            (let ((ready (clutch-jdbc--recv-response 0)))
              (unless (eq t (plist-get ready :ok))
                (error "JDBC agent failed to start: %s" (plist-get ready :error)))
              (setq started proc))
          (when (and (not started) (eq proc clutch-jdbc--agent-process))
            (clutch-jdbc--stop-agent)))))))

(defun clutch-jdbc--kill-agent-process (proc)
  "Delete agent PROC together with its process buffer.
Every agent teardown goes through here so a retired buffer cannot outlive
its process."
  (let ((buf (process-buffer proc)))
    (delete-process proc)
    (when (buffer-live-p buf)
      (kill-buffer buf))))

(defun clutch-jdbc--stop-agent ()
  "Stop the shared clutch-jdbc-agent process, if running."
  (when clutch-jdbc--agent-process
    (clutch-jdbc--kill-agent-process clutch-jdbc--agent-process))
  (setq clutch-jdbc--agent-process nil)
  (clutch-jdbc--clear-async-callbacks)
  (clutch-jdbc--clear-request-state))

(defun clutch-jdbc--ensure-agent ()
  "Ensure the agent process is running, starting it if necessary."
  (unless (clutch-jdbc--agent-live-p)
    (clutch-jdbc--stop-agent)
    (clutch-jdbc--start-agent)))

(defun clutch-jdbc--agent-stderr-string ()
  "Return the full JDBC agent stderr buffer as a string, or nil when empty."
  (when-let* ((buf (get-buffer "*clutch-jdbc-agent-stderr*")))
    (with-current-buffer buf
      (let ((text (string-trim (buffer-string))))
        (unless (string-empty-p text)
          text)))))

(defun clutch-jdbc--agent-stderr-tail ()
  "Return the last 8 non-empty lines of agent stderr as a string.
Return nil when stderr is empty."
  (when-let* ((text (clutch-jdbc--agent-stderr-string)))
    (string-join
     (last (seq-filter
            (lambda (line) (not (string-empty-p (string-trim line))))
            (split-string text "\n" t))
           8)
     "\n")))

(defun clutch-jdbc--agent-exit-error-message ()
  "Return a user-facing error string when the JDBC agent stopped early."
  (let ((stderr (clutch-jdbc--agent-stderr-string))
        (stderr-tail (clutch-jdbc--agent-stderr-tail)))
    (cond
     (clutch-jdbc--protocol-error)
     ((and stderr
           (string-match-p "UnsupportedClassVersionError" stderr))
      (format "clutch-jdbc-agent requires a newer Java runtime than `%s'. Update `clutch-jdbc-agent-java-executable' or JAVA_HOME.\n%s"
              clutch-jdbc-agent-java-executable
              stderr-tail))
     (stderr-tail
      (format "clutch-jdbc-agent exited before replying:\n%s" stderr-tail))
     (t
      "clutch-jdbc-agent exited before replying"))))

;;;; Synchronous RPC

(defvar clutch-jdbc--next-request-id 1
  "Auto-incrementing request id counter.")

(defun clutch-jdbc--request-params (params)
  "Return PARAMS with opt-in debug capture flags when enabled."
  (if (or (not clutch-debug-mode)
          (assq 'debug params))
      params
    (append params '((debug . t)))))

(defun clutch-jdbc--send (op params)
  "Send OP with PARAMS to the agent and return the request id."
  (let* ((id (cl-incf clutch-jdbc--next-request-id))
         (request `((id . ,id)
                    (op . ,op)
                    (params . ,(clutch-jdbc--request-params params))))
         (msg (let ((json-false clutch-jdbc--json-false))
                (json-encode request))))
    (process-send-string clutch-jdbc--agent-process (concat msg "\n"))
    id))

(defun clutch-jdbc--recv-response (id &optional timeout-seconds op conn)
  "Wait for and return the response with matching ID as a plist.
TIMEOUT-SECONDS defaults to `clutch-jdbc-rpc-timeout-seconds'.
OP, when non-nil, names the RPC for context-sensitive timeout errors.
CONN, when non-nil, is the connection the request ran on; a timeout with
a live agent then condemns only that connection instead of the process."
  (let ((deadline (+ (float-time)
                     (or timeout-seconds clutch-jdbc-rpc-timeout-seconds)))
        (reply (list nil))
        failure-message)
    (puthash id (list :reply reply) clutch-jdbc--async-callbacks)
    (unwind-protect
        (while (and (not (car reply))
                    (not failure-message)
                    (< (float-time) deadline))
          (if (clutch-jdbc--agent-live-p)
              (progn
                (accept-process-output clutch-jdbc--agent-process 0.05)
                (sit-for 0 t))
            (setq failure-message (clutch-jdbc--agent-exit-error-message))))
      (remhash id clutch-jdbc--async-callbacks))
    (unless (or (car reply) failure-message (clutch-jdbc--agent-live-p))
      (setq failure-message (clutch-jdbc--agent-exit-error-message)))
    (or (car reply)
        (if (and (clutch-jdbc-conn-p conn) (not failure-message))
            ;; One request went silent but the agent process is alive.  The
            ;; agent serves requests on a thread pool, so a stuck JDBC call
            ;; wedges only the session it ran on; killing the process would
            ;; also destroy every other connection's sessions and any open
            ;; transactions.  Condemn the owning connection alone.
            (progn
              (clutch-jdbc--release-stuck-connection conn)
              (signal 'clutch-db-error
                      (list "Connection lost — reconnect with C-c C-e")))
          ;; The agent stopped, or the silent request has no owning
          ;; connection (startup handshake, connect), so there is nothing
          ;; narrower to reset than the process and every registration
          ;; hanging off it.
          (clutch-jdbc--stop-agent)
          (signal 'clutch-db-error
                  (list (or failure-message
                            (if (equal op "connect")
                                "Connection attempt timed out or JDBC agent became unresponsive"
                              "Connection lost — reconnect with C-c C-e"))))))))

(defun clutch-jdbc--recv-response-nonfatal (id timeout-seconds)
  "Wait for response ID up to TIMEOUT-SECONDS.
Return the response plist, or nil on timeout/quit.
Unlike `clutch-jdbc--recv-response', this never kills the agent process."
  (let ((inhibit-quit t)
        (deadline (+ (float-time) timeout-seconds))
        (reply (list nil))
        gave-up)
    (puthash id (list :reply reply) clutch-jdbc--async-callbacks)
    (while (and (not (car reply)) (not gave-up)
                (clutch-jdbc--agent-live-p)
                (< (float-time) deadline))
      (let ((output (with-local-quit
                      (accept-process-output clutch-jdbc--agent-process 0.05))))
        (sit-for 0 t)
        (when (and (not output) quit-flag)
          (setq gave-up t
                quit-flag nil))))
    (remhash id clutch-jdbc--async-callbacks)
    (car reply)))

(defun clutch-jdbc--rpc (conn op params &optional timeout-seconds)
  "Send OP with PARAMS for CONN and return the result plist.
CONN is nil only for connection-independent operations such as connect.
TIMEOUT-SECONDS overrides the default wait time.  Signals
`clutch-db-error' on agent-reported errors."
  (if conn
      (setq conn (clutch-jdbc--require-current-connection conn))
    (clutch-jdbc--ensure-agent))
  (let* ((id (clutch-jdbc--send op params))
         (timeout (or timeout-seconds
                      (and conn (clutch-jdbc--conn-rpc-timeout conn))))
         (response (clutch-jdbc--recv-response id timeout op conn)))
    (clutch-jdbc--response-result-or-signal conn op response)))

(defun clutch-jdbc--rpc-error-message (op response)
  "Return a user-facing error string for OP from RESPONSE."
  (let ((message (or (plist-get response :error)
                     (format "agent error on op %s" op))))
    (if (and (plist-get response :diag)
             (not (string-match-p (regexp-quote clutch-debug-buffer-name) message)))
        (if clutch-debug-mode
            (format "%s See %s for details." message clutch-debug-buffer-name)
          (format
           "%s Enable clutch-debug-mode, reproduce the failure, then inspect %s."
           message clutch-debug-buffer-name))
      message)))

(defun clutch-jdbc--error-details-from-response (op response)
  "Build a structured error-details plist for OP from RESPONSE."
  (when-let* ((diag (plist-get response :diag)))
    (list :backend 'jdbc
          :summary (or (plist-get response :error)
                       (and op (format "agent error on op %s" op)))
          :diag (copy-tree diag)
          :debug (copy-tree (plist-get response :debug))
          :stderr-tail (clutch-jdbc--agent-stderr-tail))))

(defun clutch-jdbc--remember-error-response (conn op response)
  "Remember JDBC error RESPONSE for CONN and OP, and return its details plist.
When CONN is nil, return the details snapshot for the current failure."
  (when-let* ((details (clutch-jdbc--error-details-from-response op response)))
    (when conn
      (puthash conn details clutch-jdbc--error-details-by-conn))
    details))

(defun clutch-jdbc--connection-invalidated-p (response)
  "Return non-nil if RESPONSE has an invalidated logical connection."
  (or (eq t (plist-get response :connection-invalidated))
      (eq t (plist-get (plist-get response :diag) :connection-invalidated))))

(defun clutch-jdbc--retire-invalidated-connection (conn)
  "Retire invalidated JDBC CONN from local live-request state.
The agent has already removed the logical connection, so do not send a
disconnect request.  Preserve connection-scoped diagnostics for the caller."
  (when (clutch-jdbc-conn-p conn)
    (remhash conn clutch-jdbc--busy-request-ids)
    (clutch-jdbc--clear-async-callbacks conn)
    (when (eq conn (gethash (clutch-jdbc-conn-conn-id conn)
                            clutch-jdbc--connections-by-id))
      (remhash (clutch-jdbc-conn-conn-id conn)
               clutch-jdbc--connections-by-id))))

(defun clutch-jdbc--release-stuck-connection (conn)
  "Retire CONN while a request on it is unanswered, asking the agent to drop it.
The release uses force-disconnect, which bypasses the connection's locks
in the agent: the ordinary disconnect queues behind them, so the
unanswered request could block the release forever and pin an agent
thread.  The request is sent without waiting; its reply, if any, finds
nobody waiting and is dropped, as is an older agent's unknown-op error."
  (let ((live (clutch-db-live-p conn)))
    (clutch-jdbc--retire-invalidated-connection conn)
    (when live
      (clutch-jdbc--send "force-disconnect"
                         `((conn-id . ,(clutch-jdbc-conn-conn-id conn)))))))

(defun clutch-jdbc--response-result-or-signal (conn op response)
  "Return RESPONSE's result or signal `clutch-db-error' for OP.
When CONN is non-nil, remember structured diagnostics on the connection."
  (when-let* ((conn) (catalog (plist-get response :catalog)))
    (setf (clutch-jdbc-conn-params conn)
          (plist-put (clutch-jdbc-conn-params conn) :catalog catalog)))
  (when (clutch-jdbc--connection-invalidated-p response)
    (clutch-jdbc--retire-invalidated-connection conn))
  (if (eq t (plist-get response :ok))
      (plist-get response :result)
    (let* ((details (clutch-jdbc--remember-error-response conn op response))
           (diag (plist-get response :diag))
           (execution-not-started
            (and (clutch-jdbc-conn-p conn)
                 (eql (clutch-jdbc-conn-conn-id conn)
                      (plist-get diag :conn-id))
                 (member op '("execute" "execute-params"))
                 (equal (plist-get diag :category) "query")
                 (equal (plist-get diag :op) op)
                 (eq t (plist-get diag :connection-invalidated))
                 (eq t (plist-get diag :execution-not-started)))))
      (signal (if execution-not-started
                  'clutch-db-execution-not-started
                'clutch-db-error)
              (if details
                  (list (clutch-jdbc--rpc-error-message op response) details)
                (list (clutch-jdbc--rpc-error-message op response)))))))

(defun clutch-jdbc--require-current-connection (conn)
  "Return the live registered owner of CONN, or signal `clutch-db-error'.
Metadata views may copy a handle to override its schema, but must still
belong to the same agent process as its registered owner."
  (let ((owner (gethash (clutch-jdbc-conn-conn-id conn)
                        clutch-jdbc--connections-by-id)))
    (unless (and owner
                 (eq (clutch-jdbc-conn-process conn)
                     (clutch-jdbc-conn-process owner))
                 (clutch-db-live-p owner))
      (signal 'clutch-db-error '("JDBC connection is no longer live")))
    owner))

(defun clutch-jdbc--rpc-on-conn (conn op params &optional timeout-seconds)
  "Send OP with PARAMS while tracking the in-flight request for CONN.
TIMEOUT-SECONDS overrides CONN's RPC timeout."
  (setq conn (clutch-jdbc--require-current-connection conn))
  (let* ((id (clutch-jdbc--send op params))
         (timeout (or timeout-seconds (clutch-jdbc--conn-rpc-timeout conn)))
         (clear-request-id t)
         response)
    (puthash conn id clutch-jdbc--busy-request-ids)
    (unwind-protect
        (condition-case nil
            (progn
              (setq response (clutch-jdbc--recv-response id timeout op conn))
              (clutch-jdbc--response-result-or-signal conn op response))
          (quit
           ;; The late foreground reply can no longer confirm the database.
           (when (clutch-jdbc--sqlserver-conn-p conn)
             (setf (clutch-jdbc-conn-params conn)
                   (plist-put (clutch-jdbc-conn-params conn) :catalog nil)))
           (setq clear-request-id nil)
           (signal 'quit nil)))
      (when (and clear-request-id
                 (eql (gethash conn clutch-jdbc--busy-request-ids) id))
        (remhash conn clutch-jdbc--busy-request-ids)))))

(defun clutch-jdbc--rpc-async (op params callback &optional errback timeout-seconds conn)
  "Send OP with PARAMS to the agent asynchronously.
CALLBACK receives the result plist on success.  ERRBACK receives a
string error message on failure.  TIMEOUT-SECONDS defaults to CONN's RPC
timeout, or `clutch-jdbc-rpc-timeout-seconds' without CONN.  CONN tracks
connection-scoped diagnostics when non-nil.  Return the request id."
  (if conn
      (setq conn (clutch-jdbc--require-current-connection conn))
    (clutch-jdbc--ensure-agent))
  (let* ((id (clutch-jdbc--send op params))
         (timeout (or timeout-seconds
                      (and conn (clutch-jdbc--conn-rpc-timeout conn))
                      clutch-jdbc-rpc-timeout-seconds))
         (timer (run-at-time
                 timeout nil
                 (lambda ()
                   (let ((entry (gethash id clutch-jdbc--async-callbacks)))
                     (when entry
                       (remhash id clutch-jdbc--async-callbacks)
                       (when-let* ((timeout-errback (plist-get entry :errback)))
                         (funcall timeout-errback
                                  (format "clutch-jdbc-agent: timeout waiting for async response to request %d"
                                          id)))))))))
    (puthash id (list :callback callback :errback errback :timer timer
                      :conn conn :op op)
             clutch-jdbc--async-callbacks)
    id))

;;;; JDBC URL builder

(defun clutch-jdbc--sql-interface-url (params)
  "Build a MongoDB SQL Interface JDBC URL from PARAMS.
The MongoDB JDBC driver's query database is passed separately as the
driver-specific `database' property; the optional URL path remains available
for the MongoDB default auth database."
  (let* ((host (or (plist-get params :host) "localhost"))
         (port (plist-get params :port))
         (auth-db (or (plist-get params :auth-database)
                      (plist-get params :auth-source))))
    (format "jdbc:mongodb://%s%s%s"
            host
            (if port (format ":%d" port) "")
            (if (and auth-db (not (string-empty-p auth-db)))
                (format "/%s" auth-db)
              ""))))

(defun clutch-jdbc--sql-interface-jdbc-url-p (url)
  "Return non-nil when URL is a MongoDB SQL Interface JDBC URL."
  (and (stringp url)
       (or (string-prefix-p "jdbc:mongodb:" url)
           (string-prefix-p "jdbc:mongodb+srv:" url))))

(defun clutch-jdbc--build-url (driver params)
  "Build a JDBC URL for DRIVER using connection PARAMS plist.
If :url is present in PARAMS it is used as-is (allows full override).
Otherwise constructs a URL from :host, :port, and :database (service name)
or :sid (Oracle SID-style connection)."
  (or (and (eq driver 'mongodb)
           (when-let* ((url (plist-get params :url)))
             (unless (clutch-jdbc--sql-interface-jdbc-url-p url)
               (signal 'clutch-db-error
                       (list "MongoDB SQL Interface JDBC URLs must start with jdbc:mongodb:")))
             url))
      (and (not (eq driver 'mongodb))
           (plist-get params :url))
      (let ((host     (or (plist-get params :host) "localhost"))
            (port     (or (plist-get params :port)
                          (clutch-backend-default-port driver)))
            (database (plist-get params :database))
            (sid      (plist-get params :sid)))
        (pcase driver
          ('oracle
           (if sid
               (format "jdbc:oracle:thin:@%s:%d:%s"
                       host port sid)
             (format "jdbc:oracle:thin:@//%s:%d/%s"
                     host port database)))
          ('sqlserver
           (format "jdbc:sqlserver://%s:%d;databaseName=%s"
                   host port database))
          ('db2
           (format "jdbc:db2://%s:%d/%s"
                   host port database))
          ('snowflake
           (format "jdbc:snowflake://%s.snowflakecomputing.com/?db=%s"
                   host database))
          ('redshift
           (format "jdbc:redshift://%s:%d/%s"
                   host port database))
          ('clickhouse
           (format "jdbc:clickhouse://%s:%d/%s"
                   host port database))
          ('mongodb
           (clutch-jdbc--sql-interface-url params))
          (_
           (error "Unknown JDBC driver %s; provide :url directly" driver))))))

(defun clutch-jdbc--prop-value (props key)
  "Return string-keyed connection property KEY from PROPS, or nil."
  (cdr (assoc-string key props t)))

(defun clutch-jdbc--sql-interface-props (params)
  "Return JDBC properties for MongoDB SQL Interface PARAMS.
The official MongoDB JDBC driver requires the driver-specific `database'
property even when the URL includes a default auth database."
  (let* ((props (copy-sequence
                 (clutch-jdbc--normalize-props (plist-get params :props))))
         (database (plist-get params :database))
         (prop-database (clutch-jdbc--prop-value props "database")))
    (cond
     ((and prop-database database
           (not (string-equal prop-database database)))
      (signal 'clutch-db-error
              (list (format "Conflicting MongoDB database values: :database %S and :props database %S"
                            database prop-database))))
     (prop-database props)
     ((and database (not (string-empty-p database)))
      (cons (cons "database" database) props))
     (t
      (signal 'clutch-db-error
              (list "MongoDB SQL Interface JDBC connections require :database or :props ((\"database\" . ...))"))))))

(defun clutch-jdbc--driver-props (driver params url)
  "Return normalized JDBC properties for DRIVER connecting to URL with PARAMS."
  (if (clutch-jdbc--mongodb-driver-p driver params)
      (clutch-jdbc--sql-interface-props params)
    (let ((props (clutch-jdbc--normalize-props (plist-get params :props))))
      (if (and (eq driver 'oracle)
               (string-prefix-p "jdbc:oracle:thin:" url t)
               (not (assoc "oracle.net.disableOob" props)))
          (cons '("oracle.net.disableOob" . "true") props)
        props))))

(defun clutch-jdbc--driver-class (driver params)
  "Return the concrete JDBC driver class for DRIVER and PARAMS."
  (let ((explicit (plist-get params :driver-class)))
    (cond
     ((and (stringp explicit)
           (not (string-empty-p explicit)))
      explicit)
     ((and explicit
           (not (stringp explicit)))
      (signal 'clutch-db-error
              (list ":driver-class must be a non-empty string")))
     ((plist-get (alist-get driver clutch-jdbc--driver-sources) :class))
     (t
      (signal 'clutch-db-error
              (list (format "JDBC backend %S requires :driver-class" driver)))))))

(defun clutch-jdbc--effective-driver (driver params)
  "Return internal JDBC driver for user-facing DRIVER and PARAMS."
  (let ((url (plist-get params :url)))
    (cond
     ((eq driver 'mongodb)
      (if (clutch-backend-jdbc-transport-p 'mongodb params)
          'mongodb
        (signal 'clutch-db-error
                (list "Ordinary MongoDB uses the native mongodb backend; JDBC is only for :surface sql-interface"))))
     ((and (eq driver 'jdbc)
           (stringp url)
           (string-prefix-p "jdbc:cassandra://" url))
      'cassandra)
     ((and (eq driver 'jdbc)
           (stringp url)
           (string-prefix-p "jdbc:oracle:" url t))
      (signal 'clutch-db-error
              (list "Oracle JDBC URLs require :backend oracle, not :backend jdbc")))
     (t driver))))

;;;; Connect function

(defun clutch-jdbc--mongodb-driver-p (driver params)
  "Return non-nil when DRIVER/PARAMS represent MongoDB SQL Interface JDBC."
  (or (and (eq driver 'mongodb)
           (clutch-backend-jdbc-transport-p 'mongodb params))
      (clutch-jdbc--sql-interface-jdbc-url-p
       (plist-get params :url))))

(defun clutch-jdbc--manual-commit-capable-p (driver params)
  "Return non-nil when DRIVER/PARAMS can expose JDBC transaction controls."
  (not (or (eq driver 'cassandra)
           (clutch-jdbc--mongodb-driver-p driver params))))

(defun clutch-jdbc--manual-commit-mode (driver params)
  "Return non-nil when DRIVER with PARAMS should use manual-commit mode.
Oracle defaults to manual-commit when `clutch-jdbc-oracle-manual-commit' is
non-nil.  Any driver opts in explicitly via `:manual-commit t' in PARAMS."
  (cond
   ((not (clutch-jdbc--manual-commit-capable-p driver params))
    (when (plist-get params :manual-commit)
      (signal 'clutch-db-error
              (list (if (eq driver 'cassandra)
                        "Cassandra JDBC does not support Clutch manual-commit controls"
                      "MongoDB JDBC does not support Clutch manual-commit controls"))))
    nil)
   ((plist-member params :manual-commit)
    (plist-get params :manual-commit))
   (t
    (and (eq driver 'oracle)
         clutch-jdbc-oracle-manual-commit))))

(defun clutch-jdbc--apply-timeout-defaults (params)
  "Return a copy of PARAMS with absent timeout keys set to their global defaults."
  (clutch-db--apply-connect-defaults
   (clutch-db--reject-removed-connect-params params)
   `((:connect-timeout . ,clutch-connect-timeout-seconds)
     (:read-idle-timeout . ,clutch-read-idle-timeout-seconds)
     (:query-timeout . ,clutch-query-timeout-seconds)
     (:rpc-timeout . ,clutch-jdbc-rpc-timeout-seconds))))

(defun clutch-jdbc--setup-prerequisites (driver)
  "Ensure agent jar and DRIVER jar are present."
  ;; Existence check only: the jar's checksum is verified where it counts,
  ;; when the shared JVM actually starts (`clutch-jdbc--start-agent') and
  ;; right after download.  Re-hashing 2.4MB per logical connect bought no
  ;; integrity, and metadata-keyed caching could wave through a replaced
  ;; file whose size and mtime were preserved.
  (let ((jar (clutch-jdbc--agent-jar)))
    (unless (file-exists-p jar)
      (user-error "JDBC agent not found.  Run M-x clutch-jdbc-ensure-agent")))
  (when-let* ((spec (alist-get driver clutch-jdbc--driver-sources))
              (filename (plist-get spec :filename))
              (dest (expand-file-name filename (clutch-jdbc--drivers-dir))))
    (unless (file-exists-p dest)
      (let ((label (clutch-jdbc--driver-install-label driver)))
        (cond
         ((plist-get spec :maven)
          (user-error
           "%s driver not found.  Run M-x clutch-jdbc-install-driver RET %s"
           label driver))
         ((plist-get spec :manual)
          (user-error "%s driver requires manual download.\nURL: %s\nPlace as: %s"
                      label
                      (plist-get spec :manual) dest)))))))

(defun clutch-jdbc--driver-install-label (driver)
  "Return a user-facing driver label for DRIVER."
  (pcase driver
    ('mongodb "MongoDB SQL Interface")
    (_ (capitalize (symbol-name driver)))))

(defun clutch-db-jdbc-connect (driver params)
  "Connect to a JDBC data source of type DRIVER using PARAMS plist.
DRIVER is a symbol (e.g. \\='oracle, \\='sqlserver) captured by the
registration closure — users do not pass it directly.
Returns a `clutch-jdbc-conn'."
  (setq driver (clutch-jdbc--effective-driver driver params))
  (unless (or (null clutch-jdbc-validate-after-idle-seconds)
              (and (integerp clutch-jdbc-validate-after-idle-seconds)
                   (>= clutch-jdbc-validate-after-idle-seconds 0)))
    (user-error
     "JDBC idle validation interval must be nil or a non-negative integer"))
  (when (eq driver 'cassandra)
    (let ((url (plist-get params :url)))
      (unless (and (stringp url) (string-prefix-p "jdbc:cassandra://" url))
        (user-error "Cassandra requires a :url starting with jdbc:cassandra://"))))
  (clutch-jdbc--setup-prerequisites driver)
  (clutch-jdbc--ensure-agent)
  (let* ((normalized-params (clutch-jdbc--apply-timeout-defaults params))
         (manual-commit-p (clutch-jdbc--manual-commit-mode driver normalized-params))
         (url      (clutch-jdbc--build-url driver normalized-params))
         (user     (plist-get normalized-params :user))
         (password (plist-get normalized-params :password))
         (props    (clutch-jdbc--driver-props driver normalized-params url))
         (driver-class (clutch-jdbc--driver-class driver normalized-params))
         (connect-timeout (plist-get normalized-params :connect-timeout))
         (read-idle-timeout (plist-get normalized-params :read-idle-timeout))
         (rpc-timeout (plist-get normalized-params :rpc-timeout))
         (result   (clutch-jdbc--rpc
                    nil "connect"
                    `((url      . ,url)
                      (driver-class . ,driver-class)
                      (user     . ,user)
                      (password . ,password)
                      (auto-commit . ,(if manual-commit-p
                                          clutch-jdbc--json-false
                                        t))
                      (connect-timeout-seconds . ,connect-timeout)
                      ,@(when read-idle-timeout
                          `((network-timeout-seconds . ,read-idle-timeout)))
                      ,@(when (and (integerp clutch-jdbc-validate-after-idle-seconds)
                                   (> clutch-jdbc-validate-after-idle-seconds 0))
                          `((validate-after-idle-seconds
                             . ,clutch-jdbc-validate-after-idle-seconds)))
                      ,@(when props `((props . ,props))))
                    rpc-timeout)))
    (let* ((conn-params (plist-put normalized-params :driver driver))
           (conn-params (if (eq driver 'mongodb)
                            (plist-put conn-params :backend 'mongodb)
                          conn-params))
           (conn-params (if (eq driver 'mongodb)
                            (plist-put conn-params :surface 'sql-interface)
                          conn-params))
           (conn (make-clutch-jdbc-conn
                  :process  clutch-jdbc--agent-process
                  :conn-id  (plist-get result :conn-id)
                  :driver   driver
                  :reports-catalog (stringp (plist-get result :catalog))
                  :describe-source-columns (eq (plist-get result :describe-source-columns) t)
                  :params   conn-params
                  :busy     nil)))
      (puthash (clutch-jdbc-conn-conn-id conn) conn clutch-jdbc--connections-by-id)
      (when-let* ((schema (plist-get conn-params :schema))
                  ((or (clutch-jdbc--oracle-conn-p conn)
                       (clutch-jdbc--duckdb-conn-p conn))))
        ;; The session starts in the schema PARAMS name, as after
        ;; `clutch-switch-schema'.
        (let (switched)
          (unwind-protect
              (condition-case err
                  (progn
                    (if (clutch-jdbc--oracle-conn-p conn)
                        (clutch-db-set-current-schema
                         conn (clutch-jdbc--oracle-read-schema schema))
                      (clutch-db-query
                       conn
                       (concat "USE "
                               (when-let* ((catalog (plist-get conn-params :catalog)))
                                 (concat (clutch-db-escape-identifier conn catalog) "."))
                               (clutch-db-escape-identifier conn schema))))
                    (setq switched t))
                (clutch-db-error
                 (signal 'clutch-db-error
                         (cons (format "Could not start in schema %s: %s"
                                       (if-let* ((catalog (plist-get conn-params :catalog)))
                                           (concat catalog "." schema)
                                         schema)
                                       (cadr err))
                               (cddr err)))))
            (unless switched
              (clutch-db-disconnect conn)))))
      (when (clutch-jdbc--sqlserver-conn-p conn)
        (let (ready)
          (unwind-protect
              (let ((requested (plist-get conn-params :catalog))
                    (opened (plist-get result :catalog)))
                (cond
                 ((and requested (not (equal requested opened)))
                  (clutch-db-query conn (concat "USE " (clutch-db-escape-identifier conn requested))))
                 (opened (setf (clutch-jdbc-conn-params conn) (plist-put conn-params :catalog opened)))
                 (t (clutch-jdbc--read-sqlserver-catalog conn)))
                (setq ready t))
            (unless ready
              (clutch-db-disconnect conn)))))
      conn)))

;;;; Register backend

;; Each JDBC driver gets its own closure so the driver type is available
;; inside clutch-db-jdbc-connect without requiring a redundant :driver key
;; in the user's params plist (:backend is stripped by clutch--build-conn
;; before the connect-fn is called).
(dolist (entry clutch-jdbc--driver-metadata)
  (let ((driver (car entry)))
    (unless (alist-get driver clutch-backend--registry)
      (add-to-list
       'clutch-backend--registry
       (cons driver
             (append (cdr entry)
                     (list :require 'clutch-db-jdbc
                           :connect-fn
                           (lambda (p)
                             (clutch-db-jdbc-connect driver p)))))
       t))))

;;;; Lifecycle methods

(cl-defmethod clutch-db-disconnect ((conn clutch-jdbc-conn))
  "Disconnect JDBC CONN, releasing it in the agent.
While a statement runs on CONN, the agent holds its lock and an ordinary
disconnect would wait behind it, so CONN is force-disconnected instead and
the statement reports that its outcome is unknown."
  (remhash conn clutch-jdbc--error-details-by-conn)
  (if (clutch-db-busy-p conn)
      (clutch-jdbc--release-stuck-connection conn)
    (let ((live (clutch-db-live-p conn)))
      (clutch-jdbc--retire-invalidated-connection conn)
      (when live
        (let ((id (clutch-jdbc--send
                   "disconnect"
                   `((conn-id . ,(clutch-jdbc-conn-conn-id conn))))))
          (clutch-jdbc--recv-response-nonfatal
           id clutch-jdbc-disconnect-timeout-seconds))))))

(cl-defmethod clutch-db-live-p ((conn clutch-jdbc-conn))
  "Return non-nil if the agent process is running and CONN belongs to it.
Checks both that the stored process is live AND that it is still the
current agent process.  After a timeout kill, `clutch-jdbc--agent-process'
is set to nil before the old JVM fully exits, so the old process may still
pass `process-live-p' briefly; the identity check closes that window."
  (and clutch-jdbc--agent-process
       (eq (clutch-jdbc-conn-process conn) clutch-jdbc--agent-process)
       (eq conn
           (gethash (clutch-jdbc-conn-conn-id conn)
                    clutch-jdbc--connections-by-id))
       (process-live-p (clutch-jdbc-conn-process conn))))

(cl-defmethod clutch-db-backend-key ((conn clutch-jdbc-conn))
  "Return the registered backend key for JDBC CONN."
  (clutch-jdbc--conn-driver conn))

(cl-defmethod clutch-db-error-details ((conn clutch-jdbc-conn))
  "Return the latest structured error details snapshot for JDBC CONN."
  (when-let* ((details (gethash conn clutch-jdbc--error-details-by-conn)))
    (copy-tree details)))

(cl-defmethod clutch-db-clear-error-details ((conn clutch-jdbc-conn))
  "Forget the latest structured error details snapshot for JDBC CONN."
  (remhash conn clutch-jdbc--error-details-by-conn))

(defun clutch-jdbc--conn-rpc-timeout (conn)
  "Return the RPC timeout in seconds for CONN.
Always non-nil: `clutch-jdbc--apply-timeout-defaults' ensures the value is
stored in params at connect time."
  (plist-get (clutch-jdbc-conn-params conn) :rpc-timeout))

(defun clutch-jdbc--conn-query-timeout (conn &optional async)
  "Return the query timeout in seconds to send with a request on CONN.
A request that Emacs waits for always gets a positive timeout: CONN's
limit when shorter, else the RPC timeout less five seconds, but at least
one second.  With ASYNC non-nil nothing waits, so CONN's limit is sent
as is, or 0, meaning none, when CONN has no positive limit."
  (let ((limit (plist-get (clutch-jdbc-conn-params conn) :query-timeout))
        (budget (max 1 (- (clutch-jdbc--conn-rpc-timeout conn) 5))))
    (cond ((not (and limit (> limit 0))) (if async 0 budget))
          (async limit)
          (t (min limit budget)))))

(defun clutch-jdbc--oracle-conn-p (conn)
  "Return non-nil when CONN is an Oracle JDBC connection."
  (eq (clutch-jdbc--conn-driver conn) 'oracle))

(defun clutch-jdbc--url-prefix-p (conn prefix)
  "Return non-nil for JDBC CONN URLs with PREFIX."
  (let ((url (plist-get (clutch-jdbc-conn-params conn) :url)))
    (and (stringp url)
         (string-prefix-p prefix url))))

(defun clutch-jdbc--cassandra-conn-p (conn)
  "Return non-nil for a Cassandra JDBC connection CONN."
  (eq (clutch-jdbc--conn-driver conn) 'cassandra))

(defun clutch-jdbc--duckdb-conn-p (conn)
  "Return non-nil when CONN is a DuckDB JDBC connection."
  (clutch-jdbc--url-prefix-p conn "jdbc:duckdb:"))

(defun clutch-jdbc--mysql-family-conn-p (conn)
  "Return non-nil for a MySQL or MariaDB JDBC CONN."
  (or (clutch-jdbc--url-prefix-p conn "jdbc:mysql:")
      (clutch-jdbc--url-prefix-p conn "jdbc:mariadb:")))

(defun clutch-jdbc--limit-offset-conn-p (conn)
  "Return non-nil when JDBC CONN should use LIMIT/OFFSET pagination."
  (let ((driver (clutch-jdbc--conn-driver conn)))
    (or (memq driver '(redshift clickhouse))
        (clutch-jdbc--mongodb-conn-p conn)
        (clutch-jdbc--duckdb-conn-p conn)
        (clutch-jdbc--mysql-family-conn-p conn)
        (clutch-jdbc--url-prefix-p conn "jdbc:redshift:")
        (clutch-jdbc--url-prefix-p conn "jdbc:clickhouse:")
        (clutch-jdbc--url-prefix-p conn "jdbc:sqlite:")
        (clutch-jdbc--url-prefix-p conn "jdbc:postgresql:"))))

(defun clutch-jdbc--clickhouse-conn-p (conn)
  "Return non-nil when CONN is a ClickHouse JDBC connection."
  (eq (clutch-jdbc--conn-driver conn) 'clickhouse))

(defun clutch-jdbc--sqlserver-conn-p (conn)
  "Return non-nil for a SQL Server connection CONN, including a custom URL."
  (or (eq (clutch-jdbc--conn-driver conn) 'sqlserver)
      (clutch-jdbc--url-prefix-p conn "jdbc:sqlserver:")))

(defun clutch-jdbc--mongodb-conn-p (conn)
  "Return non-nil when CONN is any MongoDB JDBC connection."
  (clutch-jdbc--mongodb-driver-p
   (clutch-jdbc--conn-driver conn)
   (clutch-jdbc-conn-params conn)))

(defun clutch-jdbc--metadata-table-comments-supported-p (conn)
  "Return non-nil when CONN can use JDBC metadata table remarks."
  (not (or (clutch-jdbc--oracle-conn-p conn)
           (clutch-jdbc--clickhouse-conn-p conn))))

(defun clutch-jdbc--metadata-conn-for-scope (conn schema &optional catalog)
  "Return a JDBC metadata view of CONN scoped to SCHEMA and CATALOG."
  (if (and (or (not schema)
               (equal schema (clutch-jdbc--conn-schema conn)))
           (or (not catalog)
               (equal catalog (clutch-jdbc--conn-catalog conn))))
      conn
    (let ((metadata-conn (copy-clutch-jdbc-conn conn)))
      (let ((params (copy-sequence (clutch-jdbc-conn-params conn))))
        (when schema
          (setq params (plist-put params :schema schema)))
        (when catalog
          (setq params (plist-put params :catalog catalog)))
        (setf (clutch-jdbc-conn-params metadata-conn) params))
      metadata-conn)))

(defun clutch-jdbc--table-entry-names (entries)
  "Return table names from ENTRIES visible as table-like objects."
  (mapcar (lambda (entry) (plist-get entry :name))
          (seq-filter (lambda (entry) (clutch-jdbc--entry-type= entry "TABLE"))
                      entries)))

(defun clutch-jdbc--clickhouse-simple-identifier-p (name)
  "Return non-nil when NAME is a bare ClickHouse identifier."
  (and (stringp name)
       (string-match-p "\\`[A-Za-z_][A-Za-z0-9_]*\\'" name)))

(defun clutch-jdbc--clickhouse-escape-identifier (name)
  "Escape ClickHouse identifier NAME.
Leave simple identifiers bare so generated SQL matches common ClickHouse usage;
fall back to backticks when quoting is required."
  (if (clutch-jdbc--clickhouse-simple-identifier-p name)
      name
    (format "`%s`" (replace-regexp-in-string "`" "``" name))))

(defun clutch-jdbc--url-metadata (url)
  "Return endpoint metadata parsed from JDBC URL, or nil.
Supports common `jdbc:subprotocol://host[:port]/database' URLs."
  (when (and url
             (string-match
              "\\`\\(?:jdbc:\\)?[^:]+://\\([^/:;?]+\\)\\(?::\\([0-9]+\\)\\)?/\\([^/?;]+\\)"
              url))
    (list :host (match-string 1 url)
          :port (when-let* ((port (match-string 2 url)))
                  (string-to-number port))
          :database (match-string 3 url))))

(defconst clutch-jdbc--oracle-system-schemas
  '("SYS" "SYSTEM" "XDB" "MDSYS" "CTXSYS" "LBACSYS" "OLAPSYS"
    "WMSYS" "DBSNMP" "APPQOSSYS" "AUDSYS" "DVSYS"
    "GSMADMIN_INTERNAL" "OJVMSYS" "OUTLN")
  "Oracle schemas hidden from interactive schema switching by default.")

(cl-defmethod clutch-db-manual-commit-p ((conn clutch-jdbc-conn))
  "Return non-nil for JDBC CONN with auto-commit disabled."
  (let ((params (clutch-jdbc-conn-params conn)))
    (and (clutch-jdbc--manual-commit-capable-p
          (clutch-jdbc--conn-driver conn) params)
         (clutch-jdbc--manual-commit-mode
          (clutch-jdbc--conn-driver conn) params))))

(cl-defmethod clutch-db-manual-commit-supported-p ((conn clutch-jdbc-conn))
  "Return non-nil for JDBC CONN runtime auto-commit toggling."
  (let ((params (clutch-jdbc-conn-params conn)))
    (clutch-jdbc--manual-commit-capable-p
     (clutch-jdbc--conn-driver conn) params)))

(cl-defmethod clutch-db-commit ((conn clutch-jdbc-conn))
  "Commit the current transaction on JDBC CONN."
  (unless (clutch-db-manual-commit-supported-p conn)
    (user-error "Manual commit is not supported by this connection"))
  (clutch-jdbc--rpc conn "commit"
                    `((conn-id . ,(clutch-jdbc-conn-conn-id conn)))))

(cl-defmethod clutch-db-rollback ((conn clutch-jdbc-conn))
  "Roll back the current transaction on JDBC CONN."
  (unless (clutch-db-manual-commit-supported-p conn)
    (user-error "Manual commit is not supported by this connection"))
  (clutch-jdbc--rpc conn "rollback"
                    `((conn-id . ,(clutch-jdbc-conn-conn-id conn)))))

(defun clutch-jdbc--set-auto-commit-rpc (conn auto-commit)
  "Set JDBC CONN's remote auto-commit state to AUTO-COMMIT.
Unlike `clutch-db-set-auto-commit', this internal primitive does not change the
user-selected transaction mode stored in CONN."
  (clutch-jdbc--rpc conn "set-auto-commit"
                    `((conn-id    . ,(clutch-jdbc-conn-conn-id conn))
                      (auto-commit . ,(if auto-commit
                                          t
                                        clutch-jdbc--json-false)))))

(cl-defmethod clutch-db-set-auto-commit ((conn clutch-jdbc-conn) auto-commit)
  "Set auto-commit mode on JDBC CONN.
AUTO-COMMIT non-nil enables auto-commit (disables manual-commit); nil
enables manual-commit.  When switching to auto-commit, the JDBC driver
commits any pending transaction per the JDBC specification."
  (unless (clutch-db-manual-commit-supported-p conn)
    (user-error "Manual commit is not supported by this connection"))
  (clutch-jdbc--set-auto-commit-rpc conn auto-commit)
  (setf (clutch-jdbc-conn-params conn)
        (plist-put (clutch-jdbc-conn-params conn) :manual-commit (not auto-commit))))

(cl-defmethod clutch-db-call-with-atomic-batch
  ((conn clutch-jdbc-conn) function)
  "Call FUNCTION atomically in the selected JDBC transaction mode on CONN."
  (unless (clutch-db-manual-commit-supported-p conn)
    (user-error "Atomic mutation submission is not supported by this connection"))
  (if (clutch-db-manual-commit-p conn)
      (let (savepoint-id)
        (clutch-db--call-with-savepoint-boundary
         (lambda ()
           (setq savepoint-id
                 (plist-get
                  (clutch-jdbc--rpc
                   conn "create-savepoint"
                   `((conn-id . ,(clutch-jdbc-conn-conn-id conn))))
                  :savepoint-id)))
         function
         (lambda ()
           (clutch-jdbc--rpc
            conn "release-savepoint"
            `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
              (savepoint-id . ,savepoint-id))))
         (lambda ()
           (clutch-jdbc--rpc
            conn "rollback-savepoint"
            `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
              (savepoint-id . ,savepoint-id))))))
    (clutch-jdbc--set-auto-commit-rpc conn nil)
    (let (outcome)
      (unwind-protect
          (clutch-db--call-with-transaction-boundary
           #'ignore
           function
           (lambda ()
             (clutch-db-commit conn)
             (setq outcome 'committed))
           (lambda ()
             (clutch-db-rollback conn)
             (setq outcome 'rolled-back)))
        (if outcome
            (condition-case restore-error
                (clutch-jdbc--set-auto-commit-rpc conn t)
              ((error quit)
               (setf (clutch-jdbc-conn-params conn)
                     (plist-put (clutch-jdbc-conn-params conn)
                                :manual-commit t))
               (signal
                'clutch-db-session-restore-error
                (list
                 (format "Mutation batch was %s, but restoring auto-commit failed: %s"
                         (if (eq outcome 'committed) "committed" "rolled back")
                         (error-message-string restore-error))
                 :outcome outcome))))
          ;; An unknown transaction outcome leaves the remote session in
          ;; Manual mode until the user explicitly recovers it.
          (setf (clutch-jdbc-conn-params conn)
                (plist-put (clutch-jdbc-conn-params conn)
                           :manual-commit t)))))))

(cl-defmethod clutch-db-schema-transaction-effect ((conn clutch-jdbc-conn) sql)
  "Return schema SQL transaction effect for JDBC CONN.
Oracle DDL commits the transaction, though ALTER SESSION and ALTER
SYSTEM do not; other JDBC drivers keep the default unknown effect."
  (when (and (clutch-jdbc--oracle-conn-p conn)
             (not (let ((case-fold-search t))
                    (string-match-p
                     "\\`ALTER[ \t\n\r\f]+\\(?:SESSION\\|SYSTEM\\)\\(?:[^[:alnum:]_$#]\\|\\'\\)"
                     (clutch-db-sql-strip-leading-comments sql)))))
    'clear))

(cl-defmethod clutch-db-eager-schema-refresh-p ((conn clutch-jdbc-conn))
  "Return non-nil when CONN should refresh schema eagerly.
Oracle JDBC schema enumeration is too slow to block connect."
  (not (clutch-jdbc--oracle-conn-p conn)))

(cl-defmethod clutch-db-object-name-search-p ((conn clutch-jdbc-conn))
  "Return non-nil when CONN is Oracle, which lists its schema too slowly.
Its search-tables covers the same tables, views and synonyms as get-tables,
so an object name is matched by prefix search instead."
  (clutch-jdbc--oracle-conn-p conn))

(cl-defmethod clutch-db-completion-sync-columns-p ((conn clutch-jdbc-conn))
  "Return non-nil when CONN may load a complete column list."
  (not (clutch-jdbc--oracle-conn-p conn)))

;;;; Query methods

(defun clutch-jdbc--effective-fetch-size ()
  "Return the validated JDBC fetch batch size."
  (unless (and (integerp clutch-jdbc-fetch-size)
               (<= 1 clutch-jdbc-fetch-size clutch-jdbc--max-fetch-size))
    (user-error "JDBC fetch size must be between 1 and %d"
                clutch-jdbc--max-fetch-size))
  clutch-jdbc-fetch-size)

(defun clutch-jdbc--fetch-params (conn cursor-id)
  "Build fetch parameters for CURSOR-ID on CONN with a bounded timeout."
  `((cursor-id . ,cursor-id)
    (fetch-size . ,(clutch-jdbc--effective-fetch-size))
    (query-timeout-seconds . ,(clutch-jdbc--conn-query-timeout conn))))

(defun clutch-jdbc--fetch-all (conn cursor-id)
  "Fetch all remaining rows for CURSOR-ID on CONN, returning a flat list."
  (let ((params (clutch-jdbc--fetch-params conn cursor-id))
        batches done)
    (unwind-protect
        (while (not done)
          (let ((result (clutch-jdbc--rpc-on-conn conn "fetch" params)))
            (push (plist-get result :rows) batches)
            (setq done (eq t (plist-get result :done)))))
      (when (and (not done) cursor-id (clutch-db-live-p conn))
        (ignore-errors
          (clutch-jdbc--send "close-cursor" `((cursor-id . ,cursor-id))))))
    (apply #'nconc (nreverse batches))))

(defun clutch-jdbc--collect-cursor-async (conn first send outcome &optional consume)
  "Collect FIRST and later cursor batches on CONN, then call OUTCOME.
SEND submits fetch parameters and calls its reply with (PAGE ERROR).
With CONSUME, pass it each batch instead of retaining rows.  If it
returns \='stop, release the cursor without requesting another batch."
  (let (batches cursor)
    (cl-labels
        ((receive (page error)
           (let ((done (eq t (plist-get page :done))) stopped)
             (unless error
               (setq cursor (unless done (plist-get page :cursor-id)))
               (condition-case err
                   (progn
                     (if consume
                         (setq stopped (eq (funcall consume (plist-get page :rows)) 'stop))
                       (push (plist-get page :rows) batches))
                     (unless (or done stopped)
                       (funcall send (clutch-jdbc--fetch-params conn cursor) #'receive)))
                 (clutch-db-error (setq error err))
                 ((error quit)
                  (setq error (list 'clutch-db-error (error-message-string err))))))
             (when (or done stopped error)
               (when (and cursor (clutch-db-live-p conn))
                 (ignore-errors
                   (clutch-jdbc--send "close-cursor" `((cursor-id . ,cursor)))))
               (funcall outcome (unless error (apply #'nconc (nreverse batches))) error)))))
      (receive first nil))))

(defun clutch-jdbc--collect-table-entries (conn result)
  "Return table entry plists from get-tables RESULT on CONN.
The agent returns cursor-style :rows batches."
  (mapcar
   #'clutch-jdbc--table-entry-from-row
   (let* ((first-rows (plist-get result :rows))
          (cursor-id  (plist-get result :cursor-id)))
     (if (eq t (plist-get result :done))
         first-rows
       (nconc first-rows (clutch-jdbc--fetch-all conn cursor-id))))))

(defun clutch-jdbc--entry-type= (entry type)
  "Return non-nil when ENTRY has TYPE, case-insensitively."
  (string-equal (upcase (or (plist-get entry :type) ""))
                (upcase type)))

(defun clutch-jdbc--table-entry-from-row (row)
  "Convert a get-tables ROW into a table entry plist."
  (pcase-let ((`(,name ,type ,schema ,src-schema . ,rest) row))
    (let ((entry (list :name name
                       :type type
                       :schema schema
                       :source-schema (or src-schema schema))))
      (if rest
          (append entry (list :comment (car rest)))
        entry))))

(defun clutch-jdbc--table-comment-from-entries (table entries &optional schema)
  "Return TABLE's unambiguous comment from JDBC ENTRIES in SCHEMA."
  (let ((matches
         (cl-loop for entry in entries
                  when (and (string= (downcase table)
                                     (downcase (or (plist-get entry :name) "")))
                            (or (not schema)
                                (string= (downcase schema)
                                         (downcase (or (plist-get entry :schema)
                                                       "")))))
                  collect entry)))
    (when (= (length matches) 1)
      (plist-get (car matches) :comment))))

(defun clutch-jdbc--type-category (jdbc-type-name)
  "Map JDBC-TYPE-NAME to a `clutch-db' type-category symbol."
  (let ((t-upper (upcase (or jdbc-type-name ""))))
    (cond
     ((string-match-p "\\`INTERVAL\\b\\|POINT\\b" t-upper)      'text)
     ((string-match-p "INT\\|NUMBER\\|NUMERIC\\|DECIMAL\\|FLOAT\\|DOUBLE\\|REAL" t-upper) 'numeric)
     ((string-match-p "BOOL" t-upper)                           'text)
     ((string-match-p "JSON\\|DOCUMENT\\|ARRAY" t-upper)        'json)
     ((string-match-p "BLOB\\|BINARY\\|VARBINARY\\|BYTEA\\|RAW\\|IMAGE\\|BINDATA" t-upper) 'blob)
     ((string-match-p "TIMESTAMP\\|DATETIME" t-upper)           'datetime)
     ((string-match-p "DATE" t-upper)                           'date)
     ((string-match-p "\\`TIME\\(?:TZ\\|\\b\\)" t-upper)        'time)
     (t                                                         'text))))

(defun clutch-jdbc--make-columns (col-names col-types)
  "Build clutch-db column plists from agent COL-NAMES and COL-TYPES lists."
  (cl-mapcar (lambda (name type)
               (list :name name
                     :backend-type type
                     :type-category (clutch-jdbc--type-category type)))
             col-names col-types))

(defun clutch-jdbc--normalize-props (props)
  "Return PROPS as an alist with string keys, suitable for JSON encoding.
Accepts either an alist ((\"key\" . val) ...) or a plist (:key val ...)."
  (when props
    (if (consp (car props))
        props
      (cl-loop for (k v) on props by #'cddr
               collect (cons (substring (symbol-name k) 1) v)))))

(defun clutch-jdbc--normalize-json-false (value)
  "Return VALUE with JDBC JSON false sentinels replaced by `:false'.
Recurses into lists and vectors so nested JSON cell values are normalized."
  (cond
   ((eq value clutch-jdbc--json-false) :false)
   ((consp value)
    (mapcar #'clutch-jdbc--normalize-json-false value))
   ((vectorp value)
    (vconcat (mapcar #'clutch-jdbc--normalize-json-false value)))
   (t value)))

(defun clutch-jdbc--normalize-row (row)
  "Convert JDBC-specific value representations in ROW to generic forms.
Complete text is retained as a string.  A BLOB byte prefix or truncated
CLOB text is an explicit preview.  JDBC false sentinels become `:false'."
  (mapcar (lambda (val)
            (clutch-jdbc--normalize-json-false
             (cond
              ((and (listp val)
                    (equal (plist-get val :__type) "blob"))
               (let* ((text (plist-get val :text))
                      (base64 (plist-get val :preview-base64))
                      (preview (make-clutch-db-value-preview
                                :type 'blob :length (plist-get val :length)
                                :text "" :bytes (and base64 (base64-decode-string base64)))))
                 (if text
                     (propertize text
                                 'clutch-jdbc-blob-encoding (plist-get val :encoding)
                                 'clutch-blob-preview (and base64 preview))
                   preview)))
              ((and (listp val)
                    (equal (plist-get val :__type) "clob"))
               (let ((preview (or (plist-get val :preview) ""))
                     (length (plist-get val :length)))
                 ;; JDBC lengths count UTF-16 units, not Emacs characters.
                 (if (equal length (cl-loop for char across preview
                                            sum (if (> char #xffff) 2 1)))
                     preview
                   (make-clutch-db-value-preview
                    :type 'clob :length length :text preview))))
              (t val))))
          row))

(defun clutch-jdbc--normalize-column-details (columns)
  "Return JDBC COLUMNS with exact types on the generic :backend-type key."
  (mapcar
   (lambda (column)
     (let ((normalized (copy-sequence column)))
       (when-let* ((type (plist-get normalized :type)))
         (setq normalized (plist-put normalized :backend-type type)))
       normalized))
   columns))

(defun clutch-jdbc--json-bool (value)
  "Normalize VALUE decoded from JSON into an Elisp boolean."
  (and value (not (eq value clutch-jdbc--json-false))))

(defun clutch-jdbc--normalize-object-entry (entry)
  "Normalize agent ENTRY field names for the generic clutch object schema."
  (let ((normalized (copy-sequence entry)))
    (when-let* ((table (plist-get normalized :table)))
      (setq normalized (plist-put normalized :target-table table)))
    (when (plist-member normalized :unique)
      (setq normalized
            (plist-put normalized :unique
                       (clutch-jdbc--json-bool (plist-get normalized :unique)))))
    normalized))

(defun clutch-jdbc--object-category-spec (category)
  "Return JDBC object RPC spec plist for CATEGORY, or nil."
  (alist-get category clutch-jdbc--object-category-specs))

(defun clutch-jdbc--rpc-result (conn result)
  "Convert JDBC RPC RESULT for CONN to a `clutch-db-result'.
Its messages are the statement's driver warnings, which agents before
the `messages' field do not report."
  (if (equal (plist-get result :type) "dml")
      (make-clutch-db-result
       :connection conn
       :affected-rows (plist-get result :affected-rows)
       :messages (plist-get result :messages))
    (let* ((first-rows (plist-get result :rows))
           (cursor-id (plist-get result :cursor-id))
           (done (eq t (plist-get result :done)))
           (preview (and (not done) (clutch-jdbc--cassandra-conn-p conn)))
           (all-rows (cond
                      (done first-rows)
                      (preview (butlast first-rows))
                      (t (nconc first-rows
                                (clutch-jdbc--fetch-all conn cursor-id))))))
      ;; Cassandra result grids show one bounded batch.  Schedule cursor
      ;; release before returning the grid without waiting on the driver.
      (when preview
        (clutch-jdbc--rpc-async
         "close-cursor" `((cursor-id . ,cursor-id)) #'ignore
         (lambda (err) (message "Could not close Cassandra cursor: %s" err))
         nil conn))
      (make-clutch-db-result
       :connection conn
       :columns (clutch-jdbc--make-columns
                 (plist-get result :columns)
                 (plist-get result :col-types))
       :rows (mapcar #'clutch-jdbc--normalize-row all-rows)
       :messages (if preview
                     (cons (format "Showing the first %d rows. More rows are available"
                                   (length all-rows))
                           (plist-get result :messages))
                   (plist-get result :messages))))))

(defun clutch-jdbc--cassandra-preview-cql (cql size)
  "Cap an unbounded SELECT in CQL at SIZE rows."
  (let ((dialect '(:cql t)))
    (if (not (equal "SELECT" (clutch-db-sql-leading-keyword cql dialect)))
        cql
      (let* ((candidates (clutch-db-sql-code-match-positions
                          cql 0 nil ";\\|\\_<\\(?:LIMIT\\|PER\\|ALLOW\\)\\_>"))
             per-partition-limit
             (boundary
              (clutch-db-sql-scan-code
               cql 0 nil
               (lambda (pos ch depth)
                 (when (zerop depth)
                   (pcase (upcase ch)
                     (?P
                      (let* ((partition (clutch-db-sql--skip-blank
                                         cql (gethash pos candidates) dialect))
                             (end (clutch-db-sql--token-end cql partition)))
                        (when (and end (eq t (compare-strings
                                              cql partition end "PARTITION" 0 nil t)))
                          (setq per-partition-limit
                                (clutch-db-sql--skip-blank cql end dialect))))
                      nil)
                     (?L (unless (eql pos per-partition-limit) 'limited))
                     ((or ?A ?\;) pos))))
               dialect candidates)))
        (if (eq boundary 'limited)
            cql
          (let ((end (or boundary (length cql))))
            (concat (substring cql 0 end) (format "\nLIMIT %d" size)
                    (when boundary (concat " " (substring cql end))))))))))

(defun clutch-jdbc--execute-params (conn payload &optional async)
  "Return agent parameters that run PAYLOAD on CONN.
ASYNC non-nil marks a request that nothing waits for."
  (let ((size (clutch-jdbc--effective-fetch-size)))
    (when (clutch-jdbc--cassandra-conn-p conn)
      (let ((cql (alist-get 'sql payload)))
        (when (equal "USE" (clutch-db-sql-leading-keyword cql '(:cql t)))
          (signal 'clutch-db-error
                  '("Select the Cassandra keyspace in the JDBC URL or qualify the table name")))
        (setq size (min (1+ size) clutch-jdbc--max-fetch-size)
              payload (copy-alist payload))
        ;; The driver materializes the server result before JDBC next().
        (setf (alist-get 'sql payload) (clutch-jdbc--cassandra-preview-cql cql size))))
    (append `((conn-id . ,(clutch-jdbc-conn-conn-id conn)))
            payload
            `((fetch-size . ,size)
              (query-timeout-seconds
               . ,(clutch-jdbc--conn-query-timeout conn async))))))

(defun clutch-jdbc--execute-rpc (conn op payload)
  "Execute JDBC RPC OP with PAYLOAD on CONN and return a database result."
  (setf (clutch-jdbc-conn-busy conn) t)
  (unwind-protect
      (clutch-jdbc--rpc-result
       conn
       (clutch-jdbc--rpc-on-conn
        conn op (clutch-jdbc--execute-params conn payload)))
    (clutch-jdbc--finish-execution conn payload)))

(defun clutch-jdbc--send-foreground (conn op params outcome)
  "Send OP with PARAMS on CONN and pass its (RESULT ERROR) to OUTCOME.
Only fetch requests have a client deadline.  Return the active request id."
  (clutch-jdbc--require-current-connection conn)
  (let* ((id (clutch-jdbc--send op params))
         (fetch (equal op "fetch"))
         (timer
          (when fetch
            (run-at-time
             (clutch-jdbc--conn-rpc-timeout conn) nil
             (lambda ()
               (remhash id clutch-jdbc--async-callbacks)
               (ignore-errors (clutch-jdbc--release-stuck-connection conn))
               (funcall outcome nil
                        '(clutch-db-error "Connection lost — reconnect with C-c C-e")))))))
    (setf (clutch-jdbc-conn-busy conn) (if fetch 'fetching t))
    (puthash conn id clutch-jdbc--busy-request-ids)
    (puthash
     id
     (list :conn conn :timer timer
           :handler
           (lambda (response)
             (pcase-let ((`(,result . ,error)
                          (condition-case err
                              (cons
                               (cond
                                ((eq (clutch-jdbc-conn-busy conn) 'fetch-interrupted)
                                 (signal 'clutch-db-error
                                         '("Query interrupted while fetching its rows")))
                                ((and response (or (not fetch) (clutch-db-live-p conn)))
                                 (clutch-jdbc--response-result-or-signal conn op response))
                                (t
                                 (signal 'clutch-db-error
                                         (list
                                          (if (clutch-jdbc--agent-live-p)
                                              "JDBC request ended without a response; its outcome is unknown"
                                            (clutch-jdbc--agent-exit-error-message))))))
                               nil)
                            (clutch-db-error (cons nil err))
                            (error (cons nil (list 'clutch-db-error
                                                   (error-message-string err)))))))
               (funcall outcome result error))))
     clutch-jdbc--async-callbacks)
    id))

(defun clutch-jdbc--execute-rpc-async (conn op payload callback &optional emit)
  "Start JDBC RPC OP with PAYLOAD on CONN and pass the outcome to CALLBACK.
CALLBACK receives a database result and nil, or nil and a `clutch-db-error'
condition, exactly once.  The initial request has no client deadline.
Keep CONN busy through any cursor fetches.  For export, call EMIT with
each batch of normalized rows and the column names."
  (setq conn (clutch-jdbc--require-current-connection conn))
  (let (request-id)
    (cl-labels
        ((finish (raw error)
           (let ((result
                  (unless error
                    (condition-case err
                        (clutch-jdbc--rpc-result conn raw)
                      (clutch-db-error (setq error err) nil)
                      (error
                       (setq error (list 'clutch-db-error (error-message-string err)))
                       nil)))))
             (when (eql (gethash conn clutch-jdbc--busy-request-ids) request-id)
               (remhash conn clutch-jdbc--busy-request-ids))
             (unwind-protect (clutch-jdbc--finish-execution conn payload)
               (funcall callback result error))))
         (receive (raw error)
           (if (and (not error)
                    (or (and emit (equal (plist-get raw :type) "query"))
                        (and (plist-get raw :cursor-id)
                             (not (eq t (plist-get raw :done)))
                             (not (clutch-jdbc--cassandra-conn-p conn)))))
               (clutch-jdbc--collect-cursor-async
                conn raw
                (lambda (params outcome)
                  (when (eq (clutch-jdbc-conn-busy conn) 'stopping)
                    (signal 'clutch-db-error '("Query interrupted while fetching its rows")))
                  (setq request-id (clutch-jdbc--send-foreground conn "fetch" params outcome)))
                (lambda (rows error)
                  (finish (plist-put (plist-put raw :rows rows) :done t) error))
                (when emit
                  (lambda (rows)
                    (funcall emit (mapcar #'clutch-jdbc--normalize-row rows)
                             (plist-get raw :columns)))))
             (finish raw error))))
      (setq request-id
            (clutch-jdbc--send-foreground
             conn op (clutch-jdbc--execute-params conn payload t) #'receive))))
  nil)

(defun clutch-jdbc--read-sqlserver-catalog (conn)
  "Record the database of SQL Server CONN when the agent cannot report it."
  (let (catalog)
    (unwind-protect
        (setq catalog
              (caar (plist-get (clutch-jdbc--rpc-on-conn
                                conn "execute" (clutch-jdbc--execute-params
                                                conn '((sql . "SELECT DB_NAME()"))))
                               :rows)))
      (setf (clutch-jdbc-conn-params conn)
            (plist-put (clutch-jdbc-conn-params conn) :catalog catalog)))))

(defun clutch-jdbc--finish-execution (conn payload)
  "Release CONN after executing PAYLOAD and updating its database.
Older SQL Server agents need a readback after a possible USE.  NOEXEC
can suppress that readback; retry after the next foreground statement."
  (unwind-protect
      (let ((case-fold-search t))
        (when (and (not (clutch-jdbc-conn-reports-catalog conn))
                   (clutch-jdbc--sqlserver-conn-p conn)
                   ;; The abandoned request still owns its id until C-g cancels it.
                   (not (gethash conn clutch-jdbc--busy-request-ids))
                   (or (not (clutch-jdbc--conn-catalog conn))
                       (string-match-p "\\bUSE\\b" (alist-get 'sql payload)))
                   (clutch-db-live-p conn))
          (condition-case err
              (clutch-jdbc--read-sqlserver-catalog conn)
            (clutch-db-error (message "Could not verify the current database: %s"
                                      (clutch-db--error-message err))))))
    (setf (clutch-jdbc-conn-busy conn) nil)))

(defun clutch-jdbc--namespace-statement-p (conn sql)
  "Return non-nil when SQL may move JDBC CONN into another schema.
The server reports the effective namespace after these statements."
  (pcase (clutch-db-sql-leading-keyword sql)
    ("ALTER" (clutch-jdbc--oracle-conn-p conn))
    ((or "USE" "SET" "RESET") (clutch-jdbc--duckdb-conn-p conn))))

(defun clutch-jdbc--follow-schema (conn sql)
  "Follow JDBC CONN into the schema SQL may have set.
DuckDB is asked for its namespace, which records it.  Oracle's ALTER
SESSION moves only the session it runs on, so the others are moved too.
Failing to follow is only reported: SQL has run, and its outcome must
still arrive."
  (when (clutch-jdbc--namespace-statement-p conn sql)
    (condition-case err
        (if (clutch-jdbc--duckdb-conn-p conn)
            (clutch-jdbc--refresh-duckdb-namespace conn)
          (let ((schema (caar (clutch-db-result-rows
                               (clutch-db-query
                                conn
                                "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM DUAL")))))
            (unless (equal schema (clutch-jdbc--conn-schema conn))
              (clutch-jdbc--use-oracle-schema conn schema))))
      (clutch-db-error
       (message "Could not follow the current schema: %s" (cadr err))))))

(cl-defmethod clutch-db-query-result-context ((conn clutch-jdbc-conn) sql)
  "Return read-only result context for SQL on Cassandra CONN."
  (when (clutch-jdbc--cassandra-conn-p conn)
    (list :row-identity-prep (list :sql sql) :server-pageable nil)))

(cl-defmethod clutch-db-query ((conn clutch-jdbc-conn) sql)
  "Execute SQL on JDBC CONN and return a `clutch-db-result'."
  (prog1 (clutch-jdbc--execute-rpc conn "execute" `((sql . ,sql)))
    (clutch-jdbc--follow-schema conn sql)))

(cl-defmethod clutch-db--stream-export-rows ((conn clutch-jdbc-conn) sql emit callback)
  "Execute SQL once on CONN and pass its cursor batches to the file writer."
  (unless (clutch-jdbc--cassandra-conn-p conn)
    (clutch-jdbc--execute-rpc-async conn "execute" `((sql . ,sql)) callback emit)
    t))

(cl-defmethod clutch-db-query-async ((conn clutch-jdbc-conn) sql callback)
  "Start SQL on JDBC CONN and pass the outcome to CALLBACK."
  (clutch-jdbc--execute-rpc-async
   conn "execute" `((sql . ,sql))
   (lambda (result error)
     ;; SQL has run: its outcome reaches CALLBACK however following ends.
     (unwind-protect
         (unless error
           (clutch-jdbc--follow-schema conn sql))
       (funcall callback result error))))
  t)

(defconst clutch-jdbc--binary-param-type-names
  '("BLOB" "TINYBLOB" "MEDIUMBLOB" "LONGBLOB" "BINARY LARGE OBJECT"
    "RAW" "LONG RAW" "BINARY" "VARBINARY" "LONGVARBINARY"
    "BINARY VARYING" "IMAGE" "BINDATA" "BYTEA")
  "Exact JDBC type names supported by the binary parameter protocol.")

(defun clutch-jdbc--binary-param-p (param)
  "Return non-nil when PARAM carries a JDBC binary backend type."
  (when-let* ((type (clutch-db-param-type param))
              ((stringp type)))
    (and (member (upcase (string-trim type))
                 clutch-jdbc--binary-param-type-names)
         t)))

(defun clutch-jdbc--blob-value-coding-system (value)
  "Return the coding system for text BLOB VALUE."
  (let* ((encoding (and (> (length value) 0)
                        (get-text-property
                         0 'clutch-jdbc-blob-encoding value)))
         (coding (and encoding (coding-system-from-name encoding))))
    (when (and encoding (not coding))
      (user-error "Unsupported JDBC BLOB encoding: %s" encoding))
    (or coding 'utf-8)))

(defun clutch-jdbc--binary-param-bytes (value)
  "Return VALUE as an unibyte string for JDBC binary parameter transport."
  (cond
   ((stringp value)
    (if (multibyte-string-p value)
        (encode-coding-string
         value (clutch-jdbc--blob-value-coding-system value))
      value))
   ((vectorp value)
    (condition-case nil
        (apply #'unibyte-string (append value nil))
      (error
       (user-error "JDBC binary vector values must contain bytes 0..255"))))
   (t
    (user-error "JDBC binary parameters require text, bytes, or NULL"))))

(defun clutch-jdbc--wire-param (param)
  "Return PARAM encoded for the JDBC agent prepared-value protocol."
  (let ((value (clutch-db-param-value param)))
    (cond
     ((clutch-jdbc--binary-param-p param)
      `((__clutch_jdbc_param . "binary")
        (jdbc-type . ,(clutch-db-param-type param))
        (base64 . ,(and value
                        (base64-encode-string
                         (clutch-jdbc--binary-param-bytes value) t)))))
     ((eq value :false)
      clutch-jdbc--json-false)
     (t value))))

(cl-defmethod clutch-db-execute-params ((conn clutch-jdbc-conn) sql params)
  "Execute SQL with positional PARAMS on CONN through JDBC prepared binding."
  (clutch-jdbc--execute-rpc
   conn "execute-params"
   `((sql . ,sql)
     (values . ,(vconcat (mapcar #'clutch-jdbc--wire-param params))))))

(cl-defmethod clutch-db-interrupt-query ((conn clutch-jdbc-conn))
  "Interrupt the active JDBC request on CONN.
Retire the connection if a foreground fetch is in progress."
  (let ((request-id (gethash conn clutch-jdbc--busy-request-ids)))
    (cond
     ((eq (clutch-jdbc-conn-busy conn) 'fetching)
      (setf (clutch-jdbc-conn-busy conn) 'fetch-interrupted)
      (clutch-jdbc--release-stuck-connection conn)
      t)
     ((not request-id)
      (when (and (clutch-jdbc-conn-busy conn) (clutch-db-live-p conn))
        (setf (clutch-jdbc-conn-busy conn) 'stopping)
        t))
     (t
      (clutch-jdbc--require-current-connection conn)
      ;; A foreground asynchronous request still reports the server's verdict;
      ;; a synchronous one was abandoned by the quit, so nothing waits for its
      ;; reply.
      (unless (plist-get (gethash request-id clutch-jdbc--async-callbacks)
                         :handler)
        (remhash conn clutch-jdbc--busy-request-ids))
      (let* ((id (clutch-jdbc--send
                  "cancel" `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                             (request-id . ,request-id))))
             (response (clutch-jdbc--recv-response-nonfatal
                        id clutch-jdbc-cancel-timeout-seconds)))
        (when (eq t (plist-get response :ok))
          (let ((result (plist-get response :result)))
            (and (eq t (plist-get result :cancelled))
                 (eql request-id (plist-get result :request-id))))))))))

(defun clutch-jdbc--build-oracle-paged-sql (conn base offset page-size order-by)
  "Build Oracle ROWNUM-based pagination SQL for CONN.
BASE is the unpaginated SQL, OFFSET is the zero-based row offset,
PAGE-SIZE bounds each page, and ORDER-BY is an optional sort pair.
Compatible with all Oracle versions (9i+).  Page N (OFFSET>0) adds
an rn column as a side effect."
  (let ((inner (if order-by
                   (format "%s ORDER BY %s %s" base
                           (clutch-db-escape-identifier conn (car order-by))
                           (cdr order-by))
                 base)))
    (if (= offset 0)
        (format "SELECT * FROM (%s) WHERE ROWNUM <= %d" inner page-size)
      (format "SELECT * FROM (SELECT t.*, ROWNUM rn FROM (%s) t WHERE ROWNUM <= %d) WHERE rn > %d"
              inner (+ offset page-size) offset))))

(cl-defmethod clutch-db-paged-sql-requires-unique-labels-p ((conn clutch-jdbc-conn))
  "Return non-nil for Oracle JDBC CONN, whose ROWNUM wrapper rejects duplicates."
  (clutch-jdbc--oracle-conn-p conn))

(cl-defmethod clutch-db-paged-sql-ambiguous-column-error-p ((conn clutch-jdbc-conn) error)
  "Return non-nil when ERROR on Oracle JDBC CONN is ORA-00918."
  (when (clutch-jdbc--oracle-conn-p conn)
    (let* ((details (nth 2 error))
           (diag (plist-get details :diag)))
      (or (eql (plist-get diag :vendor-code) 918)
          (string-match-p "\\bORA-00918\\b" (clutch-db--error-message error))))))

(cl-defmethod clutch-db-connection-sql-dialect ((conn clutch-jdbc-conn))
  "Return SQL dialect rules for JDBC CONN.
MySQL-family JDBC sessions do not expose live NO_BACKSLASH_ESCAPES flags."
  (if (clutch-jdbc--mysql-family-conn-p conn)
      '(:backslash-escapes t :backslash-escapes-optional t :hash-comments t)
    (cl-call-next-method)))

(cl-defmethod clutch-db-build-paged-sql ((conn clutch-jdbc-conn) base-sql
                                         page-num page-size
                                         &optional order-by page-offset)
  "Build a paginated SQL query for JDBC CONN from BASE-SQL.
PAGE-NUM is zero-based, and PAGE-SIZE limits each page.  Oracle uses
ROWNUM subquery syntax compatible with all Oracle versions.  ORDER-BY
controls the optional sort clause.  PAGE-OFFSET overrides PAGE-NUM
when non-nil.  DuckDB, Redshift, and ClickHouse JDBC use LIMIT/OFFSET.
Other databases use SQL:2011 OFFSET/FETCH (Oracle 12c+, SQL Server
2012+, DB2)."
  (let ((dialect (clutch-db-connection-sql-dialect conn)))
    (cond
     ((clutch-jdbc--limit-offset-conn-p conn)
      ;; Keep this dialect family explicit; generic JDBC covers engines with
      ;; materially different pagination syntax under one transport.
      (cl-call-next-method))
     ((clutch-db-sql-has-top-level-row-limit-p base-sql dialect)
      base-sql)
     (t
      (let* ((trimmed (clutch-db-sql-trim-end base-sql))
             (has-user-order-by
              (clutch-db-sql-find-top-level-clause trimmed "ORDER\\s-+BY" nil dialect))
             (sortable-sql (if order-by
                               (clutch-db-sql-strip-top-level-order-by trimmed dialect)
                             trimmed))
             (offset  (or page-offset (* page-num page-size)))
             (oracle-p (clutch-jdbc--oracle-conn-p conn)))
        (if oracle-p
            (clutch-jdbc--build-oracle-paged-sql conn sortable-sql offset page-size order-by)
          (let ((order-clause (cond
                               (order-by
                                (format " ORDER BY %s %s"
                                        (clutch-db-escape-identifier conn (car order-by))
                                        (cdr order-by)))
                               (has-user-order-by "")
                               (t " ORDER BY (SELECT NULL)"))))
            (format "%s%s OFFSET %d ROWS FETCH NEXT %d ROWS ONLY"
                    sortable-sql order-clause offset page-size))))))))

;;;; SQL dialect methods

(cl-defmethod clutch-db-escape-identifier ((conn clutch-jdbc-conn) name)
  "Escape NAME as a SQL identifier for CONN.
MySQL and MariaDB JDBC URLs use backticks; ClickHouse uses its own rules;
other JDBC databases use ANSI double quotes."
  (cond
   ((clutch-jdbc--clickhouse-conn-p conn)
    (clutch-jdbc--clickhouse-escape-identifier name))
   ((clutch-jdbc--mysql-family-conn-p conn)
    (format "`%s`" (replace-regexp-in-string "`" "``" name)))
   (t
    (format "\"%s\"" (replace-regexp-in-string "\"" "\"\"" name)))))

(cl-defmethod clutch-db-identifier-case ((conn clutch-jdbc-conn))
  "Return how JDBC CONN's database folds unquoted names, or nil.
Oracle, Snowflake and DB2 fold them to upper case.  Cassandra and
PostgreSQL fold them to lower case.  DuckDB ignores ASCII case."
  (cond ((memq (clutch-jdbc--conn-driver conn) '(oracle snowflake db2)) 'upper)
        ((or (clutch-jdbc--cassandra-conn-p conn)
             (clutch-jdbc--url-prefix-p conn "jdbc:postgresql:"))
         'lower)
        ((clutch-jdbc--duckdb-conn-p conn) 'ascii-insensitive)))

(cl-defmethod clutch-db-resolve-column-names ((conn clutch-jdbc-conn) names source-token)
  "Ask SQL Server how NAMES bind on SOURCE-TOKEN in CONN's catalog collation."
  (if (not (clutch-jdbc--sqlserver-conn-p conn))
      (cl-call-next-method)
    ;; Browse mode 2 reports a view's own column names, also through a synonym.
    (let* ((select (clutch-db--column-binding-select conn names source-token))
           (sql (format (concat "SELECT source_column, error_number, error_message "
                                "FROM sys.dm_exec_describe_first_result_set(N%s, NULL, 2) "
                                "WHERE is_hidden = 0 OR error_number IS NOT NULL "
                                "OR error_message IS NOT NULL ORDER BY column_ordinal")
                        (clutch-db-escape-literal conn select)))
           columns)
      (dolist (row (clutch-db-result-rows (clutch-db-query conn sql)))
        (pcase-let ((`(,source-column ,error-number ,error-message) row))
          (let ((msg (and (stringp error-message)
                          (not (string-empty-p (string-trim error-message)))
                          error-message)))
            (when (or msg error-number)
              (signal 'clutch-db-error
                      (list (or msg
                                (format "Could not describe source columns (SQL Server error %s)"
                                        error-number))))))
          (push source-column columns)))
      (clutch-db--column-bindings names (nreverse columns)))))

(cl-defmethod clutch-db-resolve-column-names-async ((conn clutch-jdbc-conn) names source-token callback)
  "Resolve NAMES on SOURCE-TOKEN on CONN's metadata session and call CALLBACK."
  (when (clutch-jdbc-conn-describe-source-columns conn)
    (clutch-jdbc--rpc-async
     "describe-source-columns"
     `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
       ;; USE belongs to the batch being described.  It never runs on the
       ;; metadata session, whose login database may differ from the primary's.
       (projection . ,(concat
                       (when-let* ((catalog (clutch-jdbc--conn-catalog conn)))
                         (format "USE %s; " (clutch-db-escape-identifier conn catalog)))
                       (clutch-db--column-binding-select conn names source-token))))
     (lambda (result) (funcall callback (clutch-db--column-bindings names (plist-get result :columns))))
     (lambda (error-message) (funcall callback nil error-message)) nil conn)))

(defun clutch-jdbc--catalog-folds-p (conn)
  "Return non-nil when CONN's catalog is asked for folded names.
Snowflake and DB2 are asked for names as written, though they fold them:
whether their catalogs need the folded name is not yet verified."
  (not (memq (clutch-jdbc--conn-driver conn) '(snowflake db2))))

(cl-defmethod clutch-db--source-table-name ((conn clutch-jdbc-conn) token)
  "Return the name of the table that SQL table TOKEN names on JDBC CONN.
See `clutch-jdbc--catalog-folds-p'."
  (if (clutch-jdbc--catalog-folds-p conn)
      (cl-call-next-method)
    (clutch-db-sql-table-name token)))

(cl-defmethod clutch-db--source-table-schema ((conn clutch-jdbc-conn) token)
  "Return the schema that SQL table TOKEN names on JDBC CONN, or nil.
See `clutch-jdbc--catalog-folds-p'."
  (if (clutch-jdbc--catalog-folds-p conn)
      (let ((parts (clutch-db-sql--table-raw-parts token)))
        (when (cdr parts)
          (clutch-db-sql-fold-identifier conn (car (last parts 2)))))
    (clutch-db-sql-table-schema token)))

(cl-defmethod clutch-db--source-table-catalog ((_conn clutch-jdbc-conn) token)
  "Return source catalog for JDBC SQL table TOKEN."
  (clutch-db-sql-table-catalog token))

(cl-defmethod clutch-db-derived-table-alias ((conn clutch-jdbc-conn) alias)
  "Return a JDBC derived-table alias clause for ALIAS on CONN.
Oracle does not accept AS before a subquery alias."
  (if (clutch-jdbc--oracle-conn-p conn)
      (replace-regexp-in-string "\\`_+" "" alias)
    (cl-call-next-method)))

(defun clutch-jdbc--oracle-display-identifier (name)
  "Return Oracle DDL display form for identifier NAME.
Leave simple uppercase identifiers unquoted so reconstructed DDL reads
closer to Oracle's native style."
  (let ((case-fold-search nil))
    (if (and (string-match-p "\\`[A-Z][A-Z0-9_$#]*\\'" name)
             (not (clutch-jdbc--oracle-display-keyword-p name)))
        name
      (format "\"%s\"" (replace-regexp-in-string "\"" "\"\"" name)))))

(defvar clutch-jdbc--oracle-display-keyword-cache (make-hash-table :test 'equal)
  "Cache of Oracle identifiers that should remain quoted in display DDL.")

(defun clutch-jdbc--oracle-display-keyword-p (name)
  "Return non-nil when bare NAME would be fontified as Oracle syntax.
Such identifiers should remain quoted in reconstructed Oracle DDL."
  (let ((cached (gethash name clutch-jdbc--oracle-display-keyword-cache 'missing)))
    (if (eq cached 'missing)
        (let ((keywordp
               (with-temp-buffer
                 (sql-mode)
                 (make-local-variable 'sql-product)
                 (sql-set-product 'oracle)
                 (insert name)
                 (font-lock-ensure)
                 (let ((face (get-text-property (point-min) 'face)))
                   (or (eq face 'font-lock-keyword-face)
                       (eq face 'font-lock-builtin-face)
                       (and (listp face)
                            (or (memq 'font-lock-keyword-face face)
                                (memq 'font-lock-builtin-face face))))))))
          (puthash name keywordp clutch-jdbc--oracle-display-keyword-cache)
          keywordp)
      cached)))

(defun clutch-jdbc--mysql-hex-string-literal (value)
  "Encode VALUE as a MySQL UTF-8 expression immune to `sql_mode' escaping."
  (let ((bytes (encode-coding-string value 'utf-8-unix)))
    (format "CONVERT(X'%s' USING utf8mb4)"
            (mapconcat (lambda (byte) (format "%02X" byte)) bytes ""))))

(cl-defmethod clutch-db-escape-literal ((conn clutch-jdbc-conn) value)
  "Escape VALUE as a SQL string literal for CONN.
Quote doubling is accepted by every supported engine.  A backslash is
doubled only where the connection's SQL dialect reads it as an escape,
since doubling the quote alone would leave a trailing backslash escaping
the closing quote there, while elsewhere doubling it would store a
character the user never typed.  For generic MySQL and MariaDB JDBC
connections, values containing backslashes use a UTF-8 hex expression so
the round-trip value is identical with or without `NO_BACKSLASH_ESCAPES'."
  (if (and (clutch-jdbc--mysql-family-conn-p conn)
           (string-search "\\" value))
      (clutch-jdbc--mysql-hex-string-literal value)
    (let ((escaped (replace-regexp-in-string "'" "''" value)))
      (when (plist-get (clutch-db-connection-sql-dialect conn) :backslash-escapes)
        (setq escaped (replace-regexp-in-string "\\\\" "\\\\\\\\" escaped)))
      (format "'%s'" escaped))))

;;;; Schema methods

(defun clutch-jdbc--default-schema (conn)
  "Return a default schema filter for CONN, or nil for no filtering.
Oracle uses the username as schema (uppercased).  Other backends return nil."
  (when (clutch-jdbc--oracle-conn-p conn)
    (when-let* ((user (plist-get (clutch-jdbc-conn-params conn) :user)))
      (upcase user))))

(defun clutch-jdbc--conn-schema (conn)
  "Return the effective schema for CONN: explicit :schema or the Oracle default."
  (or (plist-get (clutch-jdbc-conn-params conn) :schema)
      (if (clutch-jdbc--cassandra-conn-p conn)
          (clutch-db-database conn)
        (clutch-jdbc--default-schema conn))))

(defun clutch-jdbc--conn-catalog (conn)
  "Return the effective catalog for CONN, or nil when unused.
ClickHouse maps its current database to JDBC catalog, not schema."
  (or (plist-get (clutch-jdbc-conn-params conn) :catalog)
      (when (clutch-jdbc--clickhouse-conn-p conn)
        (or (clutch-db-database conn) "default"))))

(defun clutch-jdbc--metadata-scope-params (conn)
  "Return optional JDBC metadata scope params for CONN.
ClickHouse's driver drops rows when a catalog is supplied.
Cassandra filters by keyspace, which its driver reports as a schema."
  (let ((catalog (unless (or (clutch-jdbc--clickhouse-conn-p conn)
                             (clutch-jdbc--cassandra-conn-p conn))
                   (clutch-jdbc--conn-catalog conn)))
        (schema (clutch-jdbc--conn-schema conn)))
    (append (when catalog `((catalog . ,catalog)))
            (when schema `((schema . ,schema))))))

(defun clutch-jdbc--table-metadata-params
    (conn table &optional schema catalog literal-patterns)
  "Return JDBC metadata params for TABLE on CONN.
SCHEMA and CATALOG, when non-nil, qualify TABLE in place of CONN's scope.
LITERAL-PATTERNS escapes table and schema names for get-columns, which
interprets them as LIKE patterns instead of exact names."
  (let ((scope (clutch-jdbc--metadata-scope-params
                (clutch-jdbc--metadata-conn-for-scope conn schema catalog))))
    (when literal-patterns
      (setq table (clutch-jdbc--literal-metadata-pattern conn table))
      (when-let* ((entry (assq 'schema scope)))
        (setcdr entry (clutch-jdbc--literal-metadata-pattern conn (cdr entry)))))
    `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
      (table . ,table)
      ,@scope)))

(defun clutch-jdbc--visible-schemas (conn schemas)
  "Normalize visible SCHEMAS for CONN."
  (let* ((current (clutch-jdbc--conn-schema conn))
         (schemas (delete-dups
                   (seq-filter
                    (lambda (schema)
                      (and (stringp schema)
                           (not (string-empty-p schema))
                           (or (not (clutch-jdbc--oracle-conn-p conn))
                               (not (member-ignore-case schema
                                                        clutch-jdbc--oracle-system-schemas)))))
                    schemas))))
    (sort schemas
          (lambda (a b)
            (cond
             ((and current (string= (downcase a) (downcase current))) t)
             ((and current (string= (downcase b) (downcase current))) nil)
             (t (string-collate-lessp a b)))))))

(defun clutch-jdbc--remember-duckdb-namespace (conn catalog schema path)
  "Store DuckDB CATALOG, SCHEMA and CATALOG's file PATH on CONN.
Return SCHEMA.  PATH is nil for an in-memory catalog."
  (let ((params (copy-sequence (clutch-jdbc-conn-params conn))))
    (setq params (plist-put params :catalog catalog))
    (setq params (plist-put params :schema schema))
    (setq params (plist-put params :catalog-path path))
    (setf (clutch-jdbc-conn-params conn) params))
  schema)

(defun clutch-jdbc--duckdb-url-file (url)
  "Return the database file DuckDB JDBC URL names, or \"\" for none."
  ;; The driver reads properties after the first semicolon.
  (car (split-string (substring url (length "jdbc:duckdb:")) ";")))

(defun clutch-jdbc--duckdb-restorable-p (conn)
  "Return non-nil when DuckDB CONN is in the database file its URL opens.
A reconnect cannot return to an attached database or an in-memory one."
  (let* ((params (clutch-jdbc-conn-params conn))
         (path (plist-get params :catalog-path))
         (file (clutch-jdbc--duckdb-url-file (plist-get params :url))))
    (and path
         (not (string-empty-p file))
         (equal (file-truename path) (file-truename file)))))

(cl-defmethod clutch-db-unreachable-namespace ((conn clutch-jdbc-conn))
  "Return DuckDB CONN's namespace when a new connection cannot return to it.
That is an attached or in-memory database, once CONN has said where it
is; a new connection opens the database the URL names.  A relative
URL file is resolved against the JDBC agent's directory, which Emacs does
not know, so with one only an in-memory database is named.  An
in-memory URL opens no file, so a database with one is attached."
  (let ((params (clutch-jdbc-conn-params conn)))
    (when (and (clutch-jdbc--duckdb-conn-p conn)
               (plist-member params :catalog-path)
               (not (clutch-jdbc--duckdb-restorable-p conn))
               (let ((file (clutch-jdbc--duckdb-url-file (plist-get params :url))))
                 (or (null (plist-get params :catalog-path))
                     (string-empty-p file)
                     (string-prefix-p ":memory:" file)
                     (file-name-absolute-p file))))
      (format "%s.%s" (plist-get params :catalog) (plist-get params :schema)))))

(cl-defmethod clutch-db-list-tables ((conn clutch-jdbc-conn))
  "Return table names for JDBC CONN.
For Oracle, defaults the schema filter to the connected username to avoid
returning tables from SYS/SYSTEM and other visible schemas.  ClickHouse uses
system.tables because its JDBC metadata does not reliably enumerate the
current database."
  (clutch-jdbc--table-entry-names (clutch-db-list-table-entries conn)))

(defun clutch-jdbc--clickhouse-table-entries (conn &optional all-schemas)
  "Return ClickHouse tables on CONN, across databases if ALL-SCHEMAS."
  (let ((sql (concat "SELECT name, engine, database FROM system.tables WHERE "
                     (if all-schemas
                         "database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
                       (format "database = %s" (clutch-db-escape-literal
                                                conn (or (clutch-db-database conn) "default"))))
                     " ORDER BY name, database")))
    (mapcar
     (lambda (row)
       (pcase-let ((`(,name ,engine ,database) row))
         (list :name name
               :type (if (and (stringp engine)
                              (string-match-p "View\\'" engine))
                         "VIEW"
                       "TABLE")
               :schema database
               :source-schema database)))
     (clutch-db-result-rows (clutch-db-query conn sql)))))

(defun clutch-jdbc--oracle-table-entries (conn)
  "Return tables and views across Oracle schemas visible on CONN."
  ;; Ordinary discovery collapses names across owners for completion.
  (mapcar #'clutch-jdbc--table-entry-from-row
          (clutch-db-result-rows
           (clutch-db-query
            conn
            (format "SELECT object_name, object_type, owner, owner AS source_schema
FROM all_objects
WHERE object_type IN ('TABLE', 'VIEW') AND owner NOT IN (%s)
ORDER BY object_name, owner"
                    (mapconcat (lambda (schema) (clutch-db-escape-literal conn schema))
                               clutch-jdbc--oracle-system-schemas ", "))))))

(cl-defmethod clutch-db-list-table-entries ((conn clutch-jdbc-conn) &optional all-schemas)
  "Return JDBC table entries on CONN, across visible schemas if ALL-SCHEMAS."
  (cl-flet ((read-tables (scope)
              (clutch-jdbc--collect-table-entries
               conn
               (clutch-jdbc--rpc conn "get-tables"
                                 `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                                   ,@scope)))))
    (cond
     ((clutch-jdbc--clickhouse-conn-p conn)
      (clutch-jdbc--clickhouse-table-entries conn all-schemas))
     ((and all-schemas (clutch-jdbc--oracle-conn-p conn))
      (clutch-jdbc--oracle-table-entries conn))
     (t
      (let ((scope (clutch-jdbc--metadata-scope-params conn)))
        (read-tables (if all-schemas (assq-delete-all 'schema scope) scope)))))))

(defun clutch-jdbc--literal-metadata-pattern (conn name)
  "Return the literal metadata pattern for NAME on CONN.
Oracle's agent metadata queries use exact names; the SQL Server and DuckDB
JDBC drivers use backslash-escaped LIKE patterns."
  (if (and name
           (or (clutch-jdbc--duckdb-conn-p conn)
               (clutch-jdbc--sqlserver-conn-p conn)))
      (string-replace "%" "\\%"
                      (string-replace "_" "\\_"
                                      (string-replace "\\" "\\\\" name)))
    name))

(defun clutch-jdbc--table-rows-async (conn scope callback errback)
  "Read table rows on CONN using SCOPE, delivering CALLBACK or ERRBACK."
  (clutch-jdbc--rpc-async
   "get-tables"
   `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
     ,@(clutch-jdbc--metadata-scope-params scope))
   (lambda (first)
     (clutch-jdbc--collect-cursor-async
      conn first
      (lambda (params outcome)
        (clutch-jdbc--send-metadata conn (cons "fetch" params) outcome))
      (clutch-db--metadata-outcome
       callback (or errback (lambda (text) (message "%s" text))))))
   errback nil conn))

(cl-defmethod clutch-db-schema-tables-async
    ((conn clutch-jdbc-conn) schema callback &optional errback)
  "Fetch JDBC table names in SCHEMA on CONN asynchronously."
  (clutch-jdbc--table-rows-async
   conn (clutch-jdbc--metadata-conn-for-scope
         conn (clutch-jdbc--literal-metadata-pattern conn schema))
   (lambda (rows) (funcall callback (mapcar #'car rows)))
   errback)
  t)

(cl-defmethod clutch-db-list-schemas ((conn clutch-jdbc-conn))
  "Return visible schema names for JDBC CONN when supported."
  (cond
   ((clutch-jdbc--clickhouse-conn-p conn)
    (sort
     (delete-dups
      (cl-loop for row in (clutch-db-result-rows
                           (clutch-db-query conn "SHOW DATABASES"))
               for database = (car row)
               when (and (stringp database) (not (string-empty-p database)))
               collect database))
     #'string-collate-lessp))
   ((and (clutch-jdbc--duckdb-conn-p conn)
         (not (member (plist-get (clutch-jdbc-conn-params conn) :url)
                      '("jdbc:duckdb:" "jdbc:duckdb::memory:"))))
    ;; DuckDB marks the default `main' schema as internal, so filter by
    ;; catalog instead; `system' and `temp' databases remain hidden.
    (cl-loop
     for row in
     (clutch-db-result-rows
      (clutch-db-query
       conn
       (concat "SELECT schema_name FROM duckdb_schemas() "
               "WHERE database_name = current_catalog() "
               "ORDER BY schema_name")))
     for schema = (car row)
     when (and (stringp schema) (not (string-empty-p schema)))
     collect schema))
   ((clutch-jdbc--oracle-conn-p conn)
    (let ((result (clutch-jdbc--rpc
                   conn "get-schemas"
                   `((conn-id . ,(clutch-jdbc-conn-conn-id conn))))))
      (clutch-jdbc--visible-schemas conn (plist-get result :schemas))))))

(defun clutch-jdbc--refresh-duckdb-namespace (conn)
  "Read and remember DuckDB CONN's current catalog, schema and file."
  (pcase (clutch-db-result-rows
          (clutch-db-query
           conn
           (concat "SELECT current_catalog(), current_schema(), "
                   "(SELECT path FROM duckdb_databases() "
                   "WHERE database_name = current_catalog())")))
    (`((,catalog ,schema . ,rest) . ,_)
     (unless (and (stringp catalog) (not (string-empty-p catalog))
                  (stringp schema) (not (string-empty-p schema)))
       (signal 'clutch-db-error
               '("DuckDB returned an invalid current namespace")))
     (clutch-jdbc--remember-duckdb-namespace conn catalog schema (car rest)))
    (_ (signal 'clutch-db-error
               '("DuckDB did not return a current namespace")))))

(cl-defmethod clutch-db-current-schema ((conn clutch-jdbc-conn))
  "Return the effective schema for JDBC CONN.
DuckDB reads it once and refreshes after namespace-changing statements."
  (cond
   ((clutch-jdbc--clickhouse-conn-p conn)
    (clutch-db-database conn))
   ((clutch-jdbc--duckdb-conn-p conn)
    (or (and (clutch-jdbc--conn-catalog conn) (clutch-jdbc--conn-schema conn))
        (clutch-jdbc--refresh-duckdb-namespace conn)))
   (t
    (clutch-jdbc--conn-schema conn))))

(cl-defmethod clutch-db-resolution-context ((conn clutch-jdbc-conn))
  "Return what an unqualified table name on JDBC CONN resolves in.
DuckDB resolves one through its catalog, current schema and search path."
  (cond
   ((clutch-jdbc--duckdb-conn-p conn)
    (car (clutch-db-result-rows
          (clutch-db-query conn (concat "SELECT current_catalog(), current_schema(), "
                                        "current_setting('search_path')")))))
   ((and (clutch-jdbc--sqlserver-conn-p conn) (not (clutch-jdbc--conn-catalog conn))) 'unknown)
   (t (cl-call-next-method))))

(cl-defmethod clutch-db-set-current-schema ((conn clutch-jdbc-conn) schema)
  "Switch JDBC CONN to SCHEMA."
  (cond
   ((clutch-jdbc--duckdb-conn-p conn)
    (if (member schema (clutch-db-list-schemas conn))
       (let ((catalog (clutch-jdbc--conn-catalog conn)))
         (unless catalog
           (error "DuckDB did not report a current catalog"))
         (clutch-db-query
          conn
          (format "USE %s.%s"
                  (clutch-db-escape-identifier conn catalog)
                  (clutch-db-escape-identifier conn schema)))
         (clutch-jdbc--remember-duckdb-namespace
          conn catalog schema
          (plist-get (clutch-jdbc-conn-params conn) :catalog-path)))
      (user-error "DuckDB schema is no longer available: %s" schema)))
   ((clutch-jdbc--oracle-conn-p conn)
    (clutch-jdbc--use-oracle-schema conn schema))
   (t
    (user-error "Schema switching is currently supported only for Oracle JDBC"))))

(defun clutch-jdbc--oracle-read-schema (text)
  "Return the Oracle schema named by TEXT, read as an Oracle identifier.
A name in double quotes is taken as written, and any other is
upper-cased."
  (if (and (> (length text) 1)
           (string-prefix-p "\"" text)
           (string-suffix-p "\"" text))
      (substring text 1 -1)
    (upcase text)))

(defun clutch-jdbc--oracle-write-schema (schema)
  "Return Oracle SCHEMA written for `clutch-jdbc--oracle-read-schema' to read back."
  (if (equal schema (upcase schema))
      schema
    (concat "\"" schema "\"")))

(defun clutch-jdbc--use-oracle-schema (conn schema)
  "Move every session of Oracle CONN into SCHEMA, named exactly, and return it."
  (clutch-jdbc--rpc
   conn "set-current-schema"
   `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
     (schema . ,schema)))
  (setf (clutch-jdbc-conn-params conn)
        (plist-put (clutch-jdbc-conn-params conn) :schema schema))
  schema)

(cl-defmethod clutch-db-namespace-switch-p ((conn clutch-jdbc-conn) sql)
  "Return non-nil when SQL may have moved JDBC CONN into another schema."
  (clutch-jdbc--namespace-statement-p conn sql))

(cl-defmethod clutch-db-metadata-scope ((conn clutch-jdbc-conn))
  "Return the catalog and schema of JDBC CONN's metadata requests.
On DuckDB, a USE of another database can keep a schema of the same name,
such as main, in another catalog."
  (clutch-jdbc--metadata-scope-params conn))

(cl-defmethod clutch-db-update-namespace-params ((conn clutch-jdbc-conn) params)
  "Store JDBC CONN's current namespace in a copy of connection PARAMS.
PARAMS that already lead to it stay as they are, and so do DuckDB PARAMS
when a reconnect could not return to it."
  (cond
   ((clutch-jdbc--sqlserver-conn-p conn)
    (plist-put (copy-sequence params) :catalog (clutch-jdbc--conn-catalog conn)))
   ((clutch-jdbc--duckdb-conn-p conn)
    (let ((catalog (clutch-jdbc--conn-catalog conn))
          (schema (clutch-jdbc--conn-schema conn)))
      (unless (and catalog schema)
        (error "DuckDB switched namespace without catalog/schema state"))
      (if (or (not (clutch-jdbc--duckdb-restorable-p conn))
              (and (equal schema (or (plist-get params :schema) "main"))
                   (member (plist-get params :catalog) (list nil catalog))))
          params
        (let ((params (copy-sequence params)))
          (setq params (plist-put params :catalog catalog))
          (plist-put params :schema schema)))))
   ((clutch-jdbc--oracle-conn-p conn)
    (let ((schema (clutch-jdbc--conn-schema conn))
          (named (if-let* ((entry (plist-get params :schema)))
                     (clutch-jdbc--oracle-read-schema entry)
                   (and (plist-get params :user)
                        (upcase (plist-get params :user))))))
      (if (equal schema named)
          params
        (plist-put (copy-sequence params) :schema
                   (clutch-jdbc--oracle-write-schema schema)))))
   (t
    (cl-call-next-method))))

(defconst clutch-jdbc--clickhouse-url-hosts-regexp "\\`\\([^?#]*?://[^/?#]*\\)"
  "Regexp matching a ClickHouse JDBC URL up to the end of its hosts.
Any protocol, credentials, IPv6 address or list of hosts comes before,
and the database, any `?' properties and any `#' tags come after.")

(defconst clutch-jdbc--clickhouse-url-database-property-regexp
  "[?&]database=\\([^&#]+\\)"
  "Regexp matching a `database' property of a ClickHouse JDBC URL.
The driver takes the database from the last one, and prefers it to the
path.")

(defun clutch-jdbc--clickhouse-url-database (url)
  "Return the database ClickHouse JDBC URL names, or nil.
Without a `database' property, the driver takes the last segment of the
path, whose earlier segments are an HTTP path, and a path that ends in a
slash names none.  Decode percent escapes once as UTF-8, and `+' as a
space, as the driver's URL decoder does."
  (when url
    (let ((case-fold-search nil)
          (start 0)
          database)
      (while (string-match clutch-jdbc--clickhouse-url-database-property-regexp
                           url start)
        (setq database (match-string 1 url)
              start (match-end 0)))
      (when-let* ((encoded
                   (or database
                       (and (string-match
                             (concat clutch-jdbc--clickhouse-url-hosts-regexp
                                     "[^?#]*/\\([^/?#]+\\)\\(?:[?#]\\|\\'\\)")
                             url)
                            (match-string 2 url)))))
        (decode-coding-string
         (url-unhex-string (replace-regexp-in-string "+" " " encoded t t))
         'utf-8)))))

(defun clutch-jdbc--clickhouse-url-with-database (url database)
  "Return ClickHouse JDBC URL with DATABASE in place of the one it names.
An HTTP path before the database stays."
  (let ((case-fold-search nil)
        (database (url-hexify-string database)))
    (if (string-match-p clutch-jdbc--clickhouse-url-database-property-regexp url)
        (replace-regexp-in-string
         clutch-jdbc--clickhouse-url-database-property-regexp database url t t 1)
      (replace-regexp-in-string
       (concat clutch-jdbc--clickhouse-url-hosts-regexp
               "\\(\\(?:[^?#]*/\\)?\\)[^/?#]*")
       (lambda (match)
         (let ((before (match-string 2 match)))
           (concat (match-string 1 match)
                   (if (string-empty-p before) "/" before)
                   database)))
       url t t))))

(cl-defmethod clutch-db-namespace-reconnect-params
    ((conn clutch-jdbc-conn) params namespace)
  "Return ClickHouse replacement PARAMS for NAMESPACE, or nil for JDBC CONN.
A :url is used as it is, so the database it names becomes NAMESPACE."
  (when (clutch-jdbc--clickhouse-conn-p conn)
    (let* ((params (copy-sequence (or params (clutch-jdbc-conn-params conn))))
           (url (plist-get params :url)))
      (when url
        (setq params (plist-put params :url (clutch-jdbc--clickhouse-url-with-database
                                             url namespace))))
      (plist-put params :database namespace))))

(cl-defmethod clutch-db-browseable-object-entries ((conn clutch-jdbc-conn))
  "Return the fast browseable object snapshot for JDBC CONN.
Oracle/JDBC already surfaces synonym-aware entries through `get-tables', so do
not issue an additional empty-prefix `search-tables' scan here."
  (clutch-db-list-table-entries conn))

(cl-defmethod clutch-db-refresh-schema-async ((conn clutch-jdbc-conn) callback
                                              &optional errback idle-delay)
  "Refresh JDBC table names for CONN asynchronously.
Call CALLBACK on success or ERRBACK on failure.  When IDLE-DELAY is
positive, wait for that many seconds of Emacs idle time before starting."
  (cl-labels
      ((start ()
         (if (clutch-db-live-p conn)
             (clutch-jdbc--table-rows-async
              conn conn
              (lambda (rows)
                (when callback
                  (funcall callback
                           (clutch-jdbc--table-entry-names
                            (mapcar #'clutch-jdbc--table-entry-from-row rows)))))
              errback)
           (when errback
             (funcall errback "Connection closed")))))
    (if (and idle-delay (> idle-delay 0))
        (run-with-idle-timer idle-delay nil #'start)
      (start)))
  t)

(defun clutch-jdbc--column-detail-requests (conn table schema catalog)
  "Build the JDBC column metadata requests for TABLE on CONN.
SCHEMA and CATALOG qualify the table."
  (let ((params (clutch-jdbc--table-metadata-params conn table schema catalog)))
    (append (list (cons "get-primary-keys" params)
                  (cons "get-columns"
                        (clutch-jdbc--table-metadata-params conn table schema catalog t)))
            (unless (clutch-jdbc--cassandra-conn-p conn)
              (list (cons "get-foreign-keys" params))))))

(defun clutch-jdbc--send-metadata (conn request callback)
  "Send metadata REQUEST on CONN, reporting result and error to CALLBACK."
  (clutch-jdbc--rpc-async
   (car request) (cdr request)
   (lambda (result) (funcall callback result nil))
   (lambda (error) (funcall callback nil (list 'clutch-db-error error)))
   nil conn))

(defun clutch-jdbc--column-details-from-results (conn results)
  "Decode CONN's JDBC column metadata RESULTS, including keys."
  (let ((primary (plist-get (nth 0 results) :primary-keys))
        (foreign (clutch-jdbc--foreign-keys-from-result (nth 2 results)))
        (cassandra (clutch-jdbc--cassandra-conn-p conn)))
    (mapcar
     (lambda (col)
       (let* ((name (plist-get col :name))
              (primary-p (and (member name primary) t)))
         (list :name name :type (plist-get col :type)
               :backend-type (plist-get col :backend-type)
               ;; The Cassandra wrapper reports even null cells as non-nullable.
               :nullable (if cassandra (not primary-p)
                           (clutch-jdbc--json-bool (plist-get col :nullable)))
               :primary-key primary-p
               :foreign-key (cdr (assoc name foreign))
               :comment nil :default (plist-get col :default))))
     (clutch-jdbc--normalize-column-details (plist-get (nth 1 results) :columns)))))

(cl-defmethod clutch-db-column-details-async ((conn clutch-jdbc-conn) table callback
                                              &optional errback schema catalog)
  "Fetch JDBC column details for TABLE on CONN asynchronously."
  (clutch-db--metadata-request-series
   (lambda (request outcome) (clutch-jdbc--send-metadata conn request outcome))
   (clutch-jdbc--column-detail-requests conn table schema catalog)
   (lambda (results) (clutch-jdbc--column-details-from-results conn results))
   (clutch-db--metadata-outcome callback errback) nil)
  t)

(cl-defmethod clutch-db-list-columns-async ((conn clutch-jdbc-conn) table callback
                                            &optional errback schema catalog)
  "Fetch JDBC column names for TABLE on CONN asynchronously."
  (clutch-jdbc--rpc-async
   "get-columns"
   (clutch-jdbc--table-metadata-params conn table schema catalog t)
   (lambda (result)
     (when callback
       (funcall callback
                (mapcar (lambda (col) (plist-get col :name))
                        (plist-get result :columns)))))
   errback
   nil
   conn)
  t)

(defun clutch-jdbc--foreign-keys-from-result (result)
  "Return normalized foreign keys from JDBC metadata RESULT.
A referenced table names its schema as :ref-schema; a driver without
schemas reports an empty one, which is left out."
  (mapcar (lambda (fk)
            (let ((schema (plist-get fk :pk-schema))
                  (constraint (plist-get fk :fk-name)))
              (cons (plist-get fk :fk-column)
                    `(:ref-table ,(plist-get fk :pk-table)
                                 :ref-column ,(plist-get fk :pk-column)
                                 ,@(and (stringp schema) (not (string-empty-p schema))
                                        (list :ref-schema schema))
                                 ,@(and (stringp constraint) (not (string-empty-p constraint))
                                        (list :constraint constraint))))))
          (plist-get result :foreign-keys)))

(cl-defmethod clutch-db-foreign-keys-async ((conn clutch-jdbc-conn) table callback
                                            &optional errback schema catalog)
  "Fetch foreign-key info for TABLE on JDBC CONN asynchronously."
  (if (clutch-jdbc--cassandra-conn-p conn)
      (when callback (funcall callback nil))
    (clutch-jdbc--rpc-async
     "get-foreign-keys"
     (clutch-jdbc--table-metadata-params conn table schema catalog)
     (lambda (result)
       (when callback
         (funcall callback (clutch-jdbc--foreign-keys-from-result result))))
     errback nil conn))
  t)

(cl-defmethod clutch-db-list-columns ((conn clutch-jdbc-conn) table)
  "Return column names for TABLE on JDBC CONN using DatabaseMetaData."
  (let* ((result  (clutch-jdbc--rpc
                   conn "get-columns"
                   (clutch-jdbc--table-metadata-params conn table nil nil t))))
    (mapcar (lambda (col) (plist-get col :name))
            (plist-get result :columns))))

(defun clutch-jdbc--complete-prefix (conn table prefix &optional callback errback)
  "Find Oracle tables or TABLE columns matching PREFIX on CONN.
With CALLBACK, send the same search asynchronously and pass errors to ERRBACK."
  (when (clutch-jdbc--oracle-conn-p conn)
    (let ((op (if table "search-columns" "search-tables"))
          (params (cons (cons 'prefix prefix)
                        (if table (clutch-jdbc--table-metadata-params conn table)
                          (cons (cons 'conn-id (clutch-jdbc-conn-conn-id conn))
                                (clutch-jdbc--metadata-scope-params conn))))))
      (cl-flet ((names (result)
                  (mapcar (lambda (entry) (plist-get entry :name))
                          (plist-get result (if table :columns :tables)))))
        (if callback
            (clutch-jdbc--rpc-async
             op params (lambda (result) (funcall callback (names result)))
             errback nil conn)
          (names (clutch-jdbc--rpc conn op params)))))))

(cl-defmethod clutch-db-completion-prefix-fetcher ((conn clutch-jdbc-conn))
  "Return the prefix search used for completion on Oracle CONN."
  (and (clutch-jdbc--oracle-conn-p conn) #'clutch-jdbc--complete-prefix))

(cl-defmethod clutch-db-complete-tables ((conn clutch-jdbc-conn) prefix)
  "Return table names matching PREFIX on CONN."
  (clutch-jdbc--complete-prefix conn nil prefix))

(cl-defmethod clutch-db-search-table-entries ((conn clutch-jdbc-conn) prefix)
  "Return table entry plists matching PREFIX for JDBC CONN."
  (if (clutch-jdbc--clickhouse-conn-p conn)
      (seq-filter
       (lambda (entry)
         (string-prefix-p
          (downcase prefix)
          (downcase (plist-get entry :name))))
       (clutch-jdbc--clickhouse-table-entries conn))
    (let* ((result (clutch-jdbc--rpc
                    conn "search-tables"
                    `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                      (prefix  . ,prefix)
                      ,@(clutch-jdbc--metadata-scope-params conn)))))
      (plist-get result :tables))))

(cl-defmethod clutch-db-table-comment-async ((conn clutch-jdbc-conn) table callback
                                             &optional errback)
  "Fetch TABLE comment for CONN asynchronously when metadata has it."
  (when (clutch-jdbc--metadata-table-comments-supported-p conn)
    (let ((schema (clutch-jdbc--conn-schema conn)))
      (clutch-jdbc--rpc-async
       "search-tables"
       `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
         (prefix  . ,table)
         ,@(clutch-jdbc--metadata-scope-params conn))
       (lambda (result)
         (when callback
           (funcall callback
                    (clutch-jdbc--table-comment-from-entries
                     table
                     (plist-get result :tables)
                     schema))))
       errback
       nil
       conn)
      t)))

(cl-defmethod clutch-db-complete-columns ((conn clutch-jdbc-conn) table prefix)
  "Return column names matching PREFIX for TABLE on CONN."
  (clutch-jdbc--complete-prefix conn table prefix))

(cl-defmethod clutch-db-list-objects ((conn clutch-jdbc-conn) category)
  "Return object entry plists for CATEGORY on JDBC CONN."
  (when-let* ((spec (clutch-jdbc--object-category-spec category)))
    (let* ((op (plist-get spec :op))
           (key (plist-get spec :key))
           (result (clutch-jdbc--rpc
                    conn op
                    `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                      ,@(clutch-jdbc--metadata-scope-params conn)))))
      (mapcar #'clutch-jdbc--normalize-object-entry
              (plist-get result key)))))

(cl-defmethod clutch-db-list-objects-async ((conn clutch-jdbc-conn) category callback
                                            &optional errback)
  "Fetch object entry plists for CATEGORY on JDBC CONN asynchronously."
  (when-let* ((spec (clutch-jdbc--object-category-spec category)))
    (let ((op (plist-get spec :op))
          (key (plist-get spec :key)))
      (clutch-jdbc--rpc-async
       op
       `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
         ,@(clutch-jdbc--metadata-scope-params conn))
       (lambda (result)
         (when callback
           (funcall callback
                    (mapcar #'clutch-jdbc--normalize-object-entry
                            (plist-get result key)))))
       errback
       nil
       conn)
      t)))

(defun clutch-jdbc--entry-metadata-scope (conn entry)
  "Return JDBC metadata scope params for object ENTRY on CONN.
Honor ENTRY's non-empty :schema / :source-schema and :catalog over CONN's
default scope so cross-schema objects resolve in their owning schema."
  (let* ((raw-schema (or (plist-get entry :schema)
                         (plist-get entry :source-schema)))
         (schema (unless (equal raw-schema "") raw-schema))
         (raw-catalog (plist-get entry :catalog))
         (catalog (unless (equal raw-catalog "") raw-catalog)))
    (clutch-jdbc--metadata-scope-params
     (clutch-jdbc--metadata-conn-for-scope conn schema catalog))))

(cl-defmethod clutch-db-object-details ((conn clutch-jdbc-conn) entry)
  "Return detail plists for JDBC object ENTRY on CONN."
  (let* ((type (upcase (or (plist-get entry :type) "")))
         (scope (clutch-jdbc--entry-metadata-scope conn entry)))
    (pcase type
      ("INDEX"
       (let ((result
              (clutch-jdbc--rpc
               conn "get-index-columns"
               `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                 (index   . ,(plist-get entry :name))
                 ,@(when (plist-get entry :target-table)
                     `((table . ,(plist-get entry :target-table))))
                 ,@scope))))
         (plist-get result :columns)))
      ((or "PROCEDURE" "FUNCTION")
       (let ((result
              (clutch-jdbc--rpc
               conn (if (string= type "PROCEDURE")
                        "get-procedure-params"
                      "get-function-params")
               `((conn-id  . ,(clutch-jdbc-conn-conn-id conn))
                 (name     . ,(plist-get entry :name))
                 ,@(when (plist-get entry :identity)
                     `((identity . ,(plist-get entry :identity))))
                 ,@scope))))
         (plist-get result :params)))
      (_ nil))))

(cl-defmethod clutch-db-object-definition ((conn clutch-jdbc-conn) entry)
  "Return definition or source text for JDBC object ENTRY on CONN."
  (let ((type (upcase (or (plist-get entry :type) "")))
        (name (plist-get entry :name))
        (scope (clutch-jdbc--entry-metadata-scope conn entry)))
    (pcase type
      ((guard (clutch-jdbc--cassandra-conn-p conn)) nil)
      ((or "PROCEDURE" "FUNCTION" "TRIGGER")
       (let ((result (clutch-jdbc--rpc
                      conn "get-object-source"
                      `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                        (name    . ,name)
                        (type    . ,(plist-get entry :type))
                        ,@(when (plist-get entry :identity)
                            `((identity . ,(plist-get entry :identity))))
                        ,@scope))))
         (plist-get result :source)))
      ((or "TABLE" "COLLECTION")
       (let ((oracle (clutch-jdbc--oracle-conn-p conn))
             (schema (or (plist-get entry :schema)
                         (plist-get entry :source-schema))))
         ;; The agent folds these metadata names.  It could otherwise read
         ;; the uppercase namesake of a quoted table.
         (when (and oracle (or (not (equal name (upcase name)))
                               (and schema (not (equal schema (upcase schema))))))
           (signal 'clutch-db-error
                   '("Oracle JDBC table definitions require uppercase metadata names")))
         (when-let* ((result (clutch-jdbc--rpc
                              conn "get-columns"
                              (clutch-jdbc--table-metadata-params
                               conn name (unless (equal schema "") schema)
                               (plist-get entry :catalog) t)))
                     (cols (plist-get result :columns)))
           (format "-- DDL reconstructed from DatabaseMetaData\nCREATE TABLE %s (\n%s\n);"
                   (if oracle (clutch-jdbc--oracle-display-identifier name)
                     (clutch-db-escape-identifier conn name))
                   (mapconcat
                    (lambda (col)
                      (let ((column (plist-get col :name)))
                        (format "    %s %s%s"
                                (if oracle (clutch-jdbc--oracle-display-identifier column)
                                  (clutch-db-escape-identifier conn column))
                                (plist-get col :type)
                                (if (clutch-jdbc--json-bool (plist-get col :nullable))
                                    ""
                                  " NOT NULL"))))
                    cols ",\n")))))
      (_
       (let* ((result (clutch-jdbc--rpc
                       conn "get-object-ddl"
                       `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                         (name    . ,name)
                         (type    . ,(plist-get entry :type))
                         ,@(when (plist-get entry :identity)
                             `((identity . ,(plist-get entry :identity))))
                         ,@scope))))
         (plist-get result :ddl))))))

(cl-defmethod clutch-db-table-comment ((conn clutch-jdbc-conn) table
                                       &optional schema)
  "Return TABLE comment for CONN when metadata has one."
  (let ((metadata-conn (clutch-jdbc--metadata-conn-for-scope conn schema)))
    (when (clutch-jdbc--metadata-table-comments-supported-p metadata-conn)
      (clutch-jdbc--table-comment-from-entries
       table
       (clutch-db-search-table-entries metadata-conn table)
       (clutch-jdbc--conn-schema metadata-conn)))))

(cl-defmethod clutch-db-primary-key-columns ((conn clutch-jdbc-conn) table
                                             &optional schema catalog)
  "Return primary key columns for TABLE on JDBC CONN."
  (let* ((result (clutch-jdbc--rpc
                  conn "get-primary-keys"
                  (clutch-jdbc--table-metadata-params
                   conn table schema catalog))))
    (plist-get result :primary-keys)))

(defun clutch-jdbc--index-column-name (column)
  "Return a column name string from JDBC index COLUMN metadata."
  (cond
   ((stringp column) column)
   ((and (listp column) (plist-get column :name))
    (plist-get column :name))
   ((and (listp column) (plist-get column :column))
    (plist-get column :column))
   (t (format "%s" column))))

(cl-defmethod clutch-db-table-objects ((conn clutch-jdbc-conn) table category)
  "Return CATEGORY entries for TABLE on JDBC CONN.
The agent filters the indexes and triggers operations by table, so this
never enumerates the schema the way `clutch-db-list-objects' does."
  (when-let* ((spec (clutch-jdbc--object-category-spec category)))
    (let ((result (clutch-jdbc--rpc
                   conn (plist-get spec :op)
                   `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                     (table   . ,table)
                     ,@(clutch-jdbc--metadata-scope-params conn)))))
      (mapcar #'clutch-jdbc--normalize-object-entry
              (plist-get result (plist-get spec :key))))))

(defun clutch-jdbc--unique-not-null-identities (conn table)
  "Return unique-not-null row identity candidates for TABLE on CONN.
Column details are only needed to check a unique index's columns for NOT
NULL, and they are the most expensive request in this chain, so a table
without a unique index never asks for them."
  (let ((unique (cl-remove-if-not
                 (lambda (index)
                   (and (plist-get index :unique)
                        (string= (or (plist-get index :target-table) table)
                                 table)))
                 (clutch-db-table-objects conn table 'indexes)))
        (not-null (make-hash-table :test 'equal)))
    (dolist (detail (and unique (clutch-db-column-details conn table)))
      (puthash (plist-get detail :name)
               (not (plist-get detail :nullable))
               not-null))
    (cl-loop for index in unique
             for cols = (mapcar
                         #'clutch-jdbc--index-column-name
                         (clutch-db-object-details conn index))
             when (and cols
                       (cl-every (lambda (col)
                                   (gethash col not-null))
                                 cols))
             collect (list :kind 'unique-key
                           :name (plist-get index :name)
                           :columns cols))))

(defun clutch-jdbc--rowid-identity (conn _table)
  "Return a JDBC row locator candidate for TABLE on CONN, or nil."
  (when (clutch-jdbc--oracle-conn-p conn)
    (list :kind 'row-locator
          :name "ROWID"
          :select-expressions '("ROWID")
          :where-sql "ROWID = ?")))

(defun clutch-jdbc--oracle-base-table-p (conn table)
  "Return non-nil when TABLE is a base table in CONN's Oracle schema."
  (let* ((schema (clutch-jdbc--conn-schema conn))
         ;; Key metadata folds Oracle names. Verify the returned spelling, also
         ;; with older agents that only use the prefix and return other objects.
         (entries (plist-get (clutch-jdbc--rpc
                              conn "search-tables"
                              (cons (cons 'prefix table)
                                    (clutch-jdbc--table-metadata-params conn (upcase table))))
                             :tables)))
    (cl-loop for entry in entries
             thereis (and (equal table (plist-get entry :name))
                          (clutch-jdbc--entry-type= entry "TABLE")
                          (equal schema (plist-get entry :schema))
                          (equal schema (plist-get entry :source-schema))))))

(cl-defmethod clutch-db-row-identity-candidates ((conn clutch-jdbc-conn) table
                                                 &optional schema catalog)
  "Return row identity candidates for TABLE on JDBC CONN."
  (let ((metadata-conn
         (clutch-jdbc--metadata-conn-for-scope conn schema catalog)))
    (when (or (not (clutch-jdbc--oracle-conn-p metadata-conn))
              (clutch-jdbc--oracle-base-table-p metadata-conn table))
      (or (cl-call-next-method metadata-conn table schema catalog)
          (clutch-jdbc--unique-not-null-identities metadata-conn table)
          (when-let* ((rowid (clutch-jdbc--rowid-identity
                              metadata-conn table)))
            (list rowid))))))

(defun clutch-jdbc--plan-dialect (conn)
  "Return `postgres' or `mysql' when CONN's URL names that database, else nil.
The plans of other JDBC databases differ in syntax and shape."
  (cond ((clutch-jdbc--url-prefix-p conn "jdbc:postgresql:") 'postgres)
        ((clutch-jdbc--url-prefix-p conn "jdbc:mysql:") 'mysql)))

(cl-defmethod clutch-db-plan-sql ((conn clutch-jdbc-conn) sql analyze)
  "Return SQL asking JDBC CONN for the plan of SQL, measured when ANALYZE.
Only PostgreSQL and MySQL URLs have plans."
  (pcase (clutch-jdbc--plan-dialect conn)
    ('postgres (clutch-db-postgres-plan-sql sql analyze))
    ('mysql (clutch-db-mysql-plan-sql sql analyze))))

(cl-defmethod clutch-db-plan ((conn clutch-jdbc-conn) result)
  "Return the plan in RESULT of JDBC CONN's plan SQL."
  (let ((value (caar (clutch-db-result-rows result))))
    (pcase (clutch-jdbc--plan-dialect conn)
      ('postgres (clutch-db-postgres-plan value))
      ('mysql (clutch-db-mysql-plan value)))))

(cl-defmethod clutch-db-foreign-keys ((conn clutch-jdbc-conn) table
                                      &optional schema catalog)
  "Return foreign key info for TABLE on JDBC CONN."
  (unless (clutch-jdbc--cassandra-conn-p conn)
    (clutch-jdbc--foreign-keys-from-result
     (clutch-jdbc--rpc conn "get-foreign-keys"
                       (clutch-jdbc--table-metadata-params conn table schema catalog)))))

(cl-defmethod clutch-db-column-details ((conn clutch-jdbc-conn) table
                                        &optional schema catalog)
  "Return detailed column info for TABLE on JDBC CONN."
  (clutch-jdbc--column-details-from-results
   conn
   (mapcar (lambda (request)
             (clutch-jdbc--rpc conn (car request) (cdr request)))
           (clutch-jdbc--column-detail-requests conn table schema catalog))))

(defun clutch-jdbc--require-er-metadata ()
  "Require the agent version that reports ordered incoming key columns."
  (when (version< clutch-jdbc-agent-version "0.2.28")
    (user-error "JDBC ER metadata requires clutch-jdbc-agent 0.2.28 or later")))

(defun clutch-jdbc--referencing-keys-from-result (result)
  "Decode ordered incoming JDBC keys from RESULT."
  (mapcar (lambda (key)
            (let ((schema (plist-get key :fk-schema))
                  (constraint (plist-get key :fk-name)))
              (append (list :table (plist-get key :fk-table)
                            :column (plist-get key :fk-column)
                            :ref-column (plist-get key :pk-column))
                      (when (and (stringp schema) (not (string-empty-p schema)))
                        (list :schema schema))
                      (when (and (stringp constraint) (not (string-empty-p constraint)))
                        (list :constraint constraint)))))
          (plist-get result :keys)))

(cl-defmethod clutch-db-referencing-keys ((conn clutch-jdbc-conn) table
                                          &optional schema catalog)
  "Read incoming keys of TABLE on JDBC CONN."
  (clutch-jdbc--require-er-metadata)
  (unless (clutch-jdbc--cassandra-conn-p conn)
    (clutch-jdbc--referencing-keys-from-result
     (clutch-jdbc--rpc conn "get-referencing-keys"
                       (clutch-jdbc--table-metadata-params conn table schema catalog)))))

(cl-defmethod clutch-db-referencing-keys-async
  ((conn clutch-jdbc-conn) table callback &optional errback schema catalog continue)
  "Read incoming keys of TABLE on JDBC CONN without blocking."
  (clutch-jdbc--require-er-metadata)
  (clutch-db--metadata-request-series
   (lambda (request outcome) (clutch-jdbc--send-metadata conn request outcome))
   (unless (clutch-jdbc--cassandra-conn-p conn)
     (list (cons "get-referencing-keys"
                 (clutch-jdbc--table-metadata-params conn table schema catalog))))
   (lambda (results) (clutch-jdbc--referencing-keys-from-result (car results)))
   (clutch-db--metadata-outcome callback errback) continue)
  t)

(cl-defmethod clutch-db-table-relations-async
  ((conn clutch-jdbc-conn) table callback &optional errback schema catalog continue)
  "Read TABLE's JDBC relation metadata on CONN without blocking."
  (clutch-jdbc--require-er-metadata)
  (clutch-db--metadata-request-series
   (lambda (request outcome) (clutch-jdbc--send-metadata conn request outcome))
   (append (clutch-jdbc--column-detail-requests conn table schema catalog)
           (unless (clutch-jdbc--cassandra-conn-p conn)
             (list (cons "get-referencing-keys"
                         (clutch-jdbc--table-metadata-params conn table schema catalog)))))
   (lambda (results)
     (list :columns (clutch-jdbc--column-details-from-results conn results)
           :foreign-keys (clutch-jdbc--foreign-keys-from-result (nth 2 results))
           :referencing-keys (clutch-jdbc--referencing-keys-from-result (nth 3 results))))
   (clutch-db--metadata-outcome callback errback) continue)
  t)

(cl-defmethod clutch-db-interrupt-metadata ((_conn clutch-jdbc-conn))
  "Let the current JDBC metadata request finish without cancelling primary SQL."
  nil)

;;;; Re-entrancy guard

(cl-defmethod clutch-db-busy-p ((conn clutch-jdbc-conn))
  "Return non-nil if JDBC CONN is executing a query."
  (clutch-jdbc-conn-busy conn))

;;;; Metadata methods

(cl-defmethod clutch-db-user ((conn clutch-jdbc-conn))
  "Return the user for JDBC CONN."
  (plist-get (clutch-jdbc-conn-params conn) :user))

(cl-defmethod clutch-db-host ((conn clutch-jdbc-conn))
  "Return the host for JDBC CONN."
  (or (plist-get (clutch-jdbc-conn-params conn) :host)
      (plist-get (clutch-jdbc--url-metadata
                  (plist-get (clutch-jdbc-conn-params conn) :url))
                 :host)))

(cl-defmethod clutch-db-port ((conn clutch-jdbc-conn))
  "Return the port for JDBC CONN."
  (or (plist-get (clutch-jdbc-conn-params conn) :port)
      (plist-get (clutch-jdbc--url-metadata
                  (plist-get (clutch-jdbc-conn-params conn) :url))
                 :port)))

(cl-defmethod clutch-db-database ((conn clutch-jdbc-conn))
  "Return the database for JDBC CONN."
  (let ((params (clutch-jdbc-conn-params conn)))
    (if (and (clutch-jdbc--sqlserver-conn-p conn) (plist-member params :catalog))
        (plist-get params :catalog)
      (or (plist-get params :database)
          (if (clutch-jdbc--clickhouse-conn-p conn)
              (clutch-jdbc--clickhouse-url-database (plist-get params :url))
            (plist-get (clutch-jdbc--url-metadata (plist-get params :url)) :database))))))

(cl-defmethod clutch-db-display-name ((conn clutch-jdbc-conn))
  "Return a display name for CONN based on the JDBC driver type."
  (or (plist-get (clutch-jdbc-conn-params conn) :display-name)
      (cl-call-next-method)))

;;;; Agent installation helpers

(defun clutch-jdbc--download-agent-jar ()
  "Download the agent jar from GitHub Releases and verify its checksum."
  (let* ((jar (clutch-jdbc--agent-jar))
         (url (format
               "https://github.com/LuciusChen/clutch-jdbc-agent/releases/download/v%s/clutch-jdbc-agent-%s.jar"
               clutch-jdbc-agent-version
               clutch-jdbc-agent-version))
         tmp)
    (make-directory clutch-jdbc-agent-dir t)
    (make-directory (clutch-jdbc--drivers-dir) t)
    (setq tmp (make-temp-file (expand-file-name ".clutch-jdbc-agent-"
                                                clutch-jdbc-agent-dir)
                              nil ".jar.part"))
    (unwind-protect
        (progn
          (message "Downloading clutch-jdbc-agent %s..." clutch-jdbc-agent-version)
          (url-copy-file url tmp t)
          (unless (clutch-jdbc--agent-jar-valid-p tmp)
            (error "Downloaded clutch-jdbc-agent checksum mismatch: %s" jar))
          (rename-file tmp jar t)
          (setq tmp nil)
          (clutch-jdbc--cleanup-stale-agent-jars)
          (message "Downloaded to %s" jar))
      (when (and tmp (file-exists-p tmp))
        (ignore-errors (delete-file tmp))))))

;;;###autoload
(defun clutch-jdbc-ensure-agent ()
  "Download clutch-jdbc-agent.jar if not present.
Fetches from GitHub Releases."
  (interactive)
  (let ((jar (clutch-jdbc--agent-jar)))
    (if (and (file-exists-p jar)
             (clutch-jdbc--agent-jar-valid-p jar))
        (progn
          (clutch-jdbc--cleanup-stale-agent-jars)
          (message "clutch-jdbc-agent already at %s" jar))
      (clutch-jdbc--download-agent-jar))))

;;;###autoload
(defun clutch-jdbc-install-driver (driver)
  "Download the JDBC driver for DRIVER symbol.
Return non-nil when installation changed the drivers directory."
  (interactive
   (list (intern (completing-read "Driver: "
                                  (clutch-jdbc--installable-drivers)
                                  nil t))))
  (let* ((spec       (alist-get driver clutch-jdbc--driver-sources))
         (filename   (plist-get spec :filename))
         (dest       (expand-file-name filename (clutch-jdbc--drivers-dir)))
         (companions (plist-get spec :companions))
         changed)
    (make-directory (clutch-jdbc--drivers-dir) t)
    (cond
     ((file-exists-p dest)
      (message "Driver already installed: %s" dest))
     ((plist-get spec :maven)
      (clutch-jdbc--download-maven-driver (plist-get spec :maven) dest)
      (setq changed t))
     (t
      (message "Manual download required for %s.\nURL: %s\nPlace as: %s"
               driver (plist-get spec :manual) dest)))
    (when (clutch-jdbc--oracle-driver-symbol-p driver)
      (when (clutch-jdbc--disable-conflicting-oracle-jars filename)
        (setq changed t)))
    (dolist (companion companions)
      (unless (file-exists-p
               (expand-file-name
                (plist-get (alist-get companion clutch-jdbc--driver-sources) :filename)
                (clutch-jdbc--drivers-dir)))
        (when (clutch-jdbc-install-driver companion)
          (setq changed t))))
    (when (and changed (clutch-jdbc--agent-live-p))
      (clutch-jdbc--stop-agent)
      (message "Installed JDBC driver(s); shared clutch-jdbc-agent restarted on next use"))
    changed))

(defun clutch-jdbc--installable-drivers ()
  "Return public driver symbols accepted by `clutch-jdbc-install-driver'."
  (cl-loop for (driver . spec) in clutch-jdbc--driver-sources
           unless (plist-get spec :internal)
           collect driver))

(defun clutch-jdbc--download-maven-driver (coords dest)
  "Download a Maven artifact at COORDS to DEST.
COORDS is \"group:artifact:version\" or \"group:artifact:version:classifier\"."
  (pcase-let ((`(,group ,artifact ,version ,classifier . ,_)
               (split-string coords ":")))
    (let* ((group-path (replace-regexp-in-string "\\." "/" group))
           (jar-name   (if classifier
                           (format "%s-%s-%s.jar" artifact version classifier)
                         (format "%s-%s.jar" artifact version)))
           (url        (format "https://repo1.maven.org/maven2/%s/%s/%s/%s"
                               group-path artifact version jar-name)))
      (message "Downloading %s from Maven Central..." coords)
      (url-copy-file url dest)
      (message "Downloaded driver to %s" dest))))

(defun clutch-jdbc--oracle-driver-symbol-p (driver)
  "Return non-nil for DRIVER symbols that use an Oracle JDBC jar."
  (memq driver '(oracle oracle-8 oracle-11)))

(defun clutch-jdbc--disable-conflicting-oracle-jars (selected-filename)
  "Remove Oracle JDBC jars that conflict with SELECTED-FILENAME.
Return non-nil when at least one conflicting jar was deleted."
  (let (deleted)
    (dolist (filename clutch-jdbc--oracle-driver-filenames)
      (unless (string-equal filename selected-filename)
        (let ((path (expand-file-name filename (clutch-jdbc--drivers-dir))))
          (when (file-exists-p path)
            (delete-file path)
            (setq deleted t)))))
    deleted))

(provide 'clutch-db-jdbc)
;;; clutch-db-jdbc.el ends here
