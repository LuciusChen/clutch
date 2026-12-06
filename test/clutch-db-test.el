;;; clutch-db-test.el --- ERT tests for database backends -*- lexical-binding: t; -*-

;; Author: Lucius Chen <chenyh572@gmail.com>
;; Maintainer: Lucius Chen <chenyh572@gmail.com>
;; URL: https://github.com/LuciusChen/clutch

;;; Commentary:

;; ERT tests for the clutch-db generic database interface.
;;
;; Unit tests run without a database server.
;; Native live tests require MySQL, PostgreSQL, MongoDB, and Redis.  The live runner
;; starts or reuses local containers, preferring Podman on Linux and OrbStack-backed
;; Docker on macOS:
;;   ./test/run-native-live-tests.sh
;;
;; Manual live setup:
;;   docker run -d -e MYSQL_ROOT_PASSWORD=test -p 127.0.0.1:55306:3306 mysql:8
;;   docker run -d -e POSTGRES_INITDB_ARGS=--auth-host=md5 -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:16 -c password_encryption=md5
;;   docker run -d -p 127.0.0.1:57017:27017 mongo:7
;;   docker run -d -p 127.0.0.1:56379:6379 redis:7-alpine
;;
;; Note: MySQL 8 defaults to `caching_sha2_password'.  The native mysql
;; client retries with TLS when the server requires a secure channel; local
;; container certificates are typically self-signed, so the MySQL live helpers
;; bind `mysql-tls-verify-server' to nil unless the test environment installs a
;; trusted CA.
;;
;; Run unit tests from the repository root:
;;   emacs --batch -Q -L . -L test -L ../mysql.el -L ~/repos/pgsql.el \
;;     --eval '(setq load-prefer-newer t)' \
;;     -l ert -l clutch-db-test \
;;     -f ert-run-tests-batch-and-exit
;;
;; Prefer ./test/run-native-live-tests.sh for native live coverage.

;;; Code:

(require 'cl-lib)
(require 'ert)
(require 'clutch-backend)
(require 'clutch-connection)
(require 'clutch-db-jdbc)
(require 'clutch-db-sqlite)
(require 'clutch-mongodb)
(require 'clutch-redis)
(require 'redis)
(require 'mongodb)
(require 'mysql)

(require 'pgsql)

;; `mysql-tls-verify-server' is defined in mysql.el; declare it
;; special here so local test bindings remain dynamic even before the backend
;; requires mysql.el.
(defvar mysql-tls-verify-server)
(defvar clutch-connection)
(defvar clutch-jdbc--error-details-by-conn)
(defvar clutch-jdbc--busy-request-ids)
(defvar clutch-db--foreground-connections)
(defvar mysql-type-long)
(defvar mysql-type-float)
(defvar mysql-type-double)
(defvar mysql-type-decimal)
(defvar mysql-type-longlong)
(defvar mysql-type-date)
(defvar mysql-type-time)
(defvar mysql-type-datetime)
(defvar mysql-type-timestamp)
(defvar mysql-type-blob)
(defvar mysql-type-json)
(defvar clutch-db-mysql--connection-params)
(defvar clutch-db-mysql-cancel-timeout-seconds)
(defvar clutch-db-pg--oid-bool)
(defvar auth-sources)
(defvar auth-source-do-cache)
(defvar clutch-db-test--live-name-counter 0
  "Counter used to generate isolated live database object names.")
(declare-function clutch-db-mysql--type-category "clutch-db-mysql" (type character-set))
(declare-function clutch-db-mysql--convert-columns "clutch-db-mysql" (columns))
(declare-function clutch-db-mysql-connect "clutch-db-mysql" (params))
(declare-function clutch-db-pg--ctid-identity "clutch-db-pg" (conn table))
(declare-function clutch-db-pg--type-category "clutch-db-pg" (oid))
(declare-function clutch-db-pg--column-details-row
                  "clutch-db-pg" (row pk-cols fks))
(declare-function clutch-db-pg--format-column-ddl "clutch-db-pg" (column))
(declare-function clutch-db-pg--result-columns "clutch-db-pg" (conn pg-columns))
(declare-function clutch-db-pg--wrap-result "clutch-db-pg" (conn result))
(declare-function clutch-db-pg--make-connection "clutch-db-pg" (&rest args))
(declare-function clutch-db-pg--make-xtdb-connection "clutch-db-pg" (&rest args))
(declare-function clutch-db-pg--xtdb-connection-p "clutch-db-pg" (object))
(declare-function clutch-db-pg-xtdb-connect "clutch-db-pg" (params))
(declare-function clutch-db-pg--connection-client "clutch-db-pg" (conn))
(declare-function clutch-db-pg--rewrite-param-sql "clutch-db-pg"
                  (sql &optional param-count))
(declare-function clutch-db-pg--typed-arguments "clutch-db-pg" (params))
(declare-function clutch-db-pg-connect "clutch-db-pg" (params))
(declare-function clutch-db-sqlite-connect "clutch-db-sqlite" (params))
(declare-function clutch--manual-backend-choices "clutch-connection" ())
(declare-function clutch--backend-display-name-from-params "clutch-connection" (params))
(declare-function clutch-open-connection "clutch-connection" (params))
(declare-function clutch--format-value "clutch-ui" (value))
(declare-function auth-source-forget-all-cached "auth-source" ())
(declare-function clutch-db-value-to-literal "clutch-backend"
                  (conn param &optional fallback-format-fn))
(declare-function make-mysql-conn "mysql" (&rest args))
(declare-function make-mysql-result "mysql" (&rest args))
(declare-function mysql-current-database "mysql" (conn))
(declare-function mysql-connection-id "mysql" (conn))
(declare-function sqlite-available-p "sqlite" ())

;;;; Test configuration

(defvar clutch-db-test-mysql-host "127.0.0.1")
(defvar clutch-db-test-mysql-port 3306)
(defvar clutch-db-test-mysql-user "root")
(defvar clutch-db-test-mysql-password nil)
(defvar clutch-db-test-mysql-database "mysql")

(defvar clutch-db-test-pg-host "127.0.0.1")
(defvar clutch-db-test-pg-port 5432)
(defvar clutch-db-test-pg-user "postgres")
(defvar clutch-db-test-pg-password nil)
(defvar clutch-db-test-pg-database "postgres")

(defvar clutch-db-test-mongodb-live-enabled nil
  "Non-nil enables native MongoDB live tests.")
(defvar clutch-db-test-mongodb-url nil
  "MongoDB URI for native MongoDB live tests.")
(defvar clutch-db-test-mongodb-host "127.0.0.1"
  "Host for native MongoDB live tests.")
(defvar clutch-db-test-mongodb-port 27017
  "Port for native MongoDB live tests.")
(defvar clutch-db-test-mongodb-user nil
  "User for native MongoDB live tests.")
(defvar clutch-db-test-mongodb-password nil
  "Password for native MongoDB live tests.")
(defvar clutch-db-test-mongodb-database "clutch_test"
  "Database name for native MongoDB live tests.")
(defvar clutch-db-test-mongodb-auth-database nil
  "Authentication database for native MongoDB live tests.")
(defvar clutch-db-test-mongodb-props nil
  "Additional URI query properties for native MongoDB live tests.")

(defvar clutch-db-test-redis-live-enabled nil
  "Non-nil enables Redis live tests.")
(defvar clutch-db-test-redis-host "127.0.0.1"
  "Host for Redis live tests.")
(defvar clutch-db-test-redis-port 6379
  "Port for Redis live tests.")
(defvar clutch-db-test-redis-user nil
  "User for Redis live tests.")
(defvar clutch-db-test-redis-password nil
  "Password for Redis live tests.")
(defvar clutch-db-test-redis-database 0
  "Logical database for Redis live tests.")

(defconst clutch-db-test--pg-oid-bytea 17)
(defconst clutch-db-test--pg-oid-int8 20)
(defconst clutch-db-test--pg-oid-int4 23)
(defconst clutch-db-test--pg-oid-json 114)
(defconst clutch-db-test--pg-oid-float8 701)
(defconst clutch-db-test--pg-oid-int4-array 1007)
(defconst clutch-db-test--pg-oid-date 1082)
(defconst clutch-db-test--pg-oid-time 1083)
(defconst clutch-db-test--pg-oid-timestamp 1114)
(defconst clutch-db-test--pg-oid-timestamptz 1184)
(defconst clutch-db-test--pg-oid-numeric 1700)
(defconst clutch-db-test--pg-oid-jsonb 3802)

(defun clutch-db-test--make-pg-client (&rest params)
  "Return a fake pgsql.el client carrying PARAMS."
  (let ((database (or (plist-get params :database)
                      (plist-get params :dbname)
                      "test")))
    (list :host (or (plist-get params :host) "localhost")
          :port (or (plist-get params :port) 5432)
          :user (plist-get params :user)
          :database database
          :transaction-status 'idle)))

(defun clutch-db-test--make-pg-connection (&rest params)
  "Return a PostgreSQL adapter connection backed by fake PARAMS."
  (require 'clutch-db-pg)
  (clutch-db-pg--make-connection
   :client (apply #'clutch-db-test--make-pg-client params)))

(cl-defstruct (clutch-db-test--pg-result
               (:constructor clutch-db-test--make-pg-result
                             (&key columns rows command-tag affected-rows notices))
               (:copier nil))
  "Test-owned stand-in for values exposed by pgsql.el result accessors."
  columns
  rows
  command-tag
  affected-rows
  notices)

(defmacro clutch-db-test--with-pgsql-results (&rest body)
  "Run BODY with pgsql.el public result accessors serving test fakes."
  (declare (indent 0) (debug t))
  `(cl-letf (((symbol-function 'pgsql-result-columns)
              #'clutch-db-test--pg-result-columns)
             ((symbol-function 'pgsql-result-rows)
              #'clutch-db-test--pg-result-rows)
             ((symbol-function 'pgsql-result-affected-rows)
              #'clutch-db-test--pg-result-affected-rows)
             ((symbol-function 'pgsql-result-command-tag)
              #'clutch-db-test--pg-result-command-tag)
             ((symbol-function 'pgsql-result-notices)
              #'clutch-db-test--pg-result-notices))
     ,@body))

(defmacro clutch-db-test--with-pgsql-client (&rest body)
  "Run BODY with pgsql.el public APIs serving test-owned fakes."
  (declare (indent 0) (debug t))
  `(clutch-db-test--with-pgsql-results
     (cl-letf (((symbol-function 'pgsql-transaction-status)
                (lambda (client) (plist-get client :transaction-status)))
               ((symbol-function 'pgsql-user)
                (lambda (client) (plist-get client :user)))
               ((symbol-function 'pgsql-host)
                (lambda (client) (plist-get client :host)))
               ((symbol-function 'pgsql-port)
                (lambda (client) (plist-get client :port)))
               ((symbol-function 'pgsql-database)
                (lambda (client) (plist-get client :database))))
       ,@body)))

(defmacro clutch-db-test--with-time-zone (zone &rest body)
  "Run BODY with Emacs's local time zone set to ZONE."
  (declare (indent 1) (debug t))
  `(unwind-protect
       (progn (set-time-zone-rule ,zone) ,@body)
     (set-time-zone-rule (getenv "TZ"))))

(defun clutch-db-test--live-name (prefix)
  "Return an isolated live database object name using PREFIX."
  (format "%s_%d_%d"
          prefix
          (emacs-pid)
          (cl-incf clutch-db-test--live-name-counter)))

(defmacro clutch-db-test--with-local-mysql-tls (&rest body)
  "Run BODY with MySQL TLS verification disabled for local self-signed certs."
  (declare (indent 0))
  `(progn
     (require 'mysql)
     (cl-letf (((symbol-value 'mysql-tls-verify-server) nil))
       ,@body)))

(defmacro clutch-db-test--with-immediate-idle-metadata (scheduled-var &rest body)
  "Run BODY with idle metadata work executing immediately.
Capture the scheduled idle timer shape in SCHEDULED-VAR and treat the
connection as live and not busy."
  (declare (indent 1))
  `(cl-letf (((symbol-function 'run-with-idle-timer)
              (lambda (secs repeat fn &rest args)
                (setq ,scheduled-var (list secs repeat))
                (apply fn args)
                'fake-timer))
             ((symbol-function 'clutch-db-busy-p)
              (lambda (_conn) nil))
             ((symbol-function 'clutch-db-live-p)
              (lambda (_conn) t)))
     ,@body))

(defun clutch-db-test--write-authinfo-profile (path profile fields)
  "Write a temporary authinfo PATH for PROFILE with alternating FIELDS."
  (with-temp-file path
    (insert "machine " profile)
    (cl-loop for (key value) on fields by #'cddr
             do (insert " " (format "%s" key) " " (format "%s" value)))
    (insert "\n")))

(defmacro clutch-db-test--with-authinfo-profile (profile fields &rest body)
  "Bind auth-source to a temporary authinfo PROFILE with FIELDS."
  (declare (indent 2))
  `(let ((authinfo-file (make-temp-file "clutch-authinfo-profile-")))
     (unwind-protect
         (let ((auth-sources (list authinfo-file))
               (auth-source-do-cache nil))
           (clutch-db-test--write-authinfo-profile
            authinfo-file ,profile ,fields)
           (auth-source-forget-all-cached)
           ,@body)
       (auth-source-forget-all-cached)
       (ignore-errors
         (delete-file authinfo-file)))))

(defmacro clutch-db-test--with-authinfo-profile-conn
    (conn-var profile-prefix fields params &rest body)
  "Bind CONN-VAR to a connection built from an authinfo profile.
PROFILE-PREFIX names the temporary profile, FIELDS are written to
authinfo, and PARAMS are explicit connection parameters."
  (declare (indent 4))
  (let ((profile-var (make-symbol "profile")))
    `(let ((,profile-var (format "clutch-live/%s"
                                  (make-temp-name ,profile-prefix))))
       (clutch-db-test--with-authinfo-profile
           ,profile-var ,fields
         (let ((,conn-var (clutch-open-connection
                           (append ,params
                                   (list :profile-entry ,profile-var)))))
           (unwind-protect
               (progn ,@body)
             (clutch-db-disconnect ,conn-var)))))))

(defmacro clutch-db-test--with-jdbc-temp-dir (var prefix &rest body)
  "Bind VAR and `clutch-jdbc-agent-dir' to a temporary directory."
  (declare (indent 2) (debug (symbolp form body)))
  `(let* ((,var (make-temp-file ,prefix t))
          (clutch-jdbc-agent-dir ,var))
     (unwind-protect
         (progn ,@body)
       (delete-directory ,var t))))

(defmacro clutch-db-test--with-temp-sqlite (conn-var prefix &rest body)
  "Bind CONN-VAR to a temporary SQLite database named with PREFIX."
  (declare (indent 2))
  `(let* ((db-file (make-temp-file ,prefix nil ".db"))
          (,conn-var (clutch-db-sqlite-connect (list :database db-file))))
     (unwind-protect
         (progn ,@body)
       (clutch-db-disconnect ,conn-var)
       (ignore-errors (delete-file db-file)))))

;;;; Unit tests — connection parameter normalization

(ert-deftest clutch-db-test-normalize-connect-params-tls-options ()
  "Backend TLS options should normalize to adapter-native connection params."
  (require 'clutch-db-pg)
  (dolist (case '((pg-require clutch-db-pg--normalize-connect-params
                   (:host "127.0.0.1" :tls t)
                   ((:sslmode . require))
                   (:tls) nil)
                  (pg-prefer clutch-db-pg--normalize-connect-params
                   (:host "127.0.0.1" :sslmode "prefer")
                   ((:sslmode . prefer))
                   (:tls) nil)
                  (pg-unsupported clutch-db-pg--normalize-connect-params
                   (:host "127.0.0.1" :sslmode verify-ca)
                   nil nil clutch-db-error)))
    (pcase-let ((`(,label ,normalize-fn ,input ,expected ,absent ,error-type) case))
      (ert-info ((format "case: %s" label))
        (if error-type
            (should-error (funcall normalize-fn
                                   (clutch-db--reject-removed-connect-params input))
                          :type error-type)
          (let ((params (funcall normalize-fn
                                 (clutch-db--reject-removed-connect-params input))))
            (dolist (pair expected)
              (should (eq (plist-get params (car pair)) (cdr pair))))
            (dolist (key absent)
              (should-not (plist-member params key)))))))))

(ert-deftest clutch-db-test-pg-source-table-names-fold-as-postgresql-does ()
  "A PostgreSQL source table should be named as PostgreSQL stores it.
An unquoted name folds to lower case and a quoted one keeps its case."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-pg--make-connection :client 'fake-pgsql-client)))
    (pcase-dolist (`(,token ,name ,schema)
                   '(("People" "people" nil)
                     ("ÉTAT" "État" nil)
                     ("Other.People" "people" "other")
                     ("\"Other\".\"People\"" "People" "Other")
                     ("other.\"MiXed\"" "MiXed" "other")))
      (ert-info (token)
        (should (equal (clutch-db--source-table-name conn token) name))
        (should (equal (clutch-db--source-table-schema conn token) schema)))))
  (dolist (schema '(nil "pg_temp" "Team's"))
    (let ((sql (clutch-db-pg--relation "People" schema)))
      (if (member schema '(nil "pg_temp"))
          (should (equal sql (format "pg_catalog.to_regclass('%s\"People\"')"
                                     (if schema "pg_temp." ""))))
        (should (string-search "n.nspname = 'Team''s' AND c.relname = 'People'" sql))
        (should (string-search "has_schema_privilege" sql))))))

(ert-deftest clutch-db-test-pg-param-rewrite-skips-quoted-identifiers ()
  "PostgreSQL parameter rewriting should ignore quoted identifier text."
  (require 'clutch-db-pg)
  (should (equal (clutch-db-pg--rewrite-param-sql
                  "SELECT \"?\", ?")
                 "SELECT \"?\", $1")))

(ert-deftest clutch-db-test-pg-param-rewrite-spares-jsonb-operators ()
  "PostgreSQL rewriting must leave jsonb operators and dollar bodies alone.
A rewritten operator shifts every later parameter to the wrong position,
and a `?' inside a dollar-quoted function body is part of the body."
  (require 'clutch-db-pg)
  (should (equal (clutch-db-pg--rewrite-param-sql
                  "SELECT * FROM t WHERE d ?| x AND d ?& y AND d ?? 'k' AND id = ?"
                  1)
                 "SELECT * FROM t WHERE d ?| x AND d ?& y AND d ? 'k' AND id = $1"))
  (should (equal (clutch-db-pg--rewrite-param-sql
                  "CREATE FUNCTION f() AS $body$ SELECT '?'; $body$ WHERE a = ? OR b IN (?, ?)"
                  3)
                 "CREATE FUNCTION f() AS $body$ SELECT '?'; $body$ WHERE a = $1 OR b IN ($2, $3)"))
  ;; A bare `?' meant as the jsonb operator makes the counts disagree, which
  ;; must fail loudly instead of binding parameters to the wrong slots.
  (should-error (clutch-db-pg--rewrite-param-sql "SELECT d ? 'k' FROM t" 0)
                :type 'clutch-db-error))

(ert-deftest clutch-db-test-normalize-connect-params-rejects-removed-read-timeout ()
  "Removed connection timeout aliases should fail before reaching adapters."
  (should-error
   (clutch-db--reject-removed-connect-params
    '(:host "127.0.0.1" :read-timeout 5))
   :type 'user-error))

(ert-deftest clutch-db-test-redis-query-mapping-contract ()
  "Redis query results should map command responses to result grids."
  :tags '(:smoke)
  (let ((conn (make-clutch-redis-conn :client 'redis-client)))
    (cl-letf (((symbol-function 'redis-command)
               (lambda (client command &rest args)
                 (should (eq client 'redis-client))
                 (pcase (cons command args)
                   (`("HGETALL" "user:1")
                    (mapcar (lambda (text)
                              (encode-coding-string text 'utf-8 t))
                            '("name" "Ada" "tier" "pro")))
                   (`("HRANDFIELD" "user:1" "2" "WITHVALUES")
                    (mapcar (lambda (text)
                              (encode-coding-string text 'utf-8 t))
                            '("name" "Ada" "tier" "pro")))
                   (`("ZRANGE" "leaders" "0" "-1")
                    (mapcar (lambda (text)
                              (encode-coding-string text 'utf-8 t))
                            '("ada" "grace")))
                   (`("ZRANGE" "leaders" "0" "-1" "WITHSCORES")
                    (mapcar (lambda (text)
                              (encode-coding-string text 'utf-8 t))
                            '("ada" "10" "grace" "8")))
                   (_ (ert-fail "Unexpected Redis command"))))))
      (dolist (case '(("HGETALL user:1"
                       ("field" "value")
                       (("name" "Ada") ("tier" "pro")))
                      ("ZRANGE leaders 0 -1"
                       ("index" "value")
                       ((0 "ada") (1 "grace")))
                      ("HRANDFIELD user:1 2 WITHVALUES"
                       ("field" "value")
                       (("name" "Ada") ("tier" "pro")))
                      ("ZRANGE leaders 0 -1 WITHSCORES"
                       ("member" "score")
                       (("ada" "10") ("grace" "8")))))
        (pcase-let ((`(,query ,expected-columns ,expected-rows) case))
          (ert-info ((format "query: %s" query))
            (let ((result (clutch-db-query conn query)))
              (should (equal (clutch-db-result-column-names
                              (clutch-db-result-columns result))
                             expected-columns))
              (should (equal (clutch-db-result-rows result)
                             expected-rows)))))))))

(ert-deftest clutch-db-test-redis-empty-scan-preserves-continuation-cursor ()
  "An empty nonterminal SCAN batch should still expose its next cursor."
  (let ((conn (make-clutch-redis-conn :client 'redis-client)))
    (cl-letf (((symbol-function 'redis-command)
               (lambda (&rest _args) '("7" nil))))
      (let ((result (clutch-db-query conn "SSCAN user:1 0 COUNT 25")))
        (should (equal (clutch-db-result-column-names
                        (clutch-db-result-columns result))
                       '("cursor" "value")))
        (should (equal (clutch-db-result-rows result)
                       '(("7" nil))))))))

(ert-deftest clutch-db-test-redis-scan-keys-iterates-cursors ()
  "Redis key discovery should use SCAN until cursor returns to zero."
  (let ((conn (make-clutch-redis-conn :client 'redis-client))
        calls)
    (cl-letf (((symbol-function 'redis-command)
               (lambda (_client command cursor &rest args)
                 (push (list command cursor args) calls)
                 (pcase cursor
                   ("0" (list (encode-coding-string "7" 'utf-8 t)
                              (list (encode-coding-string "alpha" 'utf-8 t))))
                   ("7" (list (encode-coding-string "0" 'utf-8 t)
                              (list (encode-coding-string "beta" 'utf-8 t))))
                   (_ (ert-fail "Unexpected cursor"))))))
      (should (equal (clutch-db-list-tables conn) '("alpha" "beta")))
      (should (equal (nreverse calls)
                     '(("SCAN" "0" ("COUNT" 1000))
                       ("SCAN" "7" ("COUNT" 1000))))))))

(ert-deftest clutch-db-test-redis-browseable-snapshot-scans-once ()
  "Redis object discovery should not duplicate its initial bounded SCAN."
  (let ((conn (make-clutch-redis-conn :client (make-redis-conn)))
        calls)
    (cl-letf (((symbol-function 'redis-command)
               (lambda (_client command cursor &rest args)
                 (push (list command cursor args) calls)
                 '("0" ("alpha")))))
      (should
       (equal (clutch-db-browseable-object-entries conn)
              '((:name "alpha" :schema "0" :type "KEY"))))
      (should (equal calls '(("SCAN" "0" ("COUNT" 1000))))))))

(ert-deftest clutch-db-test-redis-scan-keys-is-bounded-and-deduplicated ()
  "Redis discovery should stop at its cap and ignore repeated SCAN keys."
  (let ((conn (make-clutch-redis-conn :client 'redis-client))
        (clutch-redis-key-discovery-limit 2)
        calls)
    (cl-letf (((symbol-function 'redis-command)
               (lambda (_client _command cursor &rest _args)
                 (push cursor calls)
                 (pcase cursor
                   ("0" (list "7" '("alpha" "alpha")))
                   ("7" (list "9" '("beta" "gamma")))
                   (_ (ert-fail "Discovery continued past its configured cap")))))
              ((symbol-function 'message) #'ignore))
      (should (equal (clutch-db-list-tables conn) '("alpha" "beta")))
      (should (equal (nreverse calls) '("0" "7"))))))

(ert-deftest clutch-db-test-redis-scan-keys-bounds-empty-batches ()
  "Sparse prefix discovery should stop at its SCAN round-trip budget."
  (let ((conn (make-clutch-redis-conn :client 'redis-client))
        (clutch-redis--key-discovery-max-scan-batches 2)
        calls
        notice)
    (cl-letf (((symbol-function 'redis-command)
               (lambda (_client command cursor &rest _args)
                 (pcase command
                   ("SCAN"
                    (push cursor calls)
                    (pcase cursor
                      ("0" '("7" nil))
                      ("7" '("9" nil))
                      (_ (ert-fail "Discovery exceeded its SCAN budget"))))
                   (_ (ert-fail "Unexpected Redis command")))))
              ((symbol-function 'message)
               (lambda (format-string &rest args)
                 (setq notice (apply #'format format-string args)))))
      (should-not (clutch-db-search-table-entries conn "rare:"))
      (should (equal (nreverse calls) '("0" "7")))
      (should (string-match-p "stopped after 2 SCAN batches" notice)))))

(ert-deftest clutch-db-test-redis-find-exact-key-without-scan ()
  "Present and missing exact keys should need only one EXISTS command."
  (pcase-dolist (`(,key ,exists ,expected)
                 '(("remote:key" 1 (:name "remote:key" :schema "0" :type "KEY"))
                   ("missing:key" 0 nil)))
    (ert-info ((format "key: %s" key))
      (let ((conn (make-clutch-redis-conn :client (make-redis-conn)))
            calls)
        (cl-letf (((symbol-function 'redis-command)
                   (lambda (_client command &rest args)
                     (push (cons command args) calls)
                     (if (equal command "EXISTS") exists
                       (ert-fail "Exact lookup unexpectedly scanned keys")))))
          (should (equal (clutch-db-find-table-entry conn key) expected))
          (should (equal calls (list (list "EXISTS" key)))))))))

(ert-deftest clutch-db-test-redis-prefix-search-keeps-sibling-keys ()
  "Redis prefix search should not collapse to an existing exact key."
  (let ((conn (make-clutch-redis-conn :client (make-redis-conn)))
        calls)
    (cl-letf (((symbol-function 'redis-command)
               (lambda (_client command &rest args)
                 (push (cons command args) calls)
                 (pcase command
                   ("SCAN" '("0" ("cache" "cache:1")))
                   (_ (ert-fail "Prefix search used a non-SCAN command"))))))
      (should
       (equal (clutch-db-search-table-entries conn "cache")
              '((:name "cache" :schema "0" :type "KEY")
                (:name "cache:1" :schema "0" :type "KEY"))))
      (should
       (equal calls '(("SCAN" "0" "MATCH" "cache*" "COUNT" 1000)))))))

(ert-deftest clutch-db-test-redis-key-entry-metadata-includes-value-type ()
  "Redis key metadata should include the value type for annotations."
  (let ((conn (make-clutch-redis-conn :client (make-redis-conn))))
    (cl-letf (((symbol-function 'redis-command)
               (lambda (_client command &rest args)
                 (pcase (cons command args)
                   (`("SCAN" "0" "COUNT" 1000)
                    (list (encode-coding-string "0" 'utf-8 t)
                          (mapcar (lambda (text)
                                    (encode-coding-string text 'utf-8 t))
                                  '("user:1" "jobs"))))
                   (`("TYPE" "user:1")
                    (encode-coding-string "hash" 'utf-8 t))
                   (`("TYPE" "jobs")
                    (encode-coding-string "list" 'utf-8 t))
                   (_ (ert-fail "Unexpected Redis command"))))))
      (let ((entries (clutch-db-list-table-entries conn)))
        (should (equal entries
                       '((:name "user:1" :schema "0" :type "KEY")
                         (:name "jobs" :schema "0" :type "KEY"))))
        (should (equal (clutch-db-object-entry-metadata conn (car entries))
                       '(:name "user:1" :schema "0" :type "KEY"
                         :value-type "HASH")))
        (should (equal (clutch-db-object-entry-metadata conn (cadr entries))
                       '(:name "jobs" :schema "0" :type "KEY"
                         :value-type "LIST")))))))

(ert-deftest clutch-db-test-redis-object-browse-query-is-type-aware ()
  "Redis key browsing should choose a read command from the key type."
  (let ((conn (make-clutch-redis-conn :client 'redis-client))
        (clutch-redis-browse-limit 25))
    (dolist (case '(("hash" . "HRANDFIELD \"user:1\" 25 WITHVALUES")
                    ("list" . "LRANGE \"user:1\" 0 24")
                    ("set" . "SRANDMEMBER \"user:1\" 25")
                    ("zset" . "ZRANGE \"user:1\" 0 24 WITHSCORES")
                    ("stream" . "XRANGE \"user:1\" - + COUNT 25")))
      (cl-letf (((symbol-function 'redis-command)
                 (lambda (_client command key)
                   (should (equal command "TYPE"))
                   (should (equal key "user:1"))
                   (encode-coding-string (car case) 'utf-8 t))))
        (should (equal (clutch-db-object-browse-query
                        conn '(:name "user:1" :type "KEY"))
                       (cdr case)))))))

(ert-deftest clutch-db-test-jdbc-fetch-all-contract ()
  "JDBC fetch-all should preserve rows and map the query timeout."
  (ert-info ("preserves batch order")
    (let ((batches '((:rows (("alpha" 17) ("beta" 23)) :done nil)
                     (:rows (("omega" -9)) :done t)))
          (conn (make-clutch-jdbc-conn :params '(:rpc-timeout 30))))
      (cl-letf (((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                ((symbol-function 'clutch-jdbc--rpc-on-conn)
                 (lambda (_conn op params &optional _timeout-seconds)
                   (should (equal op "fetch"))
                   (should (= (alist-get 'cursor-id params) 9))
                   (pop batches))))
        (should (equal (clutch-jdbc--fetch-all conn 9)
                       '(("alpha" 17) ("beta" 23) ("omega" -9)))))))
  (ert-info ("maps query timeout through fetch RPC")
    (let ((conn (make-clutch-jdbc-conn :params '(:rpc-timeout 15
                                                 :query-timeout 16)))
          captured-op captured-params)
      (cl-letf (((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                ((symbol-function 'clutch-jdbc--rpc-on-conn)
                 (lambda (_conn op params &optional _timeout-seconds)
                   (setq captured-op op
                         captured-params params)
                   '(:rows nil :done t))))
        (should (equal (clutch-jdbc--fetch-all conn 9) nil))
        (should (equal captured-op "fetch"))
        (should (= (alist-get 'cursor-id captured-params) 9))
        (should (= (alist-get 'query-timeout-seconds captured-params) 10)))))
  (ert-info ("fetches within the RPC budget when the connection has no limit")
    (let ((conn (make-clutch-jdbc-conn :params '(:rpc-timeout 15)))
          captured-params)
      (cl-letf (((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                ((symbol-function 'clutch-jdbc--rpc-on-conn)
                 (lambda (_conn _op params &optional _timeout-seconds)
                   (setq captured-params params)
                   '(:rows nil :done t))))
        (clutch-jdbc--fetch-all conn 9)
        (should (= (alist-get 'query-timeout-seconds captured-params) 10)))))
  (ert-info ("rejects an invalid fetch-size before RPC")
    (let ((conn (make-clutch-jdbc-conn :params '(:rpc-timeout 9))))
      (cl-letf (((symbol-function 'clutch-jdbc--rpc-on-conn)
                 (lambda (&rest _args)
                   (ert-fail "Invalid fetch-size reached the agent"))))
        (dolist (clutch-jdbc-fetch-size '(0 10001 1.5))
          (should-error (clutch-jdbc--fetch-all conn 9)
                        :type 'user-error)
          (should-error (clutch-jdbc--execute-rpc
                         conn "execute" '((sql . "SELECT 1")))
                        :type 'user-error))))))

(ert-deftest clutch-db-test-jdbc-connect-timeout-contract ()
  "JDBC connect should keep explicit and default timeout phases separate."
  (ert-info ("explicit timeouts, query timeout from its default")
    (let ((clutch-jdbc-oracle-manual-commit t)
          (clutch-jdbc-validate-after-idle-seconds 123)
          (clutch-query-timeout-seconds 88)
          captured-op captured-params captured-timeout)
      (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
                ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                ((symbol-function 'clutch-jdbc--rpc)
                 (lambda (_conn op params &optional timeout-seconds)
                   (setq captured-op op
                         captured-params params
                         captured-timeout timeout-seconds)
                   '(:conn-id 7))))
        (let ((conn (clutch-db-jdbc-connect
                     'oracle
                     '(:host "db"
                       :port 1521
                       :database "svc"
                       :user "scott"
                       :password "tiger"
                       :connect-timeout 7
                       :read-idle-timeout 23
                       :rpc-timeout 41))))
          (should (equal captured-op "connect"))
          (should (= captured-timeout 41))
          (should (equal (alist-get 'driver-class captured-params)
                         "oracle.jdbc.OracleDriver"))
          (should (eq (alist-get 'auto-commit captured-params)
                      clutch-jdbc--json-false))
          (should (= (alist-get 'connect-timeout-seconds captured-params) 7))
          (should (= (alist-get 'network-timeout-seconds captured-params) 23))
          (should (= (alist-get 'validate-after-idle-seconds captured-params)
                     123))
          (should (= (plist-get (clutch-jdbc-conn-params conn) :rpc-timeout) 41))
          (should (= (plist-get (clutch-jdbc-conn-params conn) :query-timeout)
                     88))
          (should (= (clutch-jdbc-conn-conn-id conn) 7))))))
  (ert-info ("default timeouts")
    (let ((clutch-connect-timeout-seconds 10)
          (clutch-read-idle-timeout-seconds 30)
          (clutch-query-timeout-seconds 20)
          (clutch-jdbc-rpc-timeout-seconds 41)
          captured-timeout captured-params conn)
      (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
                ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                ((symbol-function 'clutch-jdbc--rpc)
                 (lambda (_conn _op params &optional timeout-seconds)
                   (setq captured-params params
                         captured-timeout timeout-seconds)
                   '(:conn-id 7))))
        (setq conn
              (clutch-db-jdbc-connect
               'oracle
               '(:host "db" :port 1521 :database "svc"
                 :user "scott" :password "tiger")))
        (should (= captured-timeout 41))
        (should (equal (alist-get 'driver-class captured-params)
                       "oracle.jdbc.OracleDriver"))
        (should (= (alist-get 'connect-timeout-seconds captured-params) 10))
        (should (= (alist-get 'network-timeout-seconds captured-params) 30))
        (should (= (plist-get (clutch-jdbc-conn-params conn) :connect-timeout)
                   10))
        (should (= (plist-get (clutch-jdbc-conn-params conn) :read-idle-timeout)
                   30))
        (should (= (plist-get (clutch-jdbc-conn-params conn) :query-timeout)
                   20))
        (should (= (plist-get (clutch-jdbc-conn-params conn) :rpc-timeout)
                   41)))))
  (ert-info ("invalid idle validation intervals")
    (dolist (value '(-1 1.5 "300"))
      (let ((clutch-jdbc-validate-after-idle-seconds value))
        (should-error
         (clutch-db-jdbc-connect
          'oracle
          '(:host "db" :port 1521 :database "svc"
            :user "scott" :password "tiger"))
         :type 'user-error)))))

(ert-deftest clutch-db-test-jdbc-connect-autocommit-contract ()
  "JDBC connect should send the expected default auto-commit flag."
  (dolist (case '((:label "sqlserver default"
                   :oracle-manual-commit t
                   :driver sqlserver
                   :reply (:catalog "app")
                   :params (:host "db" :port 1433 :database "app"
                            :user "sa" :password "secret")
                   :driver-class "com.microsoft.sqlserver.jdbc.SQLServerDriver"
                   :auto-commit t)
                  (:label "oracle global override"
                   :oracle-manual-commit nil
                   :driver oracle
                   :params (:host "db" :port 1521 :database "svc"
                            :user "scott" :password "tiger")
                   :driver-class "oracle.jdbc.OracleDriver"
                   :auto-commit t)))
    (ert-info ((format "case: %s" (plist-get case :label)))
      (let ((clutch-jdbc-oracle-manual-commit
             (plist-get case :oracle-manual-commit))
            captured-params)
        (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
                  ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                  ((symbol-function 'clutch-jdbc--rpc)
                   (lambda (_conn _op params &optional _timeout-seconds)
                     (setq captured-params params)
                     (append '(:conn-id 8) (plist-get case :reply)))))
          (clutch-db-jdbc-connect
           (plist-get case :driver)
           (plist-get case :params))
          (should (equal (alist-get 'driver-class captured-params)
                         (plist-get case :driver-class)))
          (should (eq (alist-get 'auto-commit captured-params)
                      (plist-get case :auto-commit))))))))

(ert-deftest clutch-db-test-jdbc-connect-sql-interface-mongodb-contract ()
  "MongoDB SQL Interface JDBC should be a surface on the MongoDB backend."
  (let (captured-params conn)
    (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
              ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn _op params &optional _timeout-seconds)
                 (setq captured-params params)
                 '(:conn-id 10))))
      (setq conn
            (clutch-db-jdbc-connect
             'mongodb
             '(:host "cluster0.a.query.mongodb.net"
               :port 27017
               :database "analytics"
               :surface sql-interface
               :auth-database "admin"
               :user "reporter"
               :password "secret"
               :props (("loglevel" . "SEVERE")))))
      (should (equal (alist-get 'url captured-params)
                     "jdbc:mongodb://cluster0.a.query.mongodb.net:27017/admin"))
      (should (equal (alist-get 'driver-class captured-params)
                     "com.mongodb.jdbc.MongoDriver"))
      (should (equal (alist-get 'props captured-params)
                     '(("database" . "analytics")
                       ("loglevel" . "SEVERE"))))
      (should (eq (alist-get 'auto-commit captured-params) t))
      (should (eq (clutch-jdbc-conn-driver conn) 'mongodb))
      (should (eq (plist-get (clutch-jdbc-conn-params conn) :driver)
                  'mongodb))
      (should (eq (plist-get (clutch-jdbc-conn-params conn) :surface)
                  'sql-interface))
      (should (eq (clutch-db-backend-key conn) 'mongodb))
      (should (equal (clutch-db-display-name conn) "MongoDB"))
      (setq captured-params nil)
      (clutch-db-jdbc-connect
       'mongodb
       '(:url "jdbc:mongodb://cluster0.a.query.mongodb.net/admin"
         :database "analytics"
         :surface sql-interface
         :user "reporter"
         :password "secret"))
      (should (equal (alist-get 'props captured-params)
                     '(("database" . "analytics"))))
      (should (equal (alist-get 'driver-class captured-params)
                     "com.mongodb.jdbc.MongoDriver"))
      (should (eq (alist-get 'auto-commit captured-params) t))
      (let ((err (should-error
                  (clutch-db-jdbc-connect
                   'mongodb
                   '(:host "127.0.0.1"
                     :port 27017
                     :database "app"))
                  :type 'clutch-db-error)))
        (should (string-match-p "native mongodb backend"
                                (error-message-string err))))
      (let ((err (should-error
                  (clutch-db-jdbc-connect
                   'mongodb
                   '(:host "cluster0.a.query.mongodb.net"
                     :surface sql-interface
                     :user "reporter"))
                  :type 'clutch-db-error)))
        (should (string-match-p "require :database"
                                (error-message-string err)))))))

(ert-deftest clutch-db-test-jdbc-query-timeout-contract ()
  "JDBC queries Emacs waits for should send a timeout inside the RPC budget."
  (dolist (case '((:label "clamps past rpc margin"
                   :conn-id 4 :rpc-timeout 15 :query-timeout 16
                   :sent-timeout 10 :affected-rows 1
                   :sql "delete from t")
                  (:label "keeps timeout within margin"
                   :conn-id 5 :rpc-timeout 15 :query-timeout 8
                   :sent-timeout 8 :affected-rows 0
                   :sql "delete from t where 1=0")
                  (:label "clamps to rpc minus five"
                   :conn-id 6 :rpc-timeout 30 :query-timeout 30
                   :sent-timeout 25 :affected-rows 1
                   :sql "update t set x = 1")
                  (:label "no limit still waits within the budget"
                   :conn-id 7 :rpc-timeout 30 :query-timeout nil
                   :sent-timeout 25 :affected-rows 0
                   :sql "delete from t where 1=0")
                  (:label "zero still waits within the budget"
                   :conn-id 8 :rpc-timeout 3 :query-timeout 0
                   :sent-timeout 1 :affected-rows 0
                   :sql "delete from t where 1=0")))
    (ert-info ((format "case: %s" (plist-get case :label)))
      (let ((conn (make-clutch-jdbc-conn
                   :conn-id (plist-get case :conn-id)
                   :params (list :rpc-timeout (plist-get case :rpc-timeout)
                                 :query-timeout
                                 (plist-get case :query-timeout))))
            captured-op
            captured-params)
        (cl-letf (((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                  ((symbol-function 'clutch-jdbc--rpc-on-conn)
                   (lambda (_conn op params &optional _timeout-seconds)
                     (setq captured-op op
                           captured-params params)
                     (list :type "dml"
                           :affected-rows
                           (plist-get case :affected-rows)))))
          (let ((result (clutch-db-query conn (plist-get case :sql))))
            (should (equal captured-op "execute"))
            (should (= (alist-get 'query-timeout-seconds captured-params)
                       (plist-get case :sent-timeout)))
            (should (= (clutch-db-result-affected-rows result)
                       (plist-get case :affected-rows)))))))))

(ert-deftest clutch-db-test-jdbc-async-query-timeout-contract ()
  "JDBC statements nothing waits for should send their limit as is, else 0."
  (dolist (case '((:label "no limit" :query-timeout nil :sent-timeout 0)
                  (:label "zero" :query-timeout 0 :sent-timeout 0)
                  (:label "limit past the rpc budget"
                   :query-timeout 16 :sent-timeout 16)))
    (ert-info ((format "case: %s" (plist-get case :label)))
      (let ((conn (make-clutch-jdbc-conn
                   :process 'fake-proc :conn-id 7
                   :params (list :driver 'jdbc :rpc-timeout 15
                                 :query-timeout
                                 (plist-get case :query-timeout))))
            (clutch-jdbc--agent-process 'fake-proc)
            (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
            (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
            (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
            captured-params)
        (puthash 7 conn clutch-jdbc--connections-by-id)
        (cl-letf (((symbol-function 'process-live-p) (lambda (_proc) t))
                  ((symbol-function 'clutch-jdbc--send)
                   (lambda (_op params)
                     (setq captured-params params)
                     41)))
          (should (clutch-db-query-async conn "select 1" #'ignore))
          (should (= (alist-get 'query-timeout-seconds captured-params)
                     (plist-get case :sent-timeout))))))))

(ert-deftest clutch-db-test-jdbc-manual-commit-p ()
  "JDBC manual-commit defaults should follow driver and global settings."
  (dolist (case '((oracle-default t (:driver oracle :user "scott") t)
                  (sqlserver-default t (:driver sqlserver :user "sa") nil)
                  (oracle-global-override nil (:driver oracle :user "scott") nil)))
    (pcase-let ((`(,label ,oracle-default ,params ,expected) case))
      (ert-info ((format "case: %s" label))
        (let ((clutch-jdbc-oracle-manual-commit oracle-default)
              (conn (make-clutch-jdbc-conn :params params)))
          (if expected
              (should (clutch-db-manual-commit-p conn))
            (should-not (clutch-db-manual-commit-p conn))))))))

(ert-deftest clutch-db-test-jdbc-manual-commit-unsupported-for-mongodb ()
  "MongoDB SQL Interface JDBC should not expose Clutch manual-commit controls."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 21
               :driver 'mongodb
               :params '(:driver mongodb
                         :surface sql-interface
                         :manual-commit t
                         :rpc-timeout 12))))
    (should-not (clutch-db-manual-commit-supported-p conn))
    (should-not (clutch-db-manual-commit-p conn))
    (should-error (clutch-db-set-auto-commit conn nil) :type 'user-error)
    (should-error (clutch-db-commit conn) :type 'user-error)
    (should-error (clutch-db-rollback conn) :type 'user-error)))

(ert-deftest clutch-db-test-jdbc-connect-sql-interface-mongodb-rejects-manual-commit ()
  "MongoDB SQL Interface surface should reject explicit :manual-commit at connect time."
  (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
            ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore))
    (should-error
     (clutch-db-jdbc-connect
      'mongodb
      '(:host "cluster0.a.query.mongodb.net"
        :database "analytics"
        :surface sql-interface
        :manual-commit t))
     :type 'clutch-db-error)))

(ert-deftest clutch-db-test-fallback-set-auto-commit-errors-consistently ()
  "Backends without manual commit support should use the public error wording."
  (let ((err (should-error (clutch-db-set-auto-commit 'opaque-conn nil)
                           :type 'user-error)))
    (should (string-match-p "Manual commit is not supported by this connection"
                            (error-message-string err)))))

(ert-deftest clutch-db-test-schema-transaction-effect-by-backend ()
  "DDL transaction effects should live behind the backend interface."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (should-not (clutch-db-schema-transaction-effect
               'opaque-conn "CREATE TABLE t (id int)"))
  (should (eq (clutch-db-schema-transaction-effect
               (make-mysql-conn :status-flags #x0002)
               "CREATE TABLE t (id int)")
              'clear))
  (should (eq (clutch-db-schema-transaction-effect
               (clutch-db-test--make-pg-connection :database "test")
               "CREATE TABLE t (id int)")
              'dirty))
  (should (eq (clutch-db-schema-transaction-effect
               (make-clutch-jdbc-conn :params '(:driver oracle))
               "CREATE TABLE t (id int)")
              'clear))
  (should-not (clutch-db-schema-transaction-effect
               (make-clutch-jdbc-conn :params '(:driver sqlserver))
               "CREATE TABLE t (id int)")))

(ert-deftest clutch-db-test-jdbc-duckdb-follows-a-typed-namespace-switch ()
  "A USE, SET or RESET run on DuckDB should move Clutch into the namespace it set.
Clutch reconnected to the namespace the connection was opened with, and
its metadata stayed there.  A reconnect cannot return to an attached
database or to an in-memory one, so those leave the parameters alone."
  (let ((server '("analytics" "main" "/tmp/analytics.duckdb"))
        executed)
    (cl-flet ((conn (&optional (url "jdbc:duckdb:/tmp/analytics.duckdb"))
                (make-clutch-jdbc-conn :conn-id 8 :params (list :driver 'jdbc :url url)))
              (run (conn sql moved-to)
                (setq server (or moved-to server))
                (clutch-db-query conn sql)
                (clutch-db-update-namespace-params
                 conn (list :url (plist-get (clutch-jdbc-conn-params conn) :url)))))
      (cl-letf (((symbol-function 'clutch-jdbc--execute-rpc)
                 (lambda (_conn _op payload)
                   (let ((sql (alist-get 'sql payload)))
                     (push sql executed)
                     (make-clutch-db-result
                      :rows (and (string-match-p "current_catalog" sql)
                                 (list server)))))))
        (ert-info ("USE in the database the URL opens is followed")
          (let ((conn (conn)))
            (should (clutch-db-namespace-switch-p conn "USE sales"))
            (should (equal (run conn "USE sales"
                                '("analytics" "sales" "/tmp/analytics.duckdb"))
                           '(:url "jdbc:duckdb:/tmp/analytics.duckdb"
                             :catalog "analytics" :schema "sales")))
            (should (equal (clutch-db-current-schema conn) "sales"))))
        (ert-info ("SET and RESET are asked about; one that moves nothing changes nothing")
          (let ((conn (conn)))
            (should (clutch-db-namespace-switch-p conn "SET threads = 4"))
            (should (clutch-db-namespace-switch-p conn "RESET search_path"))
            (should (equal (run conn "SET threads = 4"
                                '("analytics" "main" "/tmp/analytics.duckdb"))
                           '(:url "jdbc:duckdb:/tmp/analytics.duckdb")))))
        (ert-info ("an attached database is not one a reconnect can return to")
          (let ((conn (conn)))
            (should (equal (run conn "USE att.side" '("att" "side" "/tmp/att.duckdb"))
                           '(:url "jdbc:duckdb:/tmp/analytics.duckdb")))
            (should (equal (plist-get (clutch-jdbc-conn-params conn) :catalog) "att"))))
        (ert-info ("properties after a semicolon are not part of the file")
          (let ((conn (conn "jdbc:duckdb:/tmp/analytics.duckdb;threads=2")))
            (should (equal (run conn "USE sales"
                                '("analytics" "sales" "/tmp/analytics.duckdb"))
                           '(:url "jdbc:duckdb:/tmp/analytics.duckdb;threads=2"
                             :catalog "analytics" :schema "sales")))))
        (ert-info ("a link to the database file names the same file")
          (let* ((dir (make-temp-file "clutch-duckdb-" t))
                 (link (concat dir "-link"))
                 (url (concat "jdbc:duckdb:" link "/a.duckdb")))
            (unwind-protect
                (progn
                  (make-symbolic-link dir link)
                  (should (equal (run (conn url) "USE sales"
                                      (list "a" "sales" (concat dir "/a.duckdb")))
                                 (list :url url :catalog "a" :schema "sales"))))
              (delete-file link)
              (delete-directory dir t))))
        (ert-info ("a namespace DuckDB cannot name is a database error")
          (let ((conn (conn)))
            (setq server '("analytics" nil nil))
            (should-error (clutch-db-current-schema conn) :type 'clutch-db-error)))
        (ert-info ("nor is an in-memory database")
          (let ((conn (conn "jdbc:duckdb:")))
            (should (equal (run conn "USE s1" '("memory" "s1" nil))
                           '(:url "jdbc:duckdb:")))))
        (ert-info ("other statements are not followed")
          (setq executed nil)
          (let ((conn (conn)))
            (clutch-db-query conn "SELECT 1")
            (should (equal executed '("SELECT 1")))
            (should-not (clutch-db-namespace-switch-p conn "SELECT 1"))))))))

(ert-deftest clutch-db-test-jdbc-duckdb-connect-starts-in-its-namespace ()
  "A DuckDB connection that names a schema should start its session in it.
It started in the database's main schema, so after `clutch-switch-schema'
or a USE the automatic reconnect lost the schema."
  (let (executed disconnected)
    (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
              ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op _params &optional _timeout-seconds)
                 (should (equal op "connect"))
                 '(:conn-id 9)))
              ((symbol-function 'clutch-jdbc--execute-rpc)
               (lambda (_conn _op payload)
                 (let ((sql (alist-get 'sql payload)))
                   (push sql executed)
                   (when (string-match-p "gone\\|nope" sql)
                     (signal 'clutch-db-error
                             '("Catalog Error: SET schema: No catalog + schema found")))
                   (make-clutch-db-result
                    :rows (and (string-match-p "current_catalog" sql)
                               '(("analytics" "sales" "/tmp/analytics.duckdb")))))))
              ((symbol-function 'clutch-db-disconnect)
               (lambda (conn) (setq disconnected conn))))
      (cl-flet ((connect (&rest extra)
                  (setq executed nil disconnected nil)
                  (clutch-db-jdbc-connect
                   'jdbc (append extra '(:url "jdbc:duckdb:/tmp/analytics.duckdb"
                                         :driver-class "org.duckdb.DuckDBDriver")))))
        (let ((conn (connect :catalog "analytics" :schema "sales")))
          (should (equal (car (last executed)) "USE \"analytics\".\"sales\""))
          (should (equal (clutch-db-current-schema conn) "sales")))
        (connect :schema "sales")
        (should (equal (car (last executed)) "USE \"sales\""))
        (connect)
        (should-not executed)
        (should (equal (cadr (should-error (connect :schema "gone")
                                           :type 'clutch-db-error))
                       "Could not start in schema gone: Catalog Error: SET schema: No catalog + schema found"))
        (should (= (clutch-jdbc-conn-conn-id disconnected) 9))
        (should (equal (cadr (should-error (connect :catalog "nope" :schema "main")
                                           :type 'clutch-db-error))
                       "Could not start in schema nope.main: Catalog Error: SET schema: No catalog + schema found"))))))

(ert-deftest clutch-db-test-jdbc-sqlserver-connect-disconnects-on-quit-and-error ()
  "SQL Server connect should release its connection when USE or DB_NAME quits or fails."
  (dolist (case '((:label "USE quit" :catalog "reporting" :opened "master" :signal quit)
                  (:label "USE error" :catalog "missing" :opened "master" :signal clutch-db-error)
                  (:label "DB_NAME quit" :catalog nil :opened nil :signal quit)))
    (ert-info ((plist-get case :label))
      (let ((clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
            disconnected)
        (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
                  ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                  ((symbol-function 'clutch-jdbc--rpc)
                   (lambda (_conn op _params &optional _timeout-seconds)
                     (should (equal op "connect"))
                     (if-let* ((opened (plist-get case :opened)))
                         (list :conn-id 11 :catalog opened :describe-source-columns t)
                       '(:conn-id 11))))
                  ((symbol-function 'clutch-db-query)
                   (lambda (_conn _sql)
                     (if (eq (plist-get case :signal) 'quit)
                         (signal 'quit nil)
                       (signal 'clutch-db-error '("Database does not exist")))))
                  ((symbol-function 'clutch-jdbc--rpc-on-conn)
                   (lambda (_conn _op _params &optional _timeout-seconds)
                     (if (eq (plist-get case :signal) 'quit)
                         (signal 'quit nil)
                       (signal 'clutch-db-error '("Database does not exist")))))
                  ((symbol-function 'clutch-db-disconnect)
                   (lambda (conn) (setq disconnected conn))))
          (let ((params (append (when-let* ((cat (plist-get case :catalog)))
                                  (list :catalog cat))
                                '(:url "jdbc:sqlserver://localhost:1433;databaseName=master"
                                  :driver-class "com.microsoft.sqlserver.jdbc.SQLServerDriver"))))
            (if (eq (plist-get case :signal) 'quit)
                (should (eq 'quit (condition-case nil
                                      (clutch-db-jdbc-connect 'sqlserver params)
                                    (quit 'quit))))
              (should-error (clutch-db-jdbc-connect 'sqlserver params)
                            :type 'clutch-db-error))
            (should disconnected)
            (should (= (clutch-jdbc-conn-conn-id disconnected) 11))))))))

(ert-deftest clutch-db-test-jdbc-sqlserver-resolve-column-names-reports-errors ()
  "Sync SQL Server column resolution should decode rows and signal describe errors."
  (let ((conn (make-clutch-jdbc-conn :driver 'sqlserver :params '(:driver sqlserver)))
        rows)
    (cl-letf (((symbol-function 'clutch-db-query)
               (lambda (_conn _sql)
                 (make-clutch-db-result :rows rows))))
      (setq rows '(("id" nil nil)
                   (nil nil nil)
                   ("café" nil nil)))
      (should (equal (clutch-db-resolve-column-names conn '("id" "expr" "cafe") "[dbo].[users]")
                     '(("id" . "id") ("expr" . nil) ("cafe" . "café"))))
      (setq rows '((nil 207 "Invalid column name 'no_such_column'.")))
      (should (equal (cadr (should-error
                            (clutch-db-resolve-column-names conn '("no_such_column") "[dbo].[users]")
                            :type 'clutch-db-error))
                     "Invalid column name 'no_such_column'.")))))

(ert-deftest clutch-db-test-jdbc-ok-reply-retires-invalidated-connection ()
  "A successful reply with :connection-invalidated keeps its result and retires CONN."
  (let* ((clutch-jdbc--agent-process 'live-proc)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
         (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
         (conn (make-clutch-jdbc-conn :process 'live-proc :conn-id 2
                                      :driver 'sqlserver
                                      :params '(:driver sqlserver :catalog "master"))))
    (puthash 2 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_p) t)))
      (should (clutch-db-live-p conn))
      (let ((result (clutch-jdbc--response-result-or-signal
                     conn "execute"
                     '(:id 9 :ok t :connection-invalidated t
                           :result (:type "query" :columns ("n") :rows ((17)) :done t)))))
        (should (equal (plist-get result :rows) '((17))))
        (should-not (clutch-db-live-p conn))
        (should-not (gethash 2 clutch-jdbc--connections-by-id))))))

(ert-deftest clutch-db-test-jdbc-oracle-session-control-keeps-the-transaction ()
  "An Oracle ALTER SESSION or ALTER SYSTEM should keep the transaction's state.
They commit nothing, but were taken for DDL, which commits on Oracle, so
a typed ALTER SESSION cleared the uncommitted work that Manual mode
tracks, and a disconnect no longer asked first."
  (let ((conn (make-clutch-jdbc-conn :params '(:driver oracle))))
    (dolist (sql '("ALTER SESSION SET CURRENT_SCHEMA = hr"
                   "alter system flush shared_pool"
                   "/* move */ ALTER\n  SESSION SET NLS_DATE_FORMAT = 'YYYY'"))
      (should-not (clutch-db-schema-transaction-effect conn sql)))
    (dolist (sql '("ALTER TABLE sessions ADD c NUMBER"
                   "ALTER SYNONYM s COMPILE"))
      (should (eq (clutch-db-schema-transaction-effect conn sql) 'clear)))
    (ert-info ("whatever buffer is current when the statement ends")
      (with-syntax-table emacs-lisp-mode-syntax-table
        (should-not (clutch-db-schema-transaction-effect
                     conn "ALTER SESSION/* move */SET CURRENT_SCHEMA = hr"))))))

(ert-deftest clutch-db-test-jdbc-transaction-rpcs ()
  "JDBC commit and rollback should send the expected transaction RPC."
  (dolist (case '((commit clutch-db-commit 17)
                  (rollback clutch-db-rollback 18)))
    (pcase-let ((`(,op ,fn ,conn-id) case))
      (ert-info ((format "op: %s" op))
        (let ((conn (make-clutch-jdbc-conn
                     :conn-id conn-id
                     :params '(:driver oracle)))
              captured-op captured-params)
          (cl-letf (((symbol-function 'clutch-jdbc--rpc)
                     (lambda (_conn rpc-op params &optional _timeout-seconds)
                       (setq captured-op rpc-op
                             captured-params params)
                       `(:conn-id ,conn-id))))
            (funcall fn conn)
            (should (equal captured-op (symbol-name op)))
            (should (= (alist-get 'conn-id captured-params) conn-id))))))))

(ert-deftest clutch-db-test-jdbc-set-auto-commit-fires-rpc-and-updates-params ()
  "JDBC auto-commit changes should update the remote session and local params."
  (let ((conn (make-clutch-jdbc-conn :conn-id 19
                                     :params '(:driver oracle :manual-commit t)))
        calls)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout-seconds)
                 (push (list op params) calls)
                 `(:conn-id ,(alist-get 'conn-id params)
                   :auto-commit ,(alist-get 'auto-commit params)))))
      (clutch-db-set-auto-commit conn t)
      (pcase-let ((`(,op ,params) (pop calls)))
        (should (equal op "set-auto-commit"))
        (should (= (alist-get 'conn-id params) 19))
        (should (eq (alist-get 'auto-commit params) t)))
      (should-not (plist-get (clutch-jdbc-conn-params conn) :manual-commit))
      (clutch-db-set-auto-commit conn nil)
      (pcase-let ((`(,op ,params) (pop calls)))
        (should (equal op "set-auto-commit"))
        (should (= (alist-get 'conn-id params) 19))
        (should (eq (alist-get 'auto-commit params) clutch-jdbc--json-false)))
      (should (plist-get (clutch-jdbc-conn-params conn) :manual-commit)))))

(ert-deftest clutch-db-test-jdbc-execute-params-uses-agent-binding ()
  "JDBC parameter execution should bind values in the agent."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 23
               :params '(:driver sqlserver :rpc-timeout 12)))
        captured-op captured-params)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc-on-conn)
               (lambda (actual-conn op params &optional _timeout)
                 (should (eq actual-conn conn))
                 (setq captured-op op
                       captured-params params)
                 '(:type "dml" :affected-rows 2))))
      (let ((result (clutch-db-execute-params
                     conn
                     "UPDATE dbo.orders SET note = ? WHERE id = ?"
                     (list (clutch-db-typed-param "中文" "NVARCHAR")
                           (clutch-db-typed-param 17 "INTEGER")))))
        (should (equal captured-op "execute-params"))
        (should (equal (alist-get 'sql captured-params)
                       "UPDATE dbo.orders SET note = ? WHERE id = ?"))
        (should (equal (alist-get 'values captured-params)
                       ["中文" 17]))
        (should (= (clutch-db-result-affected-rows result) 2))))))

(ert-deftest clutch-db-test-jdbc-results-show-the-agents-messages ()
  "JDBC results should show the warnings the agent reports for a statement."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 23 :params '(:driver sqlserver :rpc-timeout 12)))
        (response '(:type "dml" :affected-rows 2
                    :messages ("10 records moved" "done"))))
    (cl-letf (((symbol-function 'clutch-jdbc--rpc-on-conn)
               (lambda (&rest _) response)))
      (should (equal (clutch-db-result-messages
                      (clutch-db-query conn "EXEC move_records"))
                     '("10 records moved" "done")))
      (setq response '(:type "query" :columns ("n") :col-types ("INTEGER")
                       :rows ((1)) :done t :messages ("Warning: note")))
      (should (equal (clutch-db-result-messages
                      (clutch-db-query conn "SELECT 1"))
                     '("Warning: note")))
      ;; Agents before the field, and statements without warnings.
      (setq response '(:type "dml" :affected-rows 1))
      (should-not (clutch-db-result-messages
                   (clutch-db-query conn "UPDATE t SET n = 1"))))))

(ert-deftest clutch-db-test-native-mysql-manual-commit-follows-autocommit ()
  "Native MySQL manual-commit should mirror session autocommit state."
  (require 'clutch-db-mysql)
  (should-not
   (clutch-db-manual-commit-p
    (make-mysql-conn :status-flags #x0002)))
  (should
   (clutch-db-manual-commit-p
    (make-mysql-conn :status-flags 0))))

(ert-deftest clutch-db-test-native-mysql-transaction-methods-delegate ()
  "Native MySQL transaction methods should delegate to mysql.el helpers."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :host "127.0.0.1" :port 3306))
        captured-auto-commit
        committed
        rolled-back)
    (cl-letf (((symbol-function 'mysql-set-autocommit)
               (lambda (_conn v)
                 (setq captured-auto-commit v)))
              ((symbol-function 'mysql-commit)
               (lambda (_conn)
                 (setq committed t)))
              ((symbol-function 'mysql-rollback)
               (lambda (_conn)
                 (setq rolled-back t))))
      (clutch-db-set-auto-commit conn nil)
      (should-not captured-auto-commit)
      (clutch-db-commit conn)
      (clutch-db-rollback conn)
      (should committed)
      (should rolled-back))
    (dolist (drained '(t nil))
      (let ((commits 0) disconnected)
        (cl-letf (((symbol-function 'mysql-commit)
                   (lambda (_conn) (cl-incf commits) (signal 'mysql-timeout '("timeout"))))
                  ((symbol-function 'mysql-drain-query-response)
                   (lambda (_conn _timeout) (unless drained (signal 'mysql-timeout '("timeout")))))
                  ((symbol-function 'mysql-disconnect)
                   (lambda (_conn) (setq disconnected t))))
          (should-error (clutch-db-commit conn) :type 'clutch-db-error)
          (should (= commits 1))
          (should (eq disconnected (not drained))))))))

(ert-deftest clutch-db-test-native-pg-toggle-enables-manual-mode ()
  "Native PostgreSQL should enter manual-commit mode after toggling autocommit off."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :database "test")))
    (clutch-db-test--with-pgsql-client
      (should-not (clutch-db-manual-commit-p conn))
      (clutch-db-set-auto-commit conn nil)
      (should (clutch-db-manual-commit-p conn))
      (clutch-db-set-auto-commit conn t)
      (should-not (clutch-db-manual-commit-p conn)))))

(ert-deftest clutch-db-test-pg-plan-reads-json-steps ()
  "A PostgreSQL JSON plan becomes nodes that name their step, count a
measured time once per loop, and keep the planner's cost otherwise."
  (require 'clutch-db-pg)
  (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
         (json "[{\"Plan\": {\"Node Type\": \"Hash Join\", \"Join Type\": \"Left\",
           \"Total Cost\": 40.5, \"Plan Rows\": 10,
           \"Actual Total Time\": 2.5, \"Actual Rows\": 7, \"Actual Loops\": 1,
           \"Plans\": [{\"Node Type\": \"Index Scan\", \"Index Name\": \"a_pkey\",
                        \"Relation Name\": \"a\", \"Alias\": \"x\",
                        \"Total Cost\": 8.3, \"Plan Rows\": 1,
                        \"Actual Total Time\": 0.25, \"Actual Rows\": 1,
                        \"Actual Loops\": 4}]}}]")
         (plan (lambda (text)
                 (clutch-db-plan
                  conn (make-clutch-db-result
                        :rows (list (list (json-parse-string
                                           text :object-type 'hash-table))))))))
    (should (equal (clutch-db-plan-sql conn "SELECT 1" nil)
                   "EXPLAIN (FORMAT JSON) SELECT 1"))
    (should (equal (clutch-db-plan-sql conn "SELECT 1" t)
                   "EXPLAIN (FORMAT JSON, ANALYZE) SELECT 1"))
    (should (equal (funcall plan json)
                   '(:unit ms
                     :roots ((:label "Hash Left Join" :total 2.5 :rows 7
                              :children ((:label "Index Scan using a_pkey on a x"
                                          :total 1.0 :rows 1
                                          :children nil)))))))
    (should (equal (funcall plan
                            "[{\"Plan\": {\"Node Type\": \"Hash Join\",
              \"Join Type\": \"Left\", \"Total Cost\": 40.5, \"Plan Rows\": 10,
              \"Plans\": [{\"Node Type\": \"Index Scan\",
                           \"Index Name\": \"a_pkey\", \"Relation Name\": \"a\",
                           \"Alias\": \"x\", \"Total Cost\": 8.3,
                           \"Plan Rows\": 1}]}}]")
                   '(:unit cost
                     :roots ((:label "Hash Left Join" :total 40.5 :rows 10
                              :children ((:label "Index Scan using a_pkey on a x"
                                          :total 8.3 :rows 1
                                          :children nil)))))))))

(ert-deftest clutch-db-test-pg-query-async-wraps-outcomes-or-declines ()
  "PostgreSQL should start SQL without blocking when pgsql.el can."
  (require 'clutch-db-pg)
  (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
         (client (clutch-db-pg--connection-client conn))
         (server-error '(pgsql-server-error "boom" (:sqlstate "XX000")))
         sent finish outcomes)
    (clutch-db-set-auto-commit conn nil)
    (clutch-db-test--with-pgsql-client
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (push sql sent)
                   (setf (plist-get client :transaction-status) 'in-transaction)
                   (clutch-db-test--make-pg-result)))
                ((symbol-function 'pgsql-exec-async)
                 (lambda (actual-client sql callback)
                   (should (eq actual-client client))
                   (push sql sent)
                   (setq finish callback))))
        (should (clutch-db-query-async
                 conn "SELECT 1"
                 (lambda (result error) (push (list result error) outcomes))))
        ;; Manual mode opens its transaction before the statement is sent.
        (should (equal (reverse sent) '("BEGIN" "SELECT 1")))
        (should-not outcomes)
        (funcall finish (clutch-db-test--make-pg-result
                         :columns '((:name "n" :type-oid 23)) :rows '((1)))
                 nil)
        (should (equal (clutch-db-result-rows (caar outcomes)) '((1))))
        (funcall finish nil server-error)
        (should (equal (cadar outcomes)
                       '(clutch-db-error "boom" (:diag (:sql-state "XX000")
                                                 :debug (:sqlstate "XX000"))))))
      (cl-letf (((symbol-function 'pgsql-exec-async) nil))
        (should-not (clutch-db-query-async conn "SELECT 1" #'ignore))))))

(ert-deftest clutch-db-test-pg-results-show-their-statement-notices ()
  "A result should show its statement's notices as psql prints them."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :database "test")))
    (clutch-db-test--with-pgsql-client
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (&rest _)
                   (clutch-db-test--make-pg-result
                    :notices '((:severity-localized "NOTICE"
                                :message "10 records moved")
                               (:severity-localized "INFO" :message "vacuuming t"
                                :detail "pages: 0 removed" :hint "none"))))))
        (should (equal (clutch-db-result-messages
                        (clutch-db-query conn "DO $$ BEGIN END $$"))
                       '("NOTICE:  10 records moved"
                         "INFO:  vacuuming t\nDETAIL:  pages: 0 removed\nHINT:  none")))))))

(ert-deftest clutch-db-test-native-pg-manual-mode-lazy-begin ()
  "Native PostgreSQL manual-commit should lazily BEGIN on the first foreground query."
  (require 'clutch-db-pg)
  (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
         (client (clutch-db-pg--connection-client conn))
         calls)
    (clutch-db-set-auto-commit conn nil)
    (clutch-db-test--with-pgsql-client
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (actual-client sql)
                   (should (eq actual-client client))
                   (push sql calls)
                   (pcase sql
                     ("BEGIN"
                      (setf (plist-get client :transaction-status)
                            'in-transaction)
                      (clutch-db-test--make-pg-result))
                     ("SELECT 1"
                      (clutch-db-test--make-pg-result
                       :columns '((:name "n" :type-oid 23))
                       :rows '((1))))
                     ("SELECT 2"
                      (clutch-db-test--make-pg-result
                       :columns '((:name "n" :type-oid 23))
                       :rows '((2))))
                     (_
                      (ert-fail (format "Unexpected SQL: %s" sql)))))))
        (let ((result1 (clutch-db-query conn "SELECT 1"))
              (result2 (clutch-db-query conn "SELECT 2")))
          (should (equal (nreverse calls)
                         '("BEGIN" "SELECT 1" "SELECT 2")))
          (should (= (caar (clutch-db-result-rows result1)) 1))
          (should (= (caar (clutch-db-result-rows result2)) 2)))))))

(ert-deftest clutch-db-test-native-pg-toggle-auto-commit-rolls-back-failed-transaction ()
  "Native PostgreSQL should roll back an aborted manual transaction before enabling autocommit."
  (require 'clutch-db-pg)
  (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
         (client (clutch-db-pg--connection-client conn))
         calls)
    (clutch-db-set-auto-commit conn nil)
    (clutch-db-test--with-pgsql-client
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (actual-client sql)
                   (should (eq actual-client client))
                   (push sql calls)
                   (pcase sql
                     ("BEGIN"
                      (setf (plist-get client :transaction-status)
                            'in-transaction)
                      (clutch-db-test--make-pg-result))
                     ("UPDATE demo SET x = 1"
                      (setf (plist-get client :transaction-status)
                            'failed-transaction)
                      (signal 'pgsql-server-error '("statement failed")))
                     ("ROLLBACK"
                      (setf (plist-get client :transaction-status) 'idle)
                      (clutch-db-test--make-pg-result))
                     (_
                      (ert-fail (format "Unexpected SQL: %s" sql)))))))
        (should-error (clutch-db-query conn "UPDATE demo SET x = 1")
                      :type 'clutch-db-error)
        (clutch-db-set-auto-commit conn t)
        (should (equal (nreverse calls)
                       '("BEGIN" "UPDATE demo SET x = 1" "ROLLBACK")))
        (should-not (clutch-db-manual-commit-p conn))))))

(ert-deftest clutch-db-test-native-pg-commit-rolls-back-failed-transaction ()
  "Native PostgreSQL should not report an aborted transaction as committed."
  (require 'clutch-db-pg)
  (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
         (client (clutch-db-pg--connection-client conn))
         calls)
    (setf (plist-get client :transaction-status) 'failed-transaction)
    (clutch-db-test--with-pgsql-client
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (actual-client sql)
                   (should (eq actual-client client))
                   (push sql calls)
                   (setf (plist-get client :transaction-status) 'idle)
                   (clutch-db-test--make-pg-result))))
        (should (eq (clutch-db-commit conn) 'rolled-back))
        (should (equal calls '("ROLLBACK")))
        (should (eq (pgsql-transaction-status client) 'idle))))))

(ert-deftest clutch-db-test-native-atomic-batches-use-explicit-transactions ()
  "Native Auto batches should commit or roll back without changing Auto mode."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (dolist (case `((,(make-mysql-conn :status-flags #x0002)
                     "START TRANSACTION")
                    (,(clutch-db-test--make-pg-connection :database "test")
                     "BEGIN")))
      (pcase-let ((`(,conn ,begin-sql) case))
        (let (events)
          (cl-letf (((symbol-function 'clutch-db-query)
                     (lambda (_conn sql)
                       (push sql events)))
                    ((symbol-function 'clutch-db-commit)
                     (lambda (_) (push 'commit events)))
                    ((symbol-function 'clutch-db-rollback)
                     (lambda (_) (push 'rollback events))))
            (should
             (eq (clutch-db-call-with-atomic-batch
                  conn
                  (lambda ()
                    (push 'body events)
                    'done))
                 'done))
            (should (equal (nreverse events)
                           (list begin-sql 'body 'commit)))
            (setq events nil)
            (let ((err
                   (should-error
                    (clutch-db-call-with-atomic-batch
                     conn
                     (lambda ()
                       (push 'body events)
                       (signal 'clutch-db-error '("statement failed"))))
                    :type 'clutch-db-error)))
              (should (string-match-p "statement failed"
                                      (error-message-string err))))
            (should (equal (nreverse events)
                           (list begin-sql 'body 'rollback)))))))))

(ert-deftest clutch-db-test-native-manual-atomic-batches-use-savepoints ()
  "Native Manual batches should use savepoints without ending the transaction."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (let ((mysql-conn (make-mysql-conn :status-flags 0))
        (pg-conn (clutch-db-test--make-pg-connection :database "test")))
    (clutch-db-set-auto-commit pg-conn nil)
    (clutch-db-test--with-pgsql-client
      (dolist (case `((,mysql-conn "START TRANSACTION")
                      (,pg-conn "BEGIN")))
        (pcase-let ((`(,conn ,begin-sql) case))
          (let (events)
            (cl-letf (((symbol-function 'clutch-db-query)
                       (lambda (_conn sql)
                         (push sql events))))
              (should
               (eq (clutch-db-call-with-atomic-batch
                    conn
                    (lambda ()
                      (push 'body events)
                      'done))
                   'done))
              (setq events (nreverse events))
              (should (equal (car events) begin-sql))
              (should (string-match-p
                       "\\`SAVEPOINT clutch_submit_[0-9]+_[0-9]+_[0-9]+\\'"
                       (nth 1 events)))
              (should (eq (nth 2 events) 'body))
              (should
               (equal (nth 3 events)
                      (replace-regexp-in-string
                       "\\`SAVEPOINT " "RELEASE SAVEPOINT " (nth 1 events))))))))
      (let ((explicit-mysql (make-mysql-conn :status-flags #x0001))
            (explicit-pg (clutch-db-test--make-pg-connection :database "test")))
        (clutch-db-set-auto-commit explicit-pg nil)
        (setf (plist-get (clutch-db-pg--connection-client explicit-pg)
                         :transaction-status)
              'in-transaction)
        (dolist (conn (list explicit-mysql explicit-pg))
          (let (events)
            (cl-letf (((symbol-function 'clutch-db-query)
                       (lambda (_conn sql)
                         (push sql events))))
              (should-error
               (clutch-db-call-with-atomic-batch
                conn
                (lambda ()
                  (push 'body events)
                  (signal 'clutch-db-error '("statement failed"))))
               :type 'clutch-db-error)
              (setq events (nreverse events))
              (should (string-match-p
                       "\\`SAVEPOINT clutch_submit_[0-9]+_[0-9]+_[0-9]+\\'"
                       (car events)))
              (should (eq (nth 1 events) 'body))
              (should
               (equal (nth 2 events)
                      (replace-regexp-in-string
                       "\\`SAVEPOINT " "ROLLBACK TO SAVEPOINT " (car events))))
              (should
               (equal (nth 3 events)
                      (replace-regexp-in-string
                       "\\`SAVEPOINT " "RELEASE SAVEPOINT " (car events)))))))))))

(ert-deftest clutch-db-test-transaction-boundary-marks-failed-recovery-uncertain ()
  "A failed rollback should surface as an uncertain batch outcome."
  (let (events)
    (let ((err
           (should-error
            (clutch-db--call-with-transaction-boundary
             (lambda () (push 'open events))
             (lambda ()
               (push 'body events)
               (signal 'clutch-db-error '("statement failed")))
             (lambda () (push 'finish events))
             (lambda ()
               (push 'recover events)
               (signal 'clutch-db-error '("rollback failed"))))
            :type 'clutch-db-batch-outcome-uncertain)))
      (should (string-match-p "statement failed"
                              (error-message-string err)))
      (should (string-match-p "rollback failed"
                              (error-message-string err)))
      (should (eq (plist-get (cddr err) :phase) 'recovery)))
    (should (equal (nreverse events) '(open body recover)))))

(ert-deftest clutch-db-test-transaction-boundary-does-not-rollback-commit-error ()
  "A COMMIT error is uncertain and must not trigger a misleading rollback."
  (let (events)
    (let ((err
           (should-error
            (clutch-db--call-with-transaction-boundary
             (lambda () (push 'open events))
             (lambda ()
               (push 'body events)
               'done)
             (lambda ()
               (push 'commit events)
               (signal 'clutch-db-error '("commit response lost")))
             (lambda () (push 'rollback events)))
            :type 'clutch-db-batch-outcome-uncertain)))
      (should (string-match-p "commit outcome is uncertain"
                              (error-message-string err)))
      (should (eq (plist-get (cddr err) :phase) 'commit)))
    (should (equal (nreverse events) '(open body commit)))))

(ert-deftest clutch-db-test-savepoint-boundary-recovers-release-error ()
  "A failed savepoint release may still be made safe by rollback-to-savepoint."
  (let (events)
    (let ((err
           (should-error
            (clutch-db--call-with-savepoint-boundary
             (lambda () (push 'open events))
             (lambda ()
               (push 'body events)
               'done)
             (lambda ()
               (push 'release events)
               (signal 'clutch-db-error '("release failed")))
             (lambda () (push 'recover events)))
            :type 'clutch-db-error)))
      (should (string-match-p "release failed"
                              (error-message-string err))))
    (should (equal (nreverse events) '(open body release recover)))))

(ert-deftest clutch-db-test-native-atomic-batches-preserve-explicit-transactions ()
  "An Auto submission must not commit a transaction opened explicitly with SQL."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (let ((mysql-conn (make-mysql-conn :status-flags #x0003))
        (pg-conn (clutch-db-test--make-pg-connection :database "test")))
    (setf (plist-get (clutch-db-pg--connection-client pg-conn)
                     :transaction-status)
          'in-transaction)
    (clutch-db-test--with-pgsql-client
      (dolist (conn (list mysql-conn pg-conn))
        (let (executed)
          (cl-letf (((symbol-function 'clutch-db-query)
                     (lambda (&rest _) (setq executed t))))
            (let ((err
                   (should-error
                    (clutch-db-call-with-atomic-batch conn #'ignore)
                    :type 'user-error)))
              (should (string-match-p "explicit transaction"
                                      (error-message-string err))))
            (should-not executed)))))))

(ert-deftest clutch-db-test-native-pg-transaction-control-allows-leading-comments ()
  "Native PostgreSQL should not inject lazy BEGIN before commented transaction control."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :database "test"))
        calls)
    (clutch-db-set-auto-commit conn nil)
    (clutch-db-test--with-pgsql-client
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (push sql calls)
                   (clutch-db-test--make-pg-result))))
        (clutch-db-query conn "/* lead */ COMMIT")
        (clutch-db-query conn "-- lead\nBEGIN")
        (should (equal (nreverse calls)
                       '("/* lead */ COMMIT" "-- lead\nBEGIN")))))))

(ert-deftest clutch-db-test-native-pg-ctid-identity-reads-relkind-cell ()
  "PostgreSQL CTID identity should read the relkind cell, not its first char."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :database "test")))
    (clutch-db-test--with-pgsql-results
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client _sql)
                   (clutch-db-test--make-pg-result :rows '(("r"))))))
        (should (equal (clutch-db-pg--ctid-identity conn "demo")
                       '(:kind row-locator
                         :name "ctid"
                         :select-expressions ("ctid::text")
                         :where-sql "ctid = ?::tid")))))))

(ert-deftest clutch-db-test-default-row-identity-contract ()
  "Default row identity should report no support but surface metadata errors."
  (should-not (clutch-db-row-identity-candidates '(:backend unsupported)
                                                 "demo"))
  (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
             (lambda (_conn _table)
               (signal 'clutch-db-error '("metadata failed")))))
    (should-error (clutch-db-row-identity-candidates '(:backend broken)
                                                    "demo")
                  :type 'clutch-db-error)))

(ert-deftest clutch-db-test-library-errors-become-their-message ()
  "A client library's error should reach Clutch as its message, not its printing.
`error-message-string' quoted the message after the library's label and
appended the data some libraries attach, so error pages showed a
PostgreSQL error's fields and SQLite's list of message parts.  A
PostgreSQL server error's detail and hint follow its message, as psql
prints them, and its fields stay with the error for the diagnostics."
  (pcase-dolist (`(,err ,data)
                 '(((mysql-query-error "[1146] (42S02) Table 'a.b' doesn't exist")
                    ("[1146] (42S02) Table 'a.b' doesn't exist"))
                   ((pgsql-server-error "ERROR: relation \"b\" does not exist: [42P01]"
                                        (:severity "ERROR" :sqlstate "42P01"))
                    ("ERROR: relation \"b\" does not exist: [42P01]"
                     (:diag (:sql-state "42P01")
                      :debug (:severity "ERROR" :sqlstate "42P01"))))
                   ((pgsql-server-error "ERROR: review error: [P0001]"
                                        (:severity "ERROR" :sqlstate "P0001"
                                         :detail "review detail" :hint "review hint"
                                         :where "PL/pgSQL function line 1 at RAISE"))
                    ("ERROR: review error: [P0001]\nDETAIL: review detail\nHINT: review hint"
                     (:diag (:sql-state "P0001")
                      :debug (:severity "ERROR" :sqlstate "P0001"
                              :detail "review detail" :hint "review hint"
                              :where "PL/pgSQL function line 1 at RAISE"))))
                   ((redis-error "WRONGTYPE Operation against a key")
                    ("WRONGTYPE Operation against a key"))
                   ((mongodb-error "E11000 duplicate key"
                                   :error-labels ("RetryableWriteError"))
                    ("E11000 duplicate key"))
                   ((sqlite-error ("SQL logic error" "no such table: t" 1 1))
                    ("no such table: t"))
                   ((sqlite-error "UNIQUE constraint failed: u.id")
                    ("UNIQUE constraint failed: u.id"))
                   ;; Text beyond one message stays as Emacs prints it.
                   ((file-missing "Opening input file" "No such file or directory" "/x")
                    ("Opening input file: No such file or directory, /x"))))
    (ert-info ((format "%S" err))
      (let ((translated (should-error
                         (clutch-db--translate-library-error error
                           (signal (car err) (cdr err)))
                         :type 'clutch-db-error)))
        (should (equal (cdr translated) data))
        ;; The diagnostics of a failed statement keep what the error carries.
        (let ((details (clutch--make-buffer-query-error-details
                        nil "SELECT 1" translated)))
          (should (equal (plist-get details :debug) (plist-get (nth 1 data) :debug)))
          (should (equal (plist-get (plist-get details :diag) :sql-state)
                         (plist-get (plist-get (nth 1 data) :diag) :sql-state))))))))

(ert-deftest clutch-db-test-sqlite-errors-carry-the-sqlite-message ()
  "SQLite query errors should carry SQLite's own message."
  (skip-unless (sqlite-available-p))
  (clutch-db-test--with-temp-sqlite conn "clutch-sqlite-error-"
    (clutch-db-query conn "CREATE TABLE u (id INTEGER PRIMARY KEY)")
    (clutch-db-query conn "INSERT INTO u VALUES (1)")
    (pcase-dolist (`(,sql ,message)
                   '(("SELECT * FROM missing" "no such table: missing")
                     ("INSERT INTO u VALUES (1)" "UNIQUE constraint failed: u.id")))
      (ert-info (sql)
        (should (equal (cdr (should-error (clutch-db-query conn sql)
                                          :type 'clutch-db-error))
                       (list message)))))))

(ert-deftest clutch-db-test-row-identity-adapters-surface-metadata-errors ()
  "Backend row identity metadata lookup failures should not become nil."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (require 'clutch-db-sqlite)
  (require 'clutch-db-jdbc)
  (let ((mysql-conn (make-mysql-conn :host "localhost" :database "test"))
        (pg-conn (clutch-db-test--make-pg-connection :database "test"))
        (sqlite-conn (make-clutch-db-sqlite-conn :database "test.db"
                                                 :handle 'sqlite-handle))
        (jdbc-conn (make-clutch-jdbc-conn :conn-id 4
                                          :params '(:driver oracle))))
    (dolist (case `((mysql-query mysql-error ,mysql-conn)
                    (pgsql-exec pgsql-error ,pg-conn)
                    (sqlite-select sqlite-error ,sqlite-conn)))
      (pcase-let ((`(,fn ,err ,conn) case))
        (cl-letf (((symbol-function fn)
                   (lambda (&rest _)
                     (signal err '("metadata failed")))))
          (should-error (clutch-db-row-identity-candidates conn "demo")
                        :type 'clutch-db-error))))
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (_conn _table) nil))
              ((symbol-function 'clutch-jdbc--oracle-base-table-p)
               (lambda (_conn _table) t))
              ((symbol-function 'clutch-jdbc--unique-not-null-identities)
               (lambda (_conn _table)
                 (signal 'clutch-db-error '("jdbc metadata failed")))))
      (should-error (clutch-db-row-identity-candidates jdbc-conn "DEMO")
                    :type 'clutch-db-error))))

(ert-deftest clutch-db-test-optional-metadata-adapters-surface-errors ()
  "Optional native metadata adapters should not turn failures into nil."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (require 'clutch-db-sqlite)
  (dolist (case `((mysql
                   ,(make-mysql-conn :database "app")
                   mysql-query mysql-error
                   (:name "idx_orders" :type "INDEX"
                    :target-table "orders"))
                  (postgres
                   ,(clutch-db-test--make-pg-connection :database "app")
                   pgsql-exec pgsql-error
                   (:name "idx_orders" :type "INDEX"))))
    (pcase-let ((`(,label ,conn ,query-fn ,error-type ,entry) case))
      (ert-info ((format "backend: %s" label))
        (cl-letf (((symbol-function query-fn)
                   (lambda (&rest _args)
                     (signal error-type '("metadata failed")))))
          (dolist (call (list
                         (lambda () (clutch-db-table-comment conn "orders"))
                         (lambda () (clutch-db-foreign-keys conn "orders"))
                         (lambda () (clutch-db-column-details conn "orders"))
                         (lambda () (clutch-db-object-details conn entry))))
            (should-error (funcall call) :type 'clutch-db-error))))))
  (let ((conn (make-clutch-db-sqlite-conn
               :database "app.db" :handle 'sqlite-handle)))
    (cl-letf (((symbol-function 'sqlite-select)
               (lambda (&rest _args)
                 (signal 'sqlite-error '("metadata failed")))))
      (should-error (clutch-db-foreign-keys conn "orders")
                    :type 'clutch-db-error)
      (should-error (clutch-db-column-details conn "orders")
                    :type 'clutch-db-error))))

(defun clutch-db-test--assert-row-identity-skips-lower-priority
    (conn table pk-columns unique-fn locator-fn locator-value)
  "Assert CONN row identity stops after PK-COLUMNS for TABLE.
UNIQUE-FN and LOCATOR-FN are lower-priority candidate builders that should not
be called.  LOCATOR-VALUE is the value LOCATOR-FN would return if called."
  (let (unique-called locator-called)
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (context actual-table)
                 (should (eq context conn))
                 (should (equal actual-table table))
                 pk-columns))
              ((symbol-function unique-fn)
               (lambda (&rest _args)
                 (setq unique-called t)
                 '((:kind unique-key :name "uq_code" :columns ("code")))))
              ((symbol-function locator-fn)
               (lambda (&rest _args)
                 (setq locator-called t)
                 locator-value)))
      (should (equal (clutch-db-row-identity-candidates conn table)
                     `((:kind primary-key
                        :name "PRIMARY"
                        :columns ,pk-columns))))
      (should-not unique-called)
      (should-not locator-called))))

(ert-deftest clutch-db-test-mysql-legacy-referencing-keys ()
  "Legacy reverse lookups scope candidates and retain the standard fallback."
  (require 'clutch-db-mysql)
  (dolist (case '(("empty dictionary" nil nil)
                  ("duplicate child tables" (("other/child") ("other/child")) scoped)
                  ("encoded child name" (("other/child@002dname")) fallback)
                  ("missing dictionary privilege" denied fallback)))
    (ert-info ((car case))
      (let ((conn (make-mysql-conn :server-version "5.6.26-log"))
            queries)
        (cl-letf (((symbol-function 'mysql-query)
                   (lambda (_conn sql)
                     (push sql queries)
                     (make-mysql-result
                      :rows
                      (cond
                       ((string-match-p "FROM INFORMATION_SCHEMA.TABLES" sql)
                        '(("target" "parent" "InnoDB")))
                       ((string-match-p "INNODB_SYS_FOREIGN" sql)
                        (if (eq (nth 1 case) 'denied)
                            (signal 'mysql-query-error '("[1227] Access denied"))
                          (nth 1 case)))
                       ((string-match-p "KEY_COLUMN_USAGE" sql)
                        '(("other" "child" "parent_id" "id" "fk_parent")))
                       (t (ert-fail sql))))))
                  ((symbol-function 'mysql-query-async)
                   (lambda (connection sql callback)
                     (condition-case err
                         (funcall callback (mysql-query connection sql) nil)
                       (mysql-error (funcall callback nil err))))))
          (dolist (mode '(sync async))
            (ert-info ((symbol-name mode))
              (setq queries nil)
              (let (actual error replied)
                (if (eq mode 'sync)
                    (setq actual (clutch-db-referencing-keys conn "parent" "target"))
                  (should (clutch-db-referencing-keys-async
                           conn "parent"
                           (lambda (value) (setq actual value replied t))
                           (lambda (err) (setq error err replied t))
                           "target"))
                  (should replied)
                  (should-not error))
                (should (equal actual
                               (when (nth 2 case)
                                 '((:table "child" :schema "other" :column "parent_id"
                                    :ref-column "id" :constraint "fk_parent"))))))
              (let ((key-queries (seq-filter
                                  (lambda (sql) (string-match-p "KEY_COLUMN_USAGE" sql))
                                  queries)))
                (should (= (length key-queries) (if (nth 2 case) 1 0)))
                (when key-queries
                  (should (eq (and (string-match-p
                                    "TABLE_SCHEMA = 'other' AND TABLE_NAME = 'child'"
                                    (car key-queries)) t)
                              (eq (nth 2 case) 'scoped))))))))))))

(ert-deftest clutch-db-test-mysql-column-details-honor-schema ()
  "Column type, comment, primary key and foreign key share the explicit schema."
  (require 'mysql)
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "current")))
    (cl-letf (((symbol-function 'mysql-query)
               (lambda (_conn sql)
                 (let ((scoped (string-match-p "other" sql)))
                   (make-mysql-result
                    :rows (cond
                           ((string-match-p "INFORMATION_SCHEMA.COLUMNS" sql)
                            (list (list "name" (if scoped "varchar(17)" "int")
                                        "NO" nil "" (if scoped "other comment" "wrong"))))
                           ((string-match-p "SHOW KEYS" sql)
                            (when scoped '((nil nil nil nil "name"))))
                           ((string-match-p "KEY_COLUMN_USAGE" sql)
                            (when scoped
                              '(("name" "other" "parent" "id" "fk_parent"))))))))))
      (let ((column (car (clutch-db-column-details conn "people" "other"))))
        (should (equal (plist-get column :type) "varchar(17)"))
        (should (equal (plist-get column :comment) "other comment"))
        (should (plist-get column :primary-key))
        (should (equal (plist-get column :foreign-key)
                       '(:ref-table "parent" :ref-column "id"
                         :ref-schema "other" :constraint "fk_parent")))))))

(ert-deftest clutch-db-test-mysql-row-identity-uses-unique-scan-without-primary-key ()
  "MySQL row identity should still use unique indexes when no primary key exists."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :host "localhost" :database "test")))
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (_context _table) nil))
              ((symbol-function 'clutch-db-mysql--unique-not-null-identities)
               (lambda (context table &optional _schema)
                 (should (eq context conn))
                 (should (equal table "demo"))
                 '((:kind unique-key :name "uq_code" :columns ("code"))))))
      (should (equal (clutch-db-row-identity-candidates conn "demo")
                     '((:kind unique-key :name "uq_code" :columns ("code"))))))))

(ert-deftest clutch-db-test-mysql-unique-identities-use-show-keys ()
  "MySQL unique row identity lookup should use scoped SHOW KEYS metadata."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :host "localhost" :database "test"))
        observed-sql)
    (cl-letf (((symbol-function 'mysql-query)
               (lambda (context sql)
                 (should (eq context conn))
                 (setq observed-sql sql)
                 (make-mysql-result
                  :rows '(("demo" 0 "uq_pair" 2 "b" nil nil nil nil "" nil)
                          ("demo" 0 "uq_pair" 1 "a" nil nil nil nil "" nil)
                          ("demo" 0 "uq_nullable" 1 "maybe" nil nil nil nil "YES" nil))))))
      (should (equal (clutch-db-mysql--unique-not-null-identities conn "demo")
                     '((:kind unique-key :name "uq_pair" :columns ("a" "b")))))
      (should (string-prefix-p "SHOW KEYS FROM `demo`" observed-sql))
      (should-not (string-match-p "INFORMATION_SCHEMA" observed-sql)))))

(ert-deftest clutch-db-test-row-identity-skips-lower-priority-when-primary-key-exists ()
  "SQL row identity should not scan lower-priority candidates after PK."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (require 'clutch-db-sqlite)
  (require 'clutch-db-jdbc)
  (let ((conn (make-mysql-conn :host "localhost" :database "test"))
        unique-scan-called)
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (context table)
                 (should (eq context conn))
                 (should (equal table "demo"))
                 '("id")))
              ((symbol-function 'clutch-db-mysql--unique-not-null-identities)
               (lambda (_context _table &optional _schema)
                 (setq unique-scan-called t)
                 '((:kind unique-key :name "uq_code" :columns ("code"))))))
      (should (equal (clutch-db-row-identity-candidates conn "demo")
                     '((:kind primary-key :name "PRIMARY" :columns ("id")))))
      (should-not unique-scan-called)))
  (dolist (case `((,(clutch-db-test--make-pg-connection :database "test")
                   "demo" ("id")
                   clutch-db-pg--unique-not-null-identities
                   clutch-db-pg--ctid-identity
                   (:kind row-locator :name "ctid"))
                  (,(make-clutch-db-sqlite-conn :database "test.db")
                   "demo" ("id")
                   clutch-db-sqlite--unique-not-null-identities
                   clutch-db-sqlite--rowid-identity
                   (:kind row-locator :name "rowid"))
                  (,(make-clutch-jdbc-conn :conn-id 4
                                           :params '(:driver oracle))
                   "DEMO" ("ID")
                   clutch-jdbc--unique-not-null-identities
                   clutch-jdbc--rowid-identity
                   (:kind row-locator :name "ROWID"))))
    (pcase-let ((`(,conn ,table ,pk-columns ,unique-fn ,locator-fn
                   ,locator-value)
                 case))
      (cl-letf (((symbol-function 'clutch-jdbc--oracle-base-table-p)
                 (lambda (_conn _table) t)))
        (clutch-db-test--assert-row-identity-skips-lower-priority
         conn table pk-columns unique-fn locator-fn locator-value)))))

(ert-deftest clutch-db-test-jdbc-row-identity-index-lookup-is-table-scoped ()
  "Row identity must ask for one table's indexes, not the whole schema.
`clutch-db-list-objects' is uncached and schema-wide, so resolving identity
through it puts every index in the schema inside the user's query."
  (let ((conn (make-clutch-jdbc-conn :conn-id 4
                                     :params '(:driver oracle
                                               :schema "APP")))
        captured-op captured-params)
    (cl-letf (((symbol-function 'clutch-db-column-details)
               (lambda (_conn _table) '((:name "CODE" :nullable nil))))
              ((symbol-function 'clutch-db-list-objects)
               (lambda (&rest _args)
                 (error "Row identity must not enumerate schema-wide objects")))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout)
                 (setq captured-op op
                       captured-params params)
                 '(:indexes ((:name "DEMO_UQ" :type "INDEX"
                              :unique t :table "DEMO")))))
              ((symbol-function 'clutch-db-object-details)
               (lambda (_conn _entry) '("CODE"))))
      (should (equal (clutch-jdbc--unique-not-null-identities conn "DEMO")
                     '((:kind unique-key :name "DEMO_UQ" :columns ("CODE")))))
      (should (equal captured-op "get-indexes"))
      (should (equal (alist-get 'table captured-params) "DEMO"))
      (should (equal (alist-get 'schema captured-params) "APP"))
      (should (equal (alist-get 'conn-id captured-params) 4)))))

(ert-deftest clutch-db-test-jdbc-row-identity-skips-column-details-without-unique-index ()
  "A table with no unique index must not fetch column details.
They exist only to validate a unique index's columns, and they are the most
expensive request in the chain."
  (let ((conn (make-clutch-jdbc-conn :conn-id 4
                                     :params '(:driver oracle
                                               :schema "APP"))))
    (cl-letf (((symbol-function 'clutch-db-column-details)
               (lambda (_conn _table)
                 (error "Column details must not be fetched without a unique index")))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op _params &optional _timeout)
                 (should (equal op "get-indexes"))
                 '(:indexes ((:name "DEMO_IX" :type "INDEX"
                              :unique nil :table "DEMO"))))))
      (should-not (clutch-jdbc--unique-not-null-identities conn "DEMO")))))

(ert-deftest clutch-db-test-jdbc-table-objects-ask-for-one-table ()
  "Describe asks the agent for one table's indexes and triggers.
Before the warmup has loaded a category, describe used to show nothing
for it; listing the whole category instead would scan the schema."
  (let ((conn (make-clutch-jdbc-conn :conn-id 4
                                     :params '(:driver oracle
                                               :schema "APP")))
        calls)
    (cl-letf (((symbol-function 'clutch-db-list-objects)
               (lambda (&rest _args)
                 (error "Describe must not enumerate schema-wide objects")))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout)
                 (push (list op (alist-get 'table params)) calls)
                 (if (equal op "get-indexes")
                     '(:indexes ((:name "DEMO_IX" :type "INDEX"
                                  :unique nil :table "DEMO")))
                   '(:triggers ((:name "DEMO_TRG" :type "TRIGGER"
                                 :table "DEMO")))))))
      (should (equal (mapcar (lambda (e) (plist-get e :name))
                             (clutch-db-table-objects conn "DEMO" 'indexes))
                     '("DEMO_IX")))
      (should (equal (mapcar (lambda (e) (plist-get e :name))
                             (clutch-db-table-objects conn "DEMO" 'triggers))
                     '("DEMO_TRG")))
      (should (equal (nreverse calls)
                     '(("get-indexes" "DEMO") ("get-triggers" "DEMO")))))))

(ert-deftest clutch-db-test-table-objects-default-lists-nothing ()
  "A backend without a table-scoped lookup must not list a whole category.
Filtering the category listing ran a schema-wide query per describe."
  (cl-letf (((symbol-function 'clutch-db-list-objects)
             (lambda (&rest _) (ert-fail "the default listed a whole category"))))
    (should-not (clutch-db-table-objects
                 (make-clutch-db-sqlite-conn :database ":memory:") "t" 'indexes))))

(ert-deftest clutch-db-test-jdbc-name-search-only-for-oracle ()
  "Only Oracle matches an object name by prefix search; its listing is slow."
  (should (clutch-db-object-name-search-p
           (make-clutch-jdbc-conn :params '(:driver oracle))))
  (should-not (clutch-db-object-name-search-p
               (make-clutch-jdbc-conn :params '(:driver generic)))))

(ert-deftest clutch-db-test-sqlite-rowid-identity-in-memory ()
  "Only an unshadowed rowid of the table SQLite resolves can identify a row."
  (skip-unless (sqlite-available-p))
  (clutch-db-test--with-temp-sqlite conn "clutch-sqlite-rowid-"
    (dolist (case '(("" . "rowid")
                    (", RoWiD TEXT" . "_rowid_")
                    (", ROWID TEXT, _rowid_ AS (0)" . "oid")
                    (", ROWID TEXT, _rowid_ AS (0), oid INT" . nil)))
      (clutch-db-query conn (format "CREATE TABLE demo (name TEXT DEFAULT 'WITHOUT ROWID'%s)" (car case)))
      (clutch-db-query conn "INSERT INTO demo(name) VALUES ('one'), ('two')")
      (let ((candidate (car (clutch-db-row-identity-candidates conn "demo"))))
        (if (cdr case)
            (progn
              (should (equal (plist-get candidate :select-expressions) (list (cdr case))))
              (should (equal (sqlite-select
                              (clutch-db-sqlite-conn-handle conn)
                              (concat "SELECT name FROM demo WHERE " (plist-get candidate :where-sql))
                              [2])
                             '(("two")))))
          (should-not candidate)))
      (clutch-db-query conn "DROP TABLE demo"))
    (clutch-db-query conn "CREATE TABLE source (name TEXT)")
    (clutch-db-query conn "CREATE TEMP VIEW source AS SELECT name FROM main.source")
    (should-not (clutch-db-row-identity-candidates conn "source"))))

(ert-deftest clutch-db-test-sqlite-foreign-keys-async ()
  "SQLite foreign-key metadata should remain available through async dispatch."
  (skip-unless (sqlite-available-p))
  (clutch-db-test--with-temp-sqlite conn "clutch-sqlite-fk-"
    (clutch-db-query conn "CREATE TABLE accounts (id INTEGER PRIMARY KEY)")
    (clutch-db-query
     conn
     "CREATE TABLE users (account_id INTEGER REFERENCES accounts(id))")
    (let (timer-fn result)
      (cl-letf (((symbol-function 'run-with-idle-timer)
                 (lambda (_secs _repeat fn &rest _args)
                   (setq timer-fn fn)
                   'fake-timer)))
        (should (clutch-db-foreign-keys-async
                 conn "users" (lambda (value) (setq result value))))
        (funcall timer-fn)
        (should (equal result
                       '(("account_id" :ref-table "accounts"
                          :ref-column "id" :constraint 0))))))))

(ert-deftest clutch-db-test-sqlite-keys-pair-columns-in-both-directions ()
  "SQLite keys pair their columns, also with an implicit primary key.
A key that names no referenced columns takes the primary key in its own
order, and a table is found as referenced however its name is cased."
  (skip-unless (sqlite-available-p))
  (clutch-db-test--with-temp-sqlite conn "clutch-sqlite-keys-"
    (dolist (sql '("CREATE TABLE pair (a INT, b INT, PRIMARY KEY (b, a))"
                   "CREATE TABLE other (id INTEGER PRIMARY KEY)"
                   "CREATE TABLE child (x INT, y INT, o INT,
 FOREIGN KEY (o) REFERENCES other, FOREIGN KEY (x, y) REFERENCES Pair)"
                   "CREATE TABLE zed (z INT REFERENCES pair (a))"))
      (clutch-db-query conn sql))
    (should (equal (clutch-db-foreign-keys conn "child")
                   '(("x" :ref-table "Pair" :ref-column "b" :constraint 0)
                     ("y" :ref-table "Pair" :ref-column "a" :constraint 0)
                     ("o" :ref-table "other" :ref-column "id" :constraint 1))))
    (should (equal (clutch-db-referencing-keys conn "pair")
                   '((:table "child" :column "x" :ref-column "b" :constraint 0)
                     (:table "child" :column "y" :ref-column "a" :constraint 0)
                     (:table "zed" :column "z" :ref-column "a" :constraint 0))))))

(ert-deftest clutch-db-test-sqlite-memory-does-not-create-file ()
  "SQLite :memory: profiles should open an in-memory database."
  (skip-unless (sqlite-available-p))
  (let* ((dir (make-temp-file "clutch-sqlite-memory-" t))
         (default-directory (file-name-as-directory dir))
         conn)
    (unwind-protect
        (progn
          (setq conn (clutch-db-sqlite-connect '(:database ":memory:")))
          (clutch-db-query conn "CREATE TABLE demo (id INTEGER)")
          (should-not (file-exists-p (expand-file-name ":memory:" dir))))
      (when conn
        (clutch-db-disconnect conn))
      (delete-directory dir t))))

(ert-deftest clutch-db-test-sqlite-returning-yields-result-rows ()
  "SQLite DML with RETURNING should produce columns and rows."
  :tags '(:smoke)
  (skip-unless (sqlite-available-p))
  (clutch-db-test--with-temp-sqlite conn "clutch-sqlite-returning-"
    (clutch-db-query conn "CREATE TABLE demo (id INTEGER PRIMARY KEY, name TEXT)")
    (let ((result (clutch-db-query
                   conn
                   "INSERT INTO demo (name) VALUES ('a') RETURNING id, name")))
      (should (equal (mapcar (lambda (col) (plist-get col :name))
                             (clutch-db-result-columns result))
                     '("id" "name")))
      (should (equal (clutch-db-result-rows result) '((1 "a"))))
      (should-not (clutch-db-result-affected-rows result)))))

(ert-deftest clutch-db-test-jdbc-object-definition-table-uses-oracle-style-identifiers ()
  "Oracle synthesized JDBC DDL should quote only identifiers that need it."
  (let ((conn (make-clutch-jdbc-conn :conn-id 4
                                     :params '(:driver oracle :schema "CLUTCH"))))
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn _op _params &optional _timeout-seconds)
                 `(:columns ((:name "PK_MAIN" :type "CHAR"
                             :nullable ,clutch-jdbc--json-false)
                             (:name "TYPE" :type "VARCHAR2"
                             :nullable ,clutch-jdbc--json-false)
                             (:name "ACTION" :type "VARCHAR2"
                             :nullable ,clutch-jdbc--json-false)
                             (:name "mixedCase" :type "VARCHAR2"
                             :nullable ,clutch-jdbc--json-false))))))
      (let ((ddl (clutch-db-object-definition
                  conn '(:name "APP_EVENT_DATA" :type "TABLE"))))
        (should (string-match-p "CREATE TABLE APP_EVENT_DATA" ddl))
        (should (string-match-p "PK_MAIN CHAR" ddl))
        (should (string-match-p "\"TYPE\" VARCHAR2" ddl))
        (should (string-match-p "\"ACTION\" VARCHAR2" ddl))
        (should (string-match-p "\"mixedCase\" VARCHAR2" ddl))
        (should-not (string-match-p "\"APP_EVENT_DATA\"" ddl))
        (should-not (string-match-p "\"PK_MAIN\"" ddl))))))

(ert-deftest clutch-db-test-jdbc-oracle-row-identity-falls-back-to-rowid ()
  "Oracle JDBC should offer ROWID when no logical key is available."
  (let ((conn (make-clutch-jdbc-conn :conn-id 4
                                     :params '(:driver oracle
                                               :schema "CLUTCH"))))
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (_conn _table) nil))
              ((symbol-function 'clutch-jdbc--unique-not-null-identities)
               (lambda (_conn _table) nil))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params)
                 (should (equal op "search-tables"))
                 (should (equal (alist-get 'table params) "DEMO"))
                 (should (equal (alist-get 'schema params) "CLUTCH"))
                 '(:tables ((:name "DEMO" :type "TABLE"
                             :schema "CLUTCH" :source-schema "CLUTCH"))))))
      (should (equal (clutch-db-row-identity-candidates conn "DEMO")
                     '((:kind row-locator
                        :name "ROWID"
                        :select-expressions ("ROWID")
                        :where-sql "ROWID = ?"))))
      (should-not (clutch-db-row-identity-candidates conn "Demo")))))

(ert-deftest clutch-db-test-jdbc-oracle-row-identity-skips-dictionary-view ()
  "Oracle JDBC should not offer ROWID for dictionary views."
  (let ((conn (make-clutch-jdbc-conn :conn-id 4
                                     :params '(:driver oracle
                                               :schema "CLUTCH"))))
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (_conn _table) nil))
              ((symbol-function 'clutch-jdbc--unique-not-null-identities)
               (lambda (_conn _table) nil))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn _op params)
                 (should (equal (alist-get 'prefix params) "ALL_TABLES"))
                 '(:tables ((:name "ALL_TABLES" :type "PUBLIC SYNONYM"
                             :schema "SYS" :source-schema "PUBLIC")
                            (:name "ALL_TABLES_OLD" :type "TABLE"
                             :schema "CLUTCH" :source-schema "CLUTCH"))))))
      (should-not (clutch-db-row-identity-candidates conn "ALL_TABLES")))))

(ert-deftest clutch-db-test-jdbc-refresh-schema-async-returns-table-names ()
  "Read every schema page asynchronously and publish only table names."
  (let ((conn (make-clutch-jdbc-conn :conn-id 9
                                     :params '(:driver oracle :user "scott" :rpc-timeout 30)))
        pending callback-result)
    (cl-letf (((symbol-function 'clutch-db-live-p) (lambda (_conn) t))
              ((symbol-function 'clutch-jdbc--rpc-on-conn)
               (lambda (&rest _) (ert-fail "Schema refresh waited synchronously")))
              ((symbol-function 'clutch-jdbc--rpc-async)
               (lambda (op _params callback &rest _)
                 (push (cons op callback) pending)
                 42)))
      (should (clutch-db-refresh-schema-async
               conn (lambda (tables) (setq callback-result tables))))
      (should (equal (caar pending) "get-tables"))
      (funcall (cdr (pop pending))
               '(:cursor-id 7 :rows (("USERS" "TABLE" "SCOTT" "SCOTT")
                                    ("ORDERS_VIEW" "VIEW" "SCOTT" "SCOTT"))))
      (should-not callback-result)
      (should (equal (caar pending) "fetch"))
      (funcall (cdr (pop pending))
               '(:done t :rows (("PUBLIC_ORDERS" "SYNONYM" "APP" "PUBLIC")
                                ("ORDERS" "TABLE" "SCOTT" "SCOTT"))))
      (should (equal callback-result '("USERS" "ORDERS")))
      (should-not pending))))

(ert-deftest clutch-db-test-jdbc-list-table-entries-preserves-source-schema ()
  "JDBC table entry listing should preserve schema/source metadata."
  (let ((conn (make-clutch-jdbc-conn :conn-id 9
                                     :params '(:driver oracle :user "app"))))
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (&rest _args)
                 '(:cursor-id nil
                   :columns ("name" "type" "schema" "source_schema" "comment")
                   :rows (("ORDERS" "SYNONYM" "DATA_OWNER" "APP")
                          ("USERS" "TABLE" "APP" "APP" "用户")
                          ("USER_TABLES" "PUBLIC SYNONYM" "SYS" "PUBLIC"))
                   :done t))))
      (let ((entries (clutch-db-list-table-entries conn)))
        (should (equal entries
                       '((:name "ORDERS" :type "SYNONYM" :schema "DATA_OWNER" :source-schema "APP")
                         (:name "USERS" :type "TABLE" :schema "APP" :source-schema "APP" :comment "用户")
                         (:name "USER_TABLES" :type "PUBLIC SYNONYM" :schema "SYS" :source-schema "PUBLIC"))))))))

(ert-deftest clutch-db-test-jdbc-table-comment-async-uses-table-search-remarks ()
  "JDBC table-comment async should use table remarks surfaced by search-tables."
  (let ((conn (make-clutch-jdbc-conn :conn-id 9
                                     :params '(:driver generic
                                               :schema "APP")))
        captured-op captured-params callback-result)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc-async)
               (lambda (op params callback &optional _errback _timeout _conn)
                 (setq captured-op op)
                 (setq captured-params params)
                 (funcall callback
                          '(:tables ((:name "ORDERS" :type "TABLE"
                                       :schema "APP" :source-schema "APP"
                                       :comment "订单")
                                      (:name "ORDER_LOG" :type "TABLE"
                                       :schema "APP" :source-schema "APP"
                                       :comment "日志"))))
                 t)))
      (should (clutch-db-table-comment-async
               conn "ORDERS" (lambda (comment)
                               (setq callback-result comment))))
      (should (equal captured-op "search-tables"))
      (should (equal (alist-get 'prefix captured-params) "ORDERS"))
      (should (equal callback-result "订单")))))

(ert-deftest clutch-db-test-jdbc-table-comment-uses-table-search-remarks ()
  "JDBC table-comment should use remarks surfaced by search-tables."
  (let ((conn (make-clutch-jdbc-conn :conn-id 9
                                     :params '(:driver generic
                                               :schema "APP"))))
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout)
                 (should (equal op "search-tables"))
                 (should (equal (alist-get 'prefix params) "ORDERS"))
                 '(:tables ((:name "ORDERS" :type "TABLE"
                              :schema "APP" :source-schema "APP"
                              :comment "订单"))))))
      (should (equal (clutch-db-table-comment conn "ORDERS") "订单")))))

(ert-deftest clutch-db-test-jdbc-table-comment-skips-special-metadata-paths ()
  "JDBC table comments should not probe special metadata paths."
  (dolist (driver '(oracle clickhouse))
    (let ((conn (make-clutch-jdbc-conn :conn-id 9
                                       :params `(:driver ,driver
                                                 :schema "APP")))
          rpc-called)
      (cl-letf (((symbol-function 'clutch-jdbc--rpc)
                 (lambda (&rest _args)
                   (setq rpc-called t)))
                ((symbol-function 'clutch-jdbc--rpc-async)
                 (lambda (&rest _args)
                   (setq rpc-called t)
                   t)))
        (should-not (clutch-db-table-comment conn "ORDERS"))
        (should-not (clutch-db-table-comment-async
                     conn "ORDERS" #'ignore))
        (should-not rpc-called)))))

(ert-deftest clutch-db-test-jdbc-refresh-schema-async-scheduling ()
  "Async JDBC schema refresh should respect the idle delay."
  (let ((conn (make-clutch-jdbc-conn :conn-id 9
                                     :process 'fake-proc
                                     :params '(:driver oracle :user "scott")))
        sent
        timer-fn
        timer-delay)
    (cl-letf (((symbol-function 'clutch-db-live-p) (lambda (_conn) t))
              ((symbol-function 'run-with-idle-timer)
               (lambda (secs _repeat fn &rest _args)
                 (setq timer-delay secs
                       timer-fn fn)
                 'fake-idle-timer))
              ((symbol-function 'clutch-jdbc--rpc-async)
               (lambda (&rest _args)
                 (setq sent t)
                 42)))
      (should (clutch-db-refresh-schema-async conn #'ignore nil 0.75))
      (should (equal timer-delay 0.75))
      (should-not sent)
      (funcall timer-fn)
      (should sent))))

(ert-deftest clutch-db-test-native-metadata-does-not-wait-for-wire ()
  "Native metadata entry points dispatch without synchronous query calls."
  (require 'clutch-db-pg)
  (require 'clutch-db-mysql)
  (dolist (backend '(pg mysql))
    (let ((conn (if (eq backend 'pg)
                    (clutch-db-test--make-pg-connection :database "test")
                  (make-mysql-conn :database "test"))))
      (dolist (operation '(schema columns details comment foreign objects))
        (ert-info ((format "%s %s" backend operation))
          (let (pending done sent failure)
            (clutch-db-test--with-pgsql-results
              (cl-letf (((symbol-function 'pgsql-live-p) (lambda (_) t))
                        ((symbol-function 'mysql-live-p) (lambda (_) t))
                        ((symbol-function 'pgsql-busy-p) (lambda (_) nil))
                        ((symbol-function 'mysql-busy-p) (lambda (_) nil))
                        ((symbol-function 'pgsql-exec)
                         (lambda (&rest _) (ert-fail "Synchronous PG query")))
                        ((symbol-function 'mysql-query)
                         (lambda (&rest _) (ert-fail "Synchronous MySQL query")))
                        ((symbol-function 'run-with-idle-timer)
                         (lambda (&rest _) (ert-fail "Synchronous idle fallback")))
                        ((symbol-function 'pgsql-exec-async)
                         (lambda (_conn sql reply) (push sql sent) (setq pending reply)))
                        ((symbol-function 'mysql-query-async)
                         (lambda (_conn sql reply) (push sql sent) (setq pending reply))))
                (cl-labels ((finish (_value) (cl-incf done))
                            (fail (message) (setq failure message)))
                  (setq done 0)
                  (should
                   (pcase operation
                     ('schema (clutch-db-refresh-schema-async conn #'finish #'fail))
                     ('columns (clutch-db-list-columns-async conn "users" #'finish #'fail))
                     ('details (clutch-db-column-details-async conn "users" #'finish #'fail))
                     ('comment (clutch-db-table-comment-async conn "users" #'finish #'fail))
                     ('foreign (clutch-db-foreign-keys-async conn "users" #'finish #'fail))
                     ('objects (clutch-db-list-objects-async conn 'indexes #'finish #'fail))))
                  (should sent)
                  (should (= done 0))
                  (while pending
                    (let ((reply pending))
                      (setq pending nil)
                      (funcall reply (if (eq backend 'pg)
                                         (clutch-db-test--make-pg-result :rows nil)
                                       (make-mysql-result :rows nil)) nil)))
                  (should-not failure)
                  (should (= done 1))
                  (when (eq operation 'columns)
                    (let ((clutch-db--foreground-connections (make-hash-table :test 'eq)) retry)
                      (setq sent nil pending nil done 0)
                      (puthash conn 1 clutch-db--foreground-connections)
                      (cl-letf (((symbol-function 'run-with-timer)
                                 (lambda (_delay _repeat fn) (setq retry fn))))
                        (clutch-db-list-columns-async conn "users" #'finish #'fail)
                        (should-not sent)
                        (should retry)
                        (remhash conn clutch-db--foreground-connections)
                        (funcall retry)
                        (should sent)
                        (funcall pending (if (eq backend 'pg)
                                             (clutch-db-test--make-pg-result :rows nil)
                                           (make-mysql-result :rows nil)) nil)
                        (should (= done 1))))))))))))))

(ert-deftest clutch-db-test-xtdb-async-schedules-idle-call ()
  "XTDB keeps dialect-specific metadata on its existing idle fallback."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-pg--make-xtdb-connection
               :client (clutch-db-test--make-pg-client :database "xtdb"))))
    (dolist (case '((refresh-schema . ("users" "orders"))
                    (list-columns . ("id" "name"))
                    (column-details . ((:name "id" :type "integer")))
                    (table-comment . "Users table")
                    (foreign-keys . (("account_id" :ref-table "accounts" :ref-column "id")))
                    (list-objects . ((:name "users_pkey" :type "INDEX")))))
      (let ((op (car case))
            (expected (cdr case))
            callback-result
            scheduled)
        (clutch-db-test--with-immediate-idle-metadata scheduled
          (cl-letf (((symbol-function 'clutch-db-list-tables)
                     (lambda (context)
                       (should (eq context conn))
                       '("users" "orders")))
                    ((symbol-function 'clutch-db-list-columns)
                     (lambda (context table)
                       (should (eq context conn))
                       (should (equal table "users"))
                       '("id" "name")))
                    ((symbol-function 'clutch-db-column-details)
                     (lambda (context table)
                       (should (eq context conn))
                       (should (equal table "users"))
                       '((:name "id" :type "integer"))))
                    ((symbol-function 'clutch-db-table-comment)
                     (lambda (context table &optional _schema)
                       (should (eq context conn))
                       (should (equal table "users"))
                       "Users table"))
                    ((symbol-function 'clutch-db-foreign-keys)
                     (lambda (context table)
                       (should (eq context conn))
                       (should (equal table "users"))
                       '(("account_id" :ref-table "accounts"
                          :ref-column "id"))))
                    ((symbol-function 'clutch-db-list-objects)
                     (lambda (context category)
                       (should (eq context conn))
                       (should (eq category 'indexes))
                       '((:name "users_pkey" :type "INDEX")))))
            (should
             (pcase op
               ('refresh-schema
                (clutch-db-refresh-schema-async
                 conn (lambda (value) (setq callback-result value))))
               ('list-columns
                (clutch-db-list-columns-async
                 conn "users" (lambda (value) (setq callback-result value))))
               ('column-details
                (clutch-db-column-details-async
                 conn "users" (lambda (value) (setq callback-result value))))
               ('table-comment
                (clutch-db-table-comment-async
                 conn "users" (lambda (value) (setq callback-result value))))
               ('foreign-keys
                (clutch-db-foreign-keys-async
                 conn "users" (lambda (value) (setq callback-result value))))
               ('list-objects
                (clutch-db-list-objects-async
                 conn 'indexes (lambda (value) (setq callback-result value))))))
            (should (equal scheduled '(0 nil)))
            (should (equal callback-result expected))))))))

(ert-deftest clutch-db-test-native-completion-deferred-columns-dispatches-by-adapter ()
  "PostgreSQL and MySQL adapters should advertise deferred column completion."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (should
   (clutch-db-completion-deferred-columns-p
    (make-mysql-conn :host "127.0.0.1" :port 3306)))
  (should
   (clutch-db-completion-deferred-columns-p
    (clutch-db-test--make-pg-connection :host "127.0.0.1" :port 5432))))

(ert-deftest clutch-db-test-native-schema-refresh-accepts-idle-delay ()
  "Native refresh delays dispatch and then sends through the async wire API."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "mysql")) callback-result timer-fn sent)
    (cl-letf (((symbol-function 'run-with-idle-timer)
               (lambda (secs repeat fn &rest _)
                 (should (= secs 0.75))
                 (should-not repeat)
                 (setq timer-fn fn)))
              ((symbol-function 'clutch-db-live-p) (lambda (_) t))
              ((symbol-function 'mysql-busy-p) (lambda (_) nil))
              ((symbol-function 'mysql-query-async)
               (lambda (actual sql reply)
                 (should (eq actual conn))
                 (should (equal sql "SHOW TABLES"))
                 (setq sent t)
                 (funcall reply (make-mysql-result :rows '(("users") ("orders"))) nil))))
      (should (clutch-db-refresh-schema-async
               conn (lambda (value) (setq callback-result value)) nil 0.75))
      (should-not sent)
      (funcall timer-fn)
      (should sent)
      (should (equal callback-result '("users" "orders"))))))

(ert-deftest clutch-db-test-idle-metadata-call-reschedule-contract ()
  "Idle metadata calls should reschedule while background work must defer."
  (dolist (mode '(busy foreground-active))
    (ert-info ((format "mode: %s" mode))
      (let ((conn (clutch-db-test--make-pg-connection :host "127.0.0.1" :port 5432
                                              :user "postgres" :database "test"))
            (clutch-db--foreground-connections (make-hash-table :test 'eq))
            timers
            callback-result
            (query-count 0)
            (busy-states (if (eq mode 'busy) '(t nil) '(nil))))
        (when (eq mode 'foreground-active)
          (puthash conn t clutch-db--foreground-connections))
        (cl-letf (((symbol-function 'run-with-idle-timer)
                   (lambda (_secs _repeat fn &rest args)
                     (push (lambda () (apply fn args)) timers)
                     'fake-timer))
                  ((symbol-function 'clutch-db-live-p)
                   (lambda (_conn) t))
                  ((symbol-function 'clutch-db-busy-p)
                   (lambda (_conn)
                     (prog1 (car busy-states)
                       (setq busy-states (or (cdr busy-states) '(nil))))))
                  ((symbol-function 'clutch-db-list-columns)
                   (lambda (context table)
                     (should (eq context conn))
                     (should (equal table "users"))
                     (cl-incf query-count)
                     '("id" "name"))))
          (should (clutch-db--schedule-idle-metadata-call
                   conn (lambda (columns) (setq callback-result columns))
                   nil #'clutch-db-list-columns nil "users"))
          (should (= (length timers) 1))
          (funcall (pop timers))
          (should-not callback-result)
          (should (= query-count 0))
          (should (= (length timers) 1))
          (when (eq mode 'foreground-active)
            (remhash conn clutch-db--foreground-connections))
          (funcall (pop timers))
          (should (equal callback-result '("id" "name")))
          (should (= query-count 1)))))))

(ert-deftest clutch-db-test-idle-metadata-calls-serialize-per-connection ()
  "Idle metadata calls for one connection should not run reentrantly."
  (let ((conn 'fake-conn)
        (clutch-db--idle-metadata-connections (make-hash-table :test 'eq))
        timers
        results
        (active 0)
        (max-active 0))
    (cl-letf (((symbol-function 'run-with-idle-timer)
               (lambda (_secs _repeat fn &rest args)
                 (setq timers (append timers (list (cons fn args))))
                 'fake-timer))
              ((symbol-function 'clutch-db-live-p)
               (lambda (_conn) t))
              ((symbol-function 'clutch-db-busy-p)
               (lambda (_conn) nil)))
      (cl-labels ((run-next-timer ()
                    (pcase-let ((`(,fn . ,args) (pop timers)))
                      (apply fn args)))
                  (second-call (_conn)
                    (cl-incf active)
                    (setq max-active (max max-active active))
                    (cl-decf active)
                    'second)
                  (first-call (_conn)
                    (cl-incf active)
                    (setq max-active (max max-active active))
                    (run-next-timer)
                    (cl-decf active)
                    'first))
        (clutch-db--schedule-idle-metadata-call
         conn (lambda (value) (push value results)) nil #'first-call)
        (clutch-db--schedule-idle-metadata-call
         conn (lambda (value) (push value results)) nil #'second-call)
        (run-next-timer)
        (while timers
          (run-next-timer))
        (should (= max-active 1))
        (should (equal (sort results
                             (lambda (a b)
                               (string< (symbol-name a) (symbol-name b))))
                       '(first second)))))))

(ert-deftest clutch-db-test-jdbc-list-columns-async-maps-column-names ()
  "JDBC async column-name preheat should normalize the returned names."
  (let ((conn (make-clutch-jdbc-conn :conn-id 9
                                     :params '(:driver oracle :user "scott")))
        callback-result)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc-async)
               (lambda (_op _params callback &optional _errback _timeout _conn)
                 (funcall callback
                          '(:columns ((:name "ID" :type "NUMBER")
                                      (:name "NAME" :type "VARCHAR2"))))
                 42)))
      (should (clutch-db-list-columns-async
               conn "USERS"
               (lambda (columns)
                 (setq callback-result columns))))
      (should (equal callback-result '("ID" "NAME"))))))

;;;; Unit tests — clutch-jdbc--collect-table-entries

(ert-deftest clutch-db-test-jdbc-collect-table-entries-contract ()
  "JDBC table entry collection should handle cursor responses."
  (let ((conn (make-clutch-jdbc-conn :params '(:driver oracle :user "scott"))))
    (dolist (case
             '((:label "complete first batch"
                       :response (:rows (("USERS" "TABLE" "SCOTT")) :done t)
                       :expected ((:name "USERS" :type "TABLE" :schema "SCOTT"
                                         :source-schema "SCOTT")))
               (:label "empty result"
                       :response (:rows nil :done t)
                       :expected nil)
               (:label "cursor continuation"
                       :response (:rows (("USERS" "TABLE" "SCOTT"))
                                        :cursor-id 42
                                        :done nil)
                       :fetch-rows (("PRODUCTS" "TABLE" "SCOTT"))
                       :fetch-cursor 42
                       :expected ((:name "USERS" :type "TABLE" :schema "SCOTT"
                                         :source-schema "SCOTT")
                                  (:name "PRODUCTS" :type "TABLE" :schema "SCOTT"
                                         :source-schema "SCOTT")))))
      (ert-info ((plist-get case :label))
        (let (fetch-cursor-id)
          (cl-letf (((symbol-function 'clutch-jdbc--fetch-all)
                     (lambda (_conn cursor-id)
                       (setq fetch-cursor-id cursor-id)
                       (plist-get case :fetch-rows))))
            (should (equal (clutch-jdbc--collect-table-entries
                            conn
                            (plist-get case :response))
                           (plist-get case :expected)))
            (should (equal fetch-cursor-id
                           (plist-get case :fetch-cursor)))))))))

(ert-deftest clutch-db-test-jdbc-list-table-entries-keeps-object-types ()
  "Oracle table discovery preserves object types and distinct schema matches."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :params '(:driver oracle :user "scott"))))
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op _params &optional _timeout)
                 (should (equal op "get-tables"))
                 '(:rows (("USERS" "TABLE" "SCOTT" "SCOTT")
                          ("USER_VIEW" "VIEW" "SCOTT" "SCOTT")
                          ("USER_SYM" "SYNONYM" "SCOTT" "APP"))
                         :done t))))
      (should
       (equal (clutch-db-list-table-entries conn)
              '((:name "USERS" :type "TABLE" :schema "SCOTT"
                       :source-schema "SCOTT")
                (:name "USER_VIEW" :type "VIEW" :schema "SCOTT"
                       :source-schema "SCOTT")
                (:name "USER_SYM" :type "SYNONYM" :schema "SCOTT"
                       :source-schema "APP")))))
    (let ((queries 0))
      (cl-letf (((symbol-function 'clutch-jdbc--rpc)
                 (lambda (_conn op _params &optional _timeout)
                   (ert-fail (list "Unexpected metadata operation" op))))
                ((symbol-function 'clutch-db-query)
                 (lambda (_conn _sql)
                   (cl-incf queries)
                   (make-clutch-db-result
                    :rows '(("ORDERS" "TABLE" "APP" "APP")
                            ("ORDERS" "TABLE" "HISTORY" "HISTORY"))))))
        (should (equal (clutch-db-list-table-entries conn t)
                       '((:name "ORDERS" :type "TABLE" :schema "APP"
                                :source-schema "APP")
                         (:name "ORDERS" :type "TABLE" :schema "HISTORY"
                                :source-schema "HISTORY"))))
        (should (= queries 1))))))

(ert-deftest clutch-db-test-jdbc-conn-catalog-clickhouse-defaults-to-database ()
  "ClickHouse JDBC metadata should use :database as the default catalog."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :params '(:driver clickhouse
                                               :database "default"))))
    (should (equal (clutch-jdbc--conn-catalog conn) "default"))))

(ert-deftest clutch-db-test-sql-interface-mongodb-uses-limit-offset-pagination ()
  "MongoDB SQL Interface should use SQL Interface LIMIT/OFFSET pagination."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :driver 'mongodb
                                     :params '(:driver mongodb
                                               :surface sql-interface))))
    (should (equal (clutch-db-build-paged-sql
                    conn "SELECT * FROM users" 2 25)
                   "SELECT * FROM users LIMIT 25 OFFSET 50"))))

(ert-deftest clutch-db-test-sql-interface-mongodb-bson-types-map-to-clutch-categories ()
  "MongoDB SQL Interface JDBC BSON type names should map to useful display categories."
  (should (eq (clutch-jdbc--type-category "DOCUMENT") 'json))
  (should (eq (clutch-jdbc--type-category "ARRAY") 'json))
  (should (eq (clutch-jdbc--type-category "BINDATA") 'blob))
  (should (eq (clutch-jdbc--type-category "OBJECTID") 'text)))

;;;; Unit tests — native MongoDB Clutch adapter

;; Protocol-level mongodb.el tests live in the standalone mongodb.el repository.

(defun clutch-db-test--make-mongodb-conn (&optional database client)
  "Return a lightweight native MongoDB Clutch connection for unit tests."
  (make-clutch-mongodb-conn
   :database (or database "app")
   :client (or client 'mongodb-client)))

(ert-deftest clutch-db-test-mongodb-endpoint-metadata-uses-effective-client-state ()
  "URL connections should expose normalized endpoint metadata from mongodb.el."
  (let ((conn (clutch-db-test--make-mongodb-conn "app" 'mongodb-client)))
    (cl-letf (((symbol-function 'mongodb-connection-host)
               (lambda (_client) "db.internal"))
              ((symbol-function 'mongodb-connection-port)
               (lambda (_client) 27018))
              ((symbol-function 'mongodb-connection-username)
               (lambda (_client) "reporter")))
      (should (equal (clutch-db-host conn) "db.internal"))
      (should (= (clutch-db-port conn) 27018))
      (should (equal (clutch-db-user conn) "reporter")))))

(ert-deftest clutch-db-test-mongodb-object-browse-query-uses-helper-syntax ()
  "Native MongoDB should provide object browsing syntax from the adapter."
  (let ((conn (clutch-db-test--make-mongodb-conn)))
    (dolist (case '(("users" . "db.getCollection(\"users\").find({}).limit(20);")
                    ("order-items" . "db.getCollection(\"order-items\").find({}).limit(20);")))
      (pcase-let ((`(,collection . ,expected) case))
        (should (equal (clutch-db-object-browse-query
                        conn (list :name collection :type "COLLECTION"))
                       expected))))))

(ert-deftest clutch-db-test-mongodb-ensure-mongodb-api-does-not-reload-stale-feature ()
  "Native MongoDB should report stale public APIs instead of reloading libraries."
  (let (loaded)
    (cl-letf (((symbol-function 'featurep)
               (lambda (feature &optional _subfeature)
                 (eq feature 'mongodb)))
              ((symbol-function 'fboundp)
               (lambda (symbol)
                 (not (eq symbol 'mongodb-connection-host))))
              ((symbol-function 'locate-library)
               (lambda (library)
                 (and (equal library "mongodb") "/tmp/mongodb.el")))
              ((symbol-function 'load)
               (lambda (file &rest _args)
                 (setq loaded file)
                 t)))
      (let ((err (should-error
                  (clutch-db--ensure-client-api
                   'mongodb "MongoDB" clutch-mongodb--required-mongodb-functions)
                  :type 'clutch-db-error)))
        (should (string-match-p "requires current mongodb.el public API"
                                (error-message-string err)))
        (should (string-match-p "mongodb-connection-host"
                                (error-message-string err))))
      (should-not loaded))))

(ert-deftest clutch-db-test-mongodb-errors-translate-labels-to-details-plist ()
  "Native MongoDB should translate labeled protocol errors to Clutch error shape."
  (let ((err (should-error
              (clutch-mongodb--with-mongodb-errors
                (signal 'mongodb-error
                        '("boom" :error-labels
                          ("TransientTransactionError"))))
              :type 'clutch-db-error)))
    (should (equal (cadr err) "boom"))
    (should (plistp (nth 2 err)))
    (should (equal (plist-get (nth 2 err) :mongodb-error-labels)
                   '("TransientTransactionError")))
    (should (equal
             (plist-get
              (clutch--make-connection-error-details
               '(:backend mongodb
                 :host "127.0.0.1"
                 :port 27017
                 :database "app")
               err)
              :mongodb-error-labels)
             '("TransientTransactionError")))))

(ert-deftest clutch-db-test-mongodb-connect-native-contract ()
  "Native MongoDB connect should pass params and use the client database."
  (dolist (case
           '((saved-params
              (:host "127.0.0.1"
               :port 27017
               :database "app"
               :auth-database "admin"
               :user "reporter"
               :password "s p"
               :tls t
               :props (("retryWrites" . "true")))
              "app"
              t)
             (url-database
              (:url "mongodb+srv://cluster.example.net/analytics?retryWrites=true")
              "analytics"
              nil)))
    (pcase-let ((`(,label ,params ,database ,check-captured) case))
      (ert-info ((format "case: %s" label))
        (let (captured-params)
          (cl-letf (((symbol-function 'mongodb-connect)
                     (lambda (params)
                       (setq captured-params params)
                       (make-mongodb-conn :database database :closed nil))))
            (let ((conn (clutch-mongodb-connect params)))
              (should (eq (clutch-db-backend-key conn) 'mongodb))
              (should (equal (clutch-db-display-name conn) "MongoDB"))
              (should (equal (clutch-db-database conn) database))
              (should (mongodb-conn-p (clutch-mongodb-conn-client conn)))
              (when check-captured
                (should (equal captured-params params))))))))))

(ert-deftest clutch-db-test-mongodb-switch-keeps-the-authentication-database ()
  "A MongoDB switch should come back on reconnect and keep where it authenticates.
It wrote :database, which mongodb.el also takes for the authentication
database when authSource names none, so the reconnect of a user defined
in admin failed; and a :url naming a database won over it, so the
reconnect returned there."
  (let ((params (clutch-db-update-namespace-params
                 (clutch-db-test--make-mongodb-conn "dbb")
                 '(:backend mongodb :host "h" :user "root"))))
    (should (equal (plist-get params :schema) "dbb"))
    (should-not (plist-get params :database)))
  (pcase-dolist (`(,params ,client-database)
                 '(((:backend mongodb :url "mongodb://h/dba" :schema "dbb") "dba")
                   ((:backend mongodb :host "h" :user "root" :schema "dbb") "test")))
    (ert-info ((format "%S" params))
      (let (captured)
        (cl-letf (((symbol-function 'mongodb-connect)
                   (lambda (params)
                     (setq captured params)
                     (make-mongodb-conn :database client-database :closed nil))))
          (let ((conn (clutch-mongodb-connect params)))
            (should (equal (clutch-db-current-schema conn) "dbb"))
            (should-not (plist-get captured :database))))))))

(ert-deftest clutch-db-test-mongodb-connect-sql-interface-delegates-to-jdbc ()
  "MongoDB SQL Interface should stay under the mongodb backend but use JDBC."
  (let (captured-driver captured-params)
    (cl-letf (((symbol-function 'clutch-db-jdbc-connect)
               (lambda (driver params)
                 (setq captured-driver driver
                       captured-params params)
                 'jdbc-conn))
              ((symbol-function 'clutch-db--ensure-client-api)
               (lambda (&rest _args)
                 (ert-fail "SQL Interface should not load native mongodb.el API"))))
      (should (eq (clutch-mongodb-connect
                   '(:surface "sql-interface"
                     :host "cluster0.a.query.mongodb.net"
                     :database "analytics"))
                  'jdbc-conn))
      (should (eq captured-driver 'mongodb))
      (should (equal captured-params
                     '(:surface "sql-interface"
                       :host "cluster0.a.query.mongodb.net"
                       :database "analytics"))))))

(ert-deftest clutch-db-test-mongodb-list-index-objects ()
  "Native MongoDB indexes should map into Clutch object metadata."
  (let* ((conn (clutch-db-test--make-mongodb-conn "app" 'client))
         (id-index (mongodb-document
                    `(("name" . "_id_")
                      ("key" . ,(mongodb-document '(("_id" . 1)))))))
         (email-index (mongodb-document
                       `(("name" . "email_idx")
                         ("key" . ,(mongodb-document '(("email" . 1))))
                         ("unique" . t)))))
    (cl-letf (((symbol-function 'mongodb-list-collections)
               (lambda (_client _database &optional _filter _options)
                 '("users")))
              ((symbol-function 'mongodb-list-indexes)
               (lambda (_client database collection)
                 (should (equal database "app"))
                 (should (equal collection "users"))
                 (list id-index email-index))))
      (let* ((entries (clutch-db-list-objects conn 'indexes))
             (email-entry (cadr entries)))
        (should (equal (mapcar (lambda (entry) (plist-get entry :identity))
                               entries)
                       '("users._id_" "users.email_idx")))
        (should (equal (plist-get email-entry :name) "email_idx"))
        (should (equal (plist-get email-entry :schema) "app"))
        (should (equal (plist-get email-entry :target-table) "users"))
        (should (eq (plist-get email-entry :unique) t))
        (should (equal (clutch-db-object-details conn email-entry)
                       '((:name "email" :position 1 :descend "ASC"))))
        (should (string-match-p
                 "\"name\":\"email_idx\""
                 (clutch-db-object-definition conn email-entry)))))))

(ert-deftest clutch-db-test-mongodb-grid-keeps-sparse-typed-source-documents ()
  "Grid indexing preserves missing/null, BSON values and first duplicate keys."
  (let* ((docs (list (list '("score" . 1) '("score" . 999)
                           '("nullable" . 2) (cons "wrapped" (mongodb-int64 7)))
                     '(("_id" . 2) ("nullable") ("nested" . []) ("flag" . :false))
                     (list '("score" . 3) '("nested" . (("v" . 1)))
                           (cons "wrapped" (mongodb-int64 8)) '("flag" . t))))
         (original (copy-tree docs))
         (result (clutch-mongodb--result-from-docs nil docs))
         (columns (clutch-db-result-columns result)))
    (should (equal (clutch-db-result-column-names columns)
                   '("_id" "score" "nullable" "wrapped" "nested" "flag"
                     "clutch__document")))
    (should (equal (mapcar (lambda (col) (plist-get col :type-category)) columns)
                   '(numeric numeric text numeric json text json)))
    (should (equal (mapcar (lambda (row) (butlast row)) (clutch-db-result-rows result))
                   '((nil 1 2 7 nil nil)
                     (2 nil nil nil "[]" "false")
                     (nil 3 nil 8 "{\"v\":1}" "true"))))
    (cl-mapc (lambda (doc row) (should (eq doc (car (last row)))))
             docs (clutch-db-result-rows result))
    (should (equal docs original))))

(ert-deftest clutch-db-test-mongodb-grid-bounds-field-traversal ()
  "Wide grids avoid repeatedly scanning growing key and document lists."
  (let* ((width 128)
         (row (cl-loop for i below width collect (cons (format "f%d" i) i)))
         (docs (make-list 20 row))
         (lookup (symbol-function 'assoc))
         (contains (symbol-function 'member))
         (visited 0))
    (cl-letf (((symbol-function 'assoc)
               (lambda (key alist &rest args)
                 (cl-incf visited (length alist))
                 (apply lookup key alist args)))
              ((symbol-function 'member)
               (lambda (item list)
                 (cl-incf visited (length list))
                 (funcall contains item list))))
      (let ((result (clutch-mongodb--result-from-docs nil docs)))
        (should (= (length (clutch-db-result-columns result)) (1+ width)))
        (should (equal (butlast (car (clutch-db-result-rows result)))
                       (number-sequence 0 (1- width))))))
    (should (<= visited (* 8 width (length docs))))))

(ert-deftest clutch-db-test-mongodb-query-documents-to-grid ()
  "Native MongoDB query results should flatten top-level document keys."
  :tags '(:smoke)
  (let ((docs `((("_id" . ,(mongodb-object-id "64f"))
                 ("name" . "Ann")
                 ("score" . 10)
                 ("tags" . ["a" "b"])
                 ("meta" . "plain"))
                (("_id" . ,(mongodb-object-id "650"))
                 ("name" . "Bob")
                 ("meta" . (("ok" . t)))
                 ("active" . :false)))))
    (cl-letf (((symbol-function 'clutch-mongodb--eval)
               (lambda (_conn code)
                 (should (equal code "db.users.find()"))
                 docs)))
      (let* ((conn (clutch-db-test--make-mongodb-conn))
             (result (clutch-db-query conn "db.users.find()")))
        (should (equal (clutch-db-result-column-names
                        (clutch-db-result-columns result))
                       '("_id" "name" "score" "tags" "meta" "active"
                         "clutch__document")))
        (should (equal (mapcar (lambda (column)
                                 (plist-get column :type-category))
                               (clutch-db-result-columns result))
                       '(text text numeric json json text json)))
        (should (plist-get (car (last (clutch-db-result-columns result)))
                           :hidden))
        (should (plist-get (car (last (clutch-db-result-columns result)))
                           :document-source))
        (should (equal (clutch-db-result-rows result)
                       `(("{\"$oid\":\"64f\"}" "Ann" 10 "[\"a\",\"b\"]"
                          "plain" nil ,(nth 0 docs))
                         ("{\"$oid\":\"650\"}" "Bob" nil nil
                          "{\"ok\":true}" "false" ,(nth 1 docs)))))))))

(ert-deftest clutch-db-test-mongodb-result-context-records-source-collection ()
  "Native MongoDB query context should record collection result metadata."
  (let* ((conn (clutch-db-test--make-mongodb-conn))
         (code "db.getCollection(\"users\").find({active: true}).limit(5)")
         (context (clutch-db-query-result-context conn code)))
    (should (clutch-db-result-query-p conn code))
    (should (equal (plist-get context :source-table) "users"))
    (should-not (plist-get context :server-pageable))
    (should-not (plist-get context :server-rewritable))
    (should (equal (plist-get (plist-get context :row-identity-prep) :sql)
                   code))))

(ert-deftest clutch-db-test-mongodb-document-mutation-snippets ()
  "Native MongoDB should build document mutation helper snippets."
  (let* ((conn (clutch-db-test--make-mongodb-conn))
         (doc '(("_id" . 7) ("name" . "Ann") ("score" . 10))))
    (should
     (equal
      (clutch-db-document-mutation-snippets conn 'insert-one "users" (list doc))
      '("db.getCollection(\"users\").insertOne({\"_id\":7,\"name\":\"Ann\",\"score\":10});")))
    (should
     (equal
      (clutch-db-document-mutation-snippets conn 'insert-many "users" (list doc))
      '("db.getCollection(\"users\").insertMany([{\"_id\":7,\"name\":\"Ann\",\"score\":10}]);")))
    (should
     (equal
      (clutch-db-document-mutation-snippets
       conn 'update-one-set "users" (list doc) '("name"))
      '("db.getCollection(\"users\").updateOne({\"_id\":7}, {\"$set\":{\"name\":\"Ann\"}});")))
    (should
     (equal
      (clutch-db-document-mutation-snippets conn 'delete-one "users" (list doc))
      '("db.getCollection(\"users\").deleteOne({\"_id\":7});")))))

(ert-deftest clutch-db-test-mongodb-query-scalars-to-value-column ()
  "Native MongoDB scalar array results should use a value column.
mongodb.el decodes a BSON array, such as the values of `distinct()', as a
vector."
  (cl-letf (((symbol-function 'clutch-mongodb--eval)
             (lambda (_conn _code) [1 2 3])))
    (let* ((conn (clutch-db-test--make-mongodb-conn))
           (result (clutch-db-query conn "db.users.distinct('n')")))
      (should (equal (clutch-db-result-column-names
                      (clutch-db-result-columns result))
                     '("value")))
      (should (equal (clutch-db-result-rows result)
                     '((1) (2) (3)))))))

(ert-deftest clutch-db-test-mongodb-eval-translates-find-helper-contract ()
  "Native MongoDB eval should translate find helpers to `mongodb-find'."
  (dolist (case
           (list
            (list :label "basic"
                  :query "db.users.find({active: true}, {name: 1}).limit(20)"
                  :return '((("_id" . "a") ("name" . "Ann")))
                  :limit 20)
            (list :label "implicit bounded limit"
                  :query "db.users.find({active: true}, {name: 1})"
                  :limit 1000)
            (list :label "cursor options"
                  :query (concat
                          "db.users.find({active: true}, {name: 1})"
                          ".sort({createdAt: -1})"
                          ".maxTimeMS(250)"
                          ".allowDiskUse(true)"
                          ".skip(5).limit(10)")
                  :limit 10
                  :skip 5
                  :sort '(("createdAt" . -1))
                  :options '(("maxTimeMS" . 250)
                             ("allowDiskUse" . t)))))
    (ert-info ((format "case: %s" (plist-get case :label)))
      (let (captured)
        (cl-letf (((symbol-function 'mongodb-find)
                   (lambda (client database collection filter projection limit
                                 skip sort &optional options)
                     (setq captured
                           (list client database collection filter projection
                                 limit skip sort options))
                     (plist-get case :return))))
          (let ((value (clutch-mongodb--eval
                        (clutch-db-test--make-mongodb-conn "app" 'client)
                        (plist-get case :query))))
            (should (equal value (plist-get case :return)))))
        (pcase-let ((`(,client ,database ,collection ,filter ,projection
                       ,limit ,skip ,sort ,options)
                     captured))
          (should (eq client 'client))
          (should (equal database "app"))
          (should (equal collection "users"))
          (should (mongodb-document-p filter))
          (should (equal (mongodb-document-pairs filter)
                         '(("active" . t))))
          (should (mongodb-document-p projection))
          (should (equal (mongodb-document-pairs projection)
                         '(("name" . 1))))
          (should (= limit (plist-get case :limit)))
          (should (equal skip (plist-get case :skip)))
          (if-let* ((sort-pairs (plist-get case :sort)))
              (progn
                (should (mongodb-document-p sort))
                (should (equal (mongodb-document-pairs sort) sort-pairs)))
            (should-not sort))
          (if-let* ((expected-options (plist-get case :options)))
              (progn
                (should-not (assoc "sort" options))
                (dolist (option expected-options)
                  (should (equal (cdr (assoc (car option) options))
                                 (cdr option)))))
            (should-not options)))))))

(ert-deftest clutch-db-test-mongodb-parse-allows-space-before-arguments ()
  "A helper call may put whitespace between its name and argument list.
The parser took the start of that whitespace for the opening paren."
  (dolist (pair '(("db.users.find({a: 1}).limit(5)"
                   "db.users.find ({a: 1}).limit (5)")
                  ("db.users.countDocuments({})"
                   "db.users.countDocuments\t({})")))
    (ert-info ((cadr pair))
      (should (equal (clutch-mongodb--parse-db-call (cadr pair))
                     (clutch-mongodb--parse-db-call (car pair)))))))

(ert-deftest clutch-db-test-mongodb-eval-validation-contract ()
  "Native MongoDB helper parsing should reject unsupported or invalid inputs.
Every helper reaches the server through `mongodb-command', so a query that
passes validation fails the test instead of failing on the fake client."
  (let ((conn (clutch-db-test--make-mongodb-conn "app" 'client))
        (clutch-mongodb-find-result-limit 50))
    (cl-letf (((symbol-function 'mongodb-command)
               (lambda (&rest _)
                 (ert-fail "Invalid MongoDB query reached the server"))))
      (dolist (query '("db.users.find('name')"
                       "db.users.find({n: 1.2.3})"
                       "db.users.find({n: +1.2.3})"
                       "db.users.find({name: '\\u12x4'})"
                       "db.users.find({name: '\\uD83D\\UDE00'})"
                       "db.users.find({}, {}, {})"
                       "db.users.findOne({}).limit(1)"
                       "db.users.aggregate([]).sort({_id: 1})"
                       "db.users.countDocuments('name')"
                       "db.users.updateOne({}, 'name')"
                       "db.users.updateOne({}, {name: 'Ann'})"
                       "db.users.updateOne({}, {})"
                       "db.users.updateOne({}, {$set: {name: 'Ann'}, extra: 1})"
                       "db.users.updateOne({}, {extra: 1, $set: {name: 'Ann'}})"
                       "db.users.replaceOne({}, {$set: {name: 'Ann'}})"
                       "db.users.replaceOne({}, {name: 'Ann', $set: {x: 1}})"
                       "db.users.deleteOne({}).limit(1)"
                       "db.users.find({}).allowDiskUse('yes')"
                       "db.users.find({}).explain({mode: 'executionStats'})"
                       "db.users.deleteOne()"
                       "db.users.deleteOne('name')"
                       "db.users.deleteOne({}, {})"
                       "db.users.deleteMany({})"
                       "db.users.insertOne('name')"
                       "db.users.insertMany({name: 'Ann'})"
                       "db.users.insertMany([1])"
                       "db.users.find({_id: NumberLong(7)})"
                       "db.getSiblingDB('admin').runCommand({ping: 1})"
                       "db.users.find({name: /ann/i})"
                       "db.users.find({}).limit(0)"
                       "db.users.find({}).limit(51)"))
        (ert-info ((format "query: %s" query))
          (should-error (clutch-db-query conn query)
                        :type 'clutch-db-error))))))

(ert-deftest clutch-db-test-mongodb-eval-translates-aggregate-options ()
  "Native MongoDB eval should translate aggregate options and helper chains."
  (let (captured)
    (cl-letf (((symbol-function 'mongodb-aggregate)
               (lambda (client database collection pipeline &optional options)
                 (setq captured
                       (list client database collection pipeline options))
                 '((("_id" . "active") ("n" . 2))))))
      (let ((value
             (clutch-mongodb--eval
              (clutch-db-test--make-mongodb-conn "app" 'client)
              (concat
               "db.users.aggregate([{$match: {active: true}}], "
               "{allowDiskUse: false})"
               ".allowDiskUse(true)"
               ".maxTimeMS(500)"))))
        (should (equal value '((("_id" . "active") ("n" . 2)))))))
    (pcase-let ((`(,client ,database ,collection ,pipeline ,options)
                 captured))
      (should (eq client 'client))
      (should (equal database "app"))
      (should (equal collection "users"))
      (should (vectorp pipeline))
      (should (= (length pipeline) 1))
      (let ((stage (aref pipeline 0)))
        (should (mongodb-document-p stage))
        (should (assoc "$match" (mongodb-document-pairs stage))))
      (should (mongodb-document-p options))
      (let ((pairs (mongodb-document-pairs options)))
        (should (eq (cdr (assoc "allowDiskUse" pairs)) t))
        (should (= (cdr (assoc "maxTimeMS" pairs)) 500))))))

(ert-deftest clutch-db-test-mongodb-eval-translates-explain-chain ()
  "Native MongoDB eval should translate find/aggregate explain chains."
  (let (calls)
    (cl-letf (((symbol-function 'mongodb-explain)
               (lambda (client database command &optional verbosity)
                 (push (list client database command verbosity) calls)
                 (list (cons "ok" 1)
                       (cons "queryPlanner"
                             (list (cons "namespace" "app.users")))))))
      (clutch-mongodb--eval
       (clutch-db-test--make-mongodb-conn "app" 'client)
       (concat
        "db.users.find({active: true}).limit(5).explain(true);"
        "db.users.aggregate([{$match: {active: true}}], "
        "{allowDiskUse: true}).explain('executionStats')")))
    (setq calls (nreverse calls))
    (should (= (length calls) 2))
    (let ((find-call (car calls))
          (aggregate-call (cadr calls)))
      (should (eq (nth 0 find-call) 'client))
      (should (equal (nth 1 find-call) "app"))
      (should (eq (nth 3 find-call) t))
      (let ((command (nth 2 find-call)))
        (should (equal (cdr (assoc "find" command)) "users"))
        (should (= (cdr (assoc "limit" command)) 5))
        (should (assoc "filter" command)))
      (should (equal (nth 3 aggregate-call) "executionStats"))
      (let ((command (nth 2 aggregate-call)))
        (should (equal (cdr (assoc "aggregate" command)) "users"))
        (should (assoc "pipeline" command))
        (should (eq (cdr (assoc "allowDiskUse" command)) t))))))

(ert-deftest clutch-db-test-mongodb-eval-translates-count-and-distinct ()
  "Native MongoDB eval should translate common scalar read helpers."
  (let (calls)
    (cl-letf (((symbol-function 'mongodb-count-documents)
               (lambda (client database collection filter &optional options)
                 (push (list 'count client database collection filter options)
                       calls)
                 7))
              ((symbol-function 'mongodb-distinct)
               (lambda (client database collection field &optional filter options)
                 (push (list 'distinct client database collection field
                             filter options)
                       calls)
                 '("a" "b"))))
      (clutch-mongodb--eval
       (clutch-db-test--make-mongodb-conn "app" 'client)
       (concat
        "db.users.countDocuments({active: true}, {limit: 10});"
        "db.users.distinct('name', {active: true})")))
    (setq calls (nreverse calls))
    (should (= (length calls) 2))
    (pcase-let ((`(count ,client ,database ,collection ,filter ,options)
                 (nth 0 calls)))
      (should (eq client 'client))
      (should (equal database "app"))
      (should (equal collection "users"))
      (should (mongodb-document-p filter))
      (should (equal (mongodb-document-pairs filter)
                     '(("active" . t))))
      (should (mongodb-document-p options))
      (should (equal (mongodb-document-pairs options)
                     '(("limit" . 10)))))
    (pcase-let ((`(distinct ,_client ,_database ,_collection ,field
                            ,filter ,options)
                 (nth 1 calls)))
      (should (equal field "name"))
      (should (mongodb-document-p filter))
      (should (equal (mongodb-document-pairs filter)
                     '(("active" . t))))
      (should-not options))))

(ert-deftest clutch-db-test-mongodb-eval-translates-update-helpers ()
  "Native MongoDB eval should translate update helpers to mongodb.el calls."
  (let (calls)
    (cl-letf (((symbol-function 'mongodb-update)
               (lambda (client database collection filter update
                             &optional multi options)
                 (push (list client database collection filter update
                             multi options)
                       calls)
                 '(("ok" . 1)))))
      (clutch-mongodb--eval
       (clutch-db-test--make-mongodb-conn "app" 'client)
       (concat
        "db.users.updateOne({name: 'Ann'}, {$set: {seen: true}}, "
        "{upsert: true});"
        "db.users.replaceOne({_id: 'b'}, {_id: 'b', name: 'Bob'})")))
    (setq calls (nreverse calls))
    (should (= (length calls) 2))
    (pcase-let ((`(,client ,database ,collection ,filter ,update
                   ,multi ,options)
                 (car calls)))
      (should (eq client 'client))
      (should (equal database "app"))
      (should (equal collection "users"))
      (should (mongodb-document-p filter))
      (should (equal (mongodb-document-pairs filter)
                     '(("name" . "Ann"))))
      (should (mongodb-document-p update))
      (let ((set-doc (cdr (assoc "$set"
                                  (mongodb-document-pairs update)))))
        (should (mongodb-document-p set-doc))
        (should (equal (mongodb-document-pairs set-doc)
                       '(("seen" . t)))))
      (should-not multi)
      (should (mongodb-document-p options))
      (should (equal (mongodb-document-pairs options)
                     '(("upsert" . t)))))
    (pcase-let ((`(,_client ,_database ,_collection ,filter ,replacement
                   ,multi ,options)
                 (cadr calls)))
      (should (mongodb-document-p filter))
      (should (equal (mongodb-document-pairs filter)
                     '(("_id" . "b"))))
      (should (mongodb-document-p replacement))
      (should (equal (mongodb-document-pairs replacement)
                     '(("_id" . "b")
                       ("name" . "Bob"))))
      (should-not multi)
      (should-not options))))

(ert-deftest clutch-db-test-mongodb-mql-parses-bson-constructors ()
  "Native MongoDB MQL parsing should preserve common query constructors."
  (should (= (clutch-mongodb--mql-iso-date-millis
              "2024-01-02T03:04:05.678Z")
             1704164645678))
  (should (= (clutch-mongodb--mql-iso-date-millis
              "1970-01-01T00:00:00+08:00")
             -28800000))
  (let (captured-filter)
    (cl-letf (((symbol-function 'mongodb-find)
               (lambda (_client _database _collection filter
                              _projection _limit _skip _sort
                              &optional _options)
                 (setq captured-filter filter)
                 nil)))
      (clutch-mongodb--eval
       (clutch-db-test--make-mongodb-conn "app" 'client)
       (concat
        "db.events.find({"
        "_id: ObjectId('507f1f77bcf86cd799439011'), "
        "name: '\\u0041\\uD83D\\uDE00', "
        "createdAt: ISODate('2024-01-02T03:04:05.678Z')"
        "})")))
    (should (mongodb-document-p captured-filter))
    (let* ((pairs (mongodb-document-pairs captured-filter))
           (id (cdr (assoc "_id" pairs)))
           (created-at (cdr (assoc "createdAt" pairs))))
      (should (equal (cdr (assoc "name" pairs)) "A😀"))
      (should (mongodb-object-id-p id))
      (should (equal (mongodb-object-id-hex id)
                     "507f1f77bcf86cd799439011"))
      (should (mongodb-datetime-p created-at))
      (should (= (mongodb-datetime-millis created-at) 1704164645678)))))

(ert-deftest clutch-db-test-mongodb-eval-translates-db-helper-contract ()
  "Native MongoDB runCommand should call the public command API."
  (let (command-call)
    (cl-letf (((symbol-function 'mongodb-command)
               (lambda (client database command &optional _timeout)
                 (setq command-call (list client database command))
                 '(("ok" . 1)))))
      (let ((conn (clutch-db-test--make-mongodb-conn "app" 'client)))
        (should (equal (clutch-mongodb--eval conn "db.runCommand({ping: 1})")
                       '(("ok" . 1))))))
    (pcase-let ((`(,client ,database ,command) command-call))
      (should (eq client 'client))
      (should (equal database "app"))
      (should (mongodb-document-p command))
      (should (equal (mongodb-document-pairs command)
                     '(("ping" . 1)))))))

(ert-deftest clutch-db-test-mongodb-metadata-uses-async-client-api ()
  "Metadata dispatch defers replies and shares sampled-field conversion."
  (let* ((conn (make-clutch-mongodb-conn :client 'client :database "app"))
         (documents '((("_id" . 1) ("profile" . (("age" . 30))))
                      (("_id" . 2) ("active" . t))))
         pending)
    (cl-letf (((symbol-function 'clutch-db-live-p) (lambda (_) t))
              ((symbol-function 'mongodb-find) (lambda (&rest _) documents))
              ((symbol-function 'mongodb-find-async)
               (lambda (client database collection reply _filter _projection limit &rest _)
                 (should (eq client 'client))
                 (should (equal database "app"))
                 (should (equal collection "users"))
                 (should (= limit clutch-mongodb-schema-sample-size))
                 (setq pending reply)))
              ((symbol-function 'run-with-idle-timer)
               (lambda (&rest _) (ert-fail "Synchronous idle fallback"))))
      (dolist (case (list (cons #'clutch-db-list-columns #'clutch-db-list-columns-async)
                         (cons #'clutch-db-column-details #'clutch-db-column-details-async)))
        (let ((expected (funcall (car case) conn "users")) actual failure)
          (should (funcall (cdr case) conn "users"
                           (lambda (value) (setq actual value))
                           (lambda (error) (setq failure error))))
          (should-not actual)
          (should pending)
          (funcall pending documents nil)
          (should (equal actual expected))
          (should-not failure)
          (funcall (cdr case) conn "users" #'ignore (lambda (error) (setq failure error)))
          (funcall pending nil '(mongodb-error "denied"))
          (should (string-match-p "denied" failure)))))))

(ert-deftest clutch-db-test-mongodb-metadata-uses-public-client-api ()
  "Native MongoDB metadata should map databases and collections into Clutch objects."
  (let ((clutch-mongodb-schema-sample-size 2)
        (documents `((("_id" . ,(mongodb-object-id "64f"))
                      ("name" . "Ann")
                      ("score" . 10)
                      ("profile" . (("age" . 30))))
                     (("_id" . ,(mongodb-object-id "650"))
                      ("score" . "high")
                      ("active" . :false))))
        sample-collections)
    (cl-letf (((symbol-function 'mongodb-list-collections)
               (lambda (_client _database) '("users" "orders")))
              ((symbol-function 'mongodb-list-databases)
               (lambda (_client) '("app" "analytics")))
              ((symbol-function 'mongodb-find)
               (lambda (_client _database collection _filter _projection limit
                                 &rest _)
                 (push (list collection limit) sample-collections)
                 documents))
              ((symbol-function 'mongodb-list-collection-docs)
               (lambda (_client _database &optional _filter _options)
                 '((("name" . "users")
                    ("type" . "collection"))))))
      (let ((conn (clutch-db-test--make-mongodb-conn)))
        (should (equal (clutch-db-list-schemas conn)
                       '("analytics" "app")))
        (should (equal (clutch-db-list-tables conn) '("users" "orders")))
        (should (equal (clutch-db-list-table-entries conn)
                       '((:name "users" :schema "app" :type "COLLECTION")
                         (:name "orders" :schema "app" :type "COLLECTION"))))
        (should (equal (clutch-db-complete-tables conn "us") '("users")))
        (should (equal (clutch-db-list-columns conn "users")
                       '("_id" "name" "score" "profile" "profile.age" "active")))
        (should (equal (clutch-db-column-details conn "users")
                       '((:name "_id"
                          :type "BSON<objectId>"
                          :type-category text
                          :nullable t
                          :comment nil)
                         (:name "name"
                          :type "BSON<string>"
                          :type-category text
                          :nullable t
                          :comment "present in 1/2 sampled documents")
                         (:name "score"
                          :type "BSON<number|string>"
                          :type-category text
                          :nullable t
                          :comment nil)
                         (:name "profile"
                          :type "BSON<object>"
                          :type-category json
                          :nullable t
                          :comment "present in 1/2 sampled documents")
                         (:name "profile.age"
                          :type "BSON<number>"
                          :type-category numeric
                          :nullable t
                          :comment "present in 1/2 sampled documents")
                         (:name "active"
                          :type "BSON<bool>"
                          :type-category text
                          :nullable t
                          :comment "present in 1/2 sampled documents"))))
        (should (equal sample-collections
                       '(("users" 2) ("users" 2))))
        (should (string-match-p "\"users\""
                                (clutch-db-object-definition
                                 conn '(:name "users" :type "COLLECTION"))))))))

(ert-deftest clutch-db-test-mongodb-metadata-translates-client-errors ()
  "Native MongoDB metadata should translate client errors at the adapter boundary."
  (let ((conn (clutch-db-test--make-mongodb-conn)))
    (dolist (case '((list-tables . mongodb-list-collections)
                    (sample-documents . mongodb-find)
                    (collection-info . mongodb-list-collection-docs)))
      (pcase-let ((`(,operation . ,api) case))
        (ert-info ((symbol-name operation))
          (cl-letf (((symbol-function api)
                     (lambda (&rest _args)
                       (signal 'mongodb-error
                               (list (format "%s failed" operation))))))
            (let ((err
                   (should-error
                    (pcase operation
                      ('list-tables (clutch-db-list-tables conn))
                      ('sample-documents
                       (clutch-mongodb--sample-documents conn "users"))
                      ('collection-info
                       (clutch-mongodb--collection-info conn "users")))
                    :type 'clutch-db-error)))
              (should (equal (cadr err)
                             (format "%s failed" operation))))))))))

(ert-deftest clutch-db-test-mongodb-public-object-paths-translate-client-errors ()
  "Every public MongoDB object path should expose `clutch-db-error'."
  (let ((conn (clutch-db-test--make-mongodb-conn)))
    (dolist (case '((list-objects mongodb-list-indexes)
                    (object-details mongodb-list-indexes)
                    (object-action mongodb-aggregate)
                    (collection-profile mongodb-list-indexes)))
      (pcase-let ((`(,operation ,failing-api) case))
        (ert-info ((symbol-name operation))
          (cl-letf (((symbol-function 'mongodb-list-collections)
                     (lambda (&rest _args) '("users")))
                    ((symbol-function 'mongodb-find)
                     (lambda (&rest _args) nil))
                    ((symbol-function failing-api)
                     (lambda (&rest _args)
                       (signal 'mongodb-error
                               (list (format "%s failed" operation))))))
            (let ((err
                   (should-error
                    (pcase operation
                      ('list-objects
                       (clutch-db-list-objects conn 'indexes))
                      ('object-details
                       (clutch-db-object-details
                        conn '(:name "users_1" :type "INDEX"
                               :target-table "users")))
                      ('object-action
                       (clutch-db-object-action-metadata
                        conn '(:name "users" :type "COLLECTION")
                        'show-stats))
                      ('collection-profile
                       (clutch-db-collection-profile conn "users")))
                    :type 'clutch-db-error)))
              (should (equal (cadr err)
                             (format "%s failed" operation))))))))))

(ert-deftest clutch-db-test-mongodb-schema-sample-size-rejects-invalid ()
  "Native MongoDB metadata should reject invalid schema sample sizes."
  (let ((clutch-mongodb-schema-sample-size 0))
    (should-error (clutch-mongodb--schema-sample-limit)
                  :type 'clutch-db-error)))

(ert-deftest clutch-db-test-mongodb-schema-sampling-rejects-non-documents ()
  "Native MongoDB metadata should reject non-document sampling results."
  (cl-letf (((symbol-function 'mongodb-find)
             (lambda (&rest _args) 42)))
    (should-error
     (clutch-mongodb--sample-documents
      (clutch-db-test--make-mongodb-conn)
      "users")
     :type 'clutch-db-error)))

(ert-deftest clutch-db-test-mongodb-collection-validation-extracts-options ()
  "Native MongoDB should expose collection validation metadata."
  (let ((metadata '((("name" . "users")
                     ("type" . "collection")
                     ("options"
                      . (("validator"
                          . (("$jsonSchema"
                               . (("required" . ["status"])))))
                         ("validationAction" . "warn")
                         ("validationLevel" . "moderate"))))))
        captured-filter)
    (cl-letf (((symbol-function 'mongodb-list-collection-docs)
               (lambda (_client _database &optional filter _options)
                 (setq captured-filter filter)
                 metadata)))
      (should
       (equal
        (clutch-db-object-action-metadata
         (clutch-db-test--make-mongodb-conn)
         '(:name "users" :type "COLLECTION")
         'show-validation)
        "{\"collection\":\"users\",\"configured\":true,\"validationAction\":\"warn\",\"validationLevel\":\"moderate\",\"validator\":{\"$jsonSchema\":{\"required\":[\"status\"]}}}"))
      (should (mongodb-document-p captured-filter))
      (should (equal (mongodb-document-elements captured-filter)
                     '(("name" . "users")))))))

(ert-deftest clutch-db-test-mongodb-collection-stats-uses-collstats-stage ()
  "Native MongoDB should expose collection storage statistics."
  (let (captured)
    (cl-letf (((symbol-function 'mongodb-aggregate)
               (lambda (client database collection pipeline &optional options)
                 (setq captured
                       (list client database collection pipeline options))
                 '((("ns" . "app.users")
                    ("storageStats"
                     . (("count" . 3)
                        ("size" . 246)
                        ("avgObjSize" . 82)
                        ("storageSize" . 20480)
                        ("nindexes" . 2)
                        ("totalIndexSize" . 40960)
                        ("totalSize" . 61440)
                        ("indexSizes" . (("_id_" . 20480)
                                         ("field_idx" . 20480))))))))))
      (let ((text
             (clutch-db-object-action-metadata
              (clutch-db-test--make-mongodb-conn "app")
              '(:name "users" :type "COLLECTION")
              'show-stats)))
        (should
         (equal
          text
          (concat
           "{\"collection\":\"users\",\"namespace\":\"app.users\","
           "\"count\":3,\"size\":246,\"avgObjSize\":82,"
           "\"storageSize\":20480,\"nindexes\":2,"
           "\"totalIndexSize\":40960,\"totalSize\":61440,"
           "\"indexSizes\":{\"_id_\":20480,\"field_idx\":20480}}")))))
    (pcase-let ((`(,client ,database ,collection ,pipeline ,options)
                 captured))
      (should (eq client 'mongodb-client))
      (should (equal database "app"))
      (should (equal collection "users"))
      (should-not options)
      (should (vectorp pipeline))
      (should (= (length pipeline) 1))
      (let* ((stage (aref pipeline 0))
             (coll-stats (clutch-mongodb--document-value
                          stage "$collStats"))
             (storage-stats (clutch-mongodb--document-value
                             coll-stats "storageStats")))
        (should (mongodb-document-p stage))
        (should (mongodb-document-p coll-stats))
        (should (mongodb-document-p storage-stats))
        (should-not (mongodb-document-elements storage-stats))))))

(ert-deftest clutch-db-test-mongodb-collection-profile-samples-nested-fields ()
  "Native MongoDB collection profiles should include nested field stats."
  (let ((clutch-mongodb-schema-sample-size 3)
        (sample-docs `((("_id" . ,(mongodb-object-id "64f"))
                        ("name" . "Ann")
                        ("profile" . (("age" . 30)))
                        ("items" . [(("sku" . "A") ("qty" . 2))])
                        ("status" . "active"))
                       (("_id" . ,(mongodb-object-id "650"))
                        ("name" . "Bob")
                        ("profile" . (("age" . 40)))
                        ("items" . [(("sku" . "A") ("qty" . 1))
                                     (("sku" . "B") ("qty" . 4))])
                        ("status" . "active"))
                       (("_id" . ,(mongodb-object-id "651"))
                        ("name" . "Cal")
                        ("status" . "blocked"))))
        (id-index (mongodb-document
                   `(("name" . "_id_")
                     ("key" . ,(mongodb-document '(("_id" . 1))))))))
    (cl-letf (((symbol-function 'mongodb-find)
               (lambda (_client database collection _filter _projection limit
                                 &rest _)
                 (should (equal database "app"))
                 (should (equal collection "users"))
                 (should (= limit 3))
                 sample-docs))
              ((symbol-function 'mongodb-list-indexes)
               (lambda (_client _database collection)
                 (should (equal collection "users"))
                 (list id-index))))
      (let* ((text (clutch-db-collection-profile
                    (clutch-db-test--make-mongodb-conn "app")
                    "users"))
             (profile (json-parse-string text :object-type 'alist
                                         :array-type 'list))
             (fields (cdr (assoc 'fields profile)))
             (age (seq-find (lambda (field)
                              (equal (cdr (assoc 'path field))
                                     "profile.age"))
                            fields))
             (items (seq-find (lambda (field)
                                (equal (cdr (assoc 'path field))
                                       "items"))
                              fields))
             (item-sku (seq-find (lambda (field)
                                   (equal (cdr (assoc 'path field))
                                          "items.sku"))
                                 fields))
             (status (seq-find (lambda (field)
                                 (equal (cdr (assoc 'path field))
                                        "status"))
                               fields)))
        (should (= (cdr (assoc 'sampleSize profile)) 3))
        (should age)
        (should (equal (cdr (assoc 'type age)) "BSON<number>"))
        (should (= (cdr (assoc 'present age)) 2))
        (should items)
        (should (equal (cdr (assoc 'type items)) "BSON<array>"))
        (should item-sku)
        (should (equal (cdr (assoc 'type item-sku)) "BSON<string>"))
        (should (= (cdr (assoc 'present item-sku)) 2))
        (should (equal (cdr (assoc 'topValues status))
                       '(((value . "active") (count . 2))
                         ((value . "blocked") (count . 1)))))))))

(ert-deftest clutch-db-test-mongodb-index-insight-combines-definitions-and-usage ()
  "Native MongoDB index insight should combine definitions and usage."
  (let ((captured-pipeline nil)
        (id-index (mongodb-document
                   `(("name" . "_id_")
                     ("key" . ,(mongodb-document '(("_id" . 1)))))))
        (email-index (mongodb-document
                      `(("name" . "email_idx")
                        ("key" . ,(mongodb-document '(("email" . 1))))
                        ("unique" . t)))))
    (cl-letf (((symbol-function 'mongodb-list-indexes)
               (lambda (_client database collection)
                 (should (equal database "app"))
                 (should (equal collection "users"))
                 (list id-index email-index)))
              ((symbol-function 'mongodb-aggregate)
               (lambda (_client database collection pipeline &optional options)
                 (should (equal database "app"))
                 (should (equal collection "users"))
                 (should-not options)
                 (setq captured-pipeline pipeline)
                 '((("name" . "email_idx")
                    ("host" . "localhost:27017")
                    ("accesses" . (("ops" . 9)
                                   ("since" . "2026-06-11T00:00:00Z"))))))))
      (let* ((text (clutch-db-object-action-metadata
                    (clutch-db-test--make-mongodb-conn "app")
                    '(:name "users" :type "COLLECTION")
                    'index-insight))
             (insight (json-parse-string text :object-type 'alist
                                         :array-type 'list))
             (indexes (cdr (assoc 'indexes insight)))
             (email (seq-find (lambda (index)
                                (equal (cdr (assoc 'name index))
                                       "email_idx"))
                              indexes)))
        (should (vectorp captured-pipeline))
        (should (assoc "$indexStats"
                       (mongodb-document-pairs (aref captured-pipeline 0))))
        (should (eq (cdr (assoc 'unique email)) t))
        (should (equal (cdr (assoc 'usage email))
                       '((ops . 9)
                         (since . "2026-06-11T00:00:00Z"))))))))

(ert-deftest clutch-db-test-mongodb-explain-query-summarizes-current-helper ()
  "Native MongoDB explain should summarize the current find helper."
  (let (captured)
    (cl-letf (((symbol-function 'mongodb-explain)
               (lambda (client database command &optional verbosity)
                 (setq captured (list client database command verbosity))
                 '(("queryPlanner"
                    . (("winningPlan"
                        . (("stage" . "IXSCAN")
                           ("indexName" . "active_1")))))
                   ("executionStats"
                    . (("nReturned" . 5)
                       ("totalKeysExamined" . 5)
                       ("totalDocsExamined" . 5)
                       ("executionTimeMillis" . 2)))))))
      (let* ((text (clutch-db-explain-query
                    (clutch-db-test--make-mongodb-conn "app" 'client)
                    "db.users.find({active: true}).limit(5)"))
             (doc (json-parse-string text :object-type 'alist
                                     :array-type 'list))
             (summary (cdr (assoc 'summary doc))))
        (pcase-let ((`(,client ,database ,command ,verbosity) captured))
          (should (eq client 'client))
          (should (equal database "app"))
          (should (equal (cdr (assoc "find" command)) "users"))
          (should (= (cdr (assoc "limit" command)) 5))
          (should (equal verbosity "executionStats")))
        (should (equal (cdr (assoc 'winningStage summary)) "IXSCAN"))
        (should (equal (cdr (assoc 'indexName summary)) "active_1"))
        (should (eq (cdr (assoc 'collectionScan summary)) :false))
        (should (= (cdr (assoc 'totalDocsExamined summary)) 5))))))

(ert-deftest clutch-db-test-mongodb-set-current-schema-updates-database ()
  "Native MongoDB schema switching should change the logical database."
  (let* ((client (make-mongodb-conn :database "app" :closed nil))
         (conn (clutch-db-test--make-mongodb-conn "app" client)))
    (should (equal (clutch-db-current-schema conn) "app"))
    (clutch-db-set-current-schema conn "analytics")
    (should (equal (clutch-db-current-schema conn) "analytics"))
    (should (equal (clutch-db-database conn) "analytics"))
    (let (captured-database)
      (cl-letf (((symbol-function 'mongodb-find)
                 (lambda (_client database _collection _filter
                                  _projection _limit _skip _sort
                                  &optional _options)
                   (setq captured-database database)
                   nil)))
        (clutch-db-query conn "db.users.find()"))
      (should (equal captured-database "analytics")))))

(ert-deftest clutch-db-test-jdbc-clickhouse-list-table-entries-uses-system-tables ()
  "ClickHouse table discovery should query the current database."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :params '(:driver clickhouse
                                               :database "default")))
        captured-sql)
    (cl-letf (((symbol-function 'clutch-db-query)
               (lambda (_conn sql)
                 (setq captured-sql sql)
                 (make-clutch-db-result
                  :rows '(("events" "MergeTree" "default")
                          ("daily_mv" "View" "default"))))))
      (should
       (equal (clutch-db-list-table-entries conn)
              '((:name "events" :type "TABLE" :schema "default"
                 :source-schema "default")
                (:name "daily_mv" :type "VIEW" :schema "default"
                 :source-schema "default"))))
      (should (string-match-p "FROM system\\.tables" captured-sql))
      (should (string-match-p "database = 'default'" captured-sql)))))

(ert-deftest clutch-db-test-jdbc-clickhouse-url-names-the-database-it-lists ()
  "ClickHouse given only a :url should list the tables of the URL's database.
It listed the tables of `default', while it showed and queried the URL's.
The driver also takes a protocol, credentials, an IPv6 address, a list of
hosts and tags, an HTTP path before the database, and a `database'
property, the last one if there are several, which it prefers to the
path."
  (dolist (url '("jdbc:clickhouse://db:8123/analytics"
                 "jdbc:clickhouse://db:8123/analytics#dc1,r1"
                 "jdbc:clickhouse://db:8123?database=analytics"
                 "jdbc:clickhouse://db:8123/default?ssl=true&database=analytics"
                 "jdbc:clickhouse://db:8123/default?database=other&database=analytics"
                 "jdbc:clickhouse://db:8123/proxy/analytics"
                 "jdbc:clickhouse://h1:8123,h2:8123/a/b/analytics?ssl=true"
                 "jdbc:clickhouse:http://db:8123/analytics"
                 "jdbc:clickhouse://h1:8123,h2:8123/analytics"
                 "jdbc:clickhouse://user:pass@db:8123/analytics"
                 "jdbc:clickhouse://[::1]:8123/analytics"
                 "jdbc:ch://db:8123/analytics?ssl=true"))
    (ert-info (url)
      (let ((conn (make-clutch-jdbc-conn
                   :conn-id 5 :params (list :driver 'clickhouse :url url)))
            captured-sql)
        (cl-letf (((symbol-function 'clutch-db-query)
                   (lambda (_conn sql)
                     (setq captured-sql sql)
                     (make-clutch-db-result :rows nil))))
          (clutch-db-list-table-entries conn)
          (should (string-match-p "database = 'analytics'" captured-sql))
          (should (equal (clutch-jdbc--conn-catalog conn) "analytics"))
          (should (equal (clutch-db-database conn) "analytics"))))))
  (should-not (clutch-jdbc--clickhouse-url-database
               "jdbc:clickhouse://db:8123/proxy/")))

(ert-deftest clutch-db-test-jdbc-clickhouse-url-decoding-aligns-metadata ()
  "ClickHouse metadata should use the UTF-8 database name the URL encodes."
  (pcase-dolist (`(,url ,database)
                 '(("jdbc:clickhouse://db:8123/default?database=a%5Fb" "a_b")
                   ("jdbc:clickhouse://db:8123/proxy/a%5Fb" "a_b")
                   ("jdbc:clickhouse://db:8123/default?database=a%252Fb" "a%2Fb")
                   ("jdbc:clickhouse://db:8123/a+b" "a b")
                   ("jdbc:clickhouse://db:8123/default?database=%E5%BA%93_%2B%26"
                    "库_+&")))
    (ert-info (url)
      (let ((conn (make-clutch-jdbc-conn
                   :params (list :driver 'clickhouse :url url)))
            sql)
        (cl-letf (((symbol-function 'clutch-db-query)
                   (lambda (_conn query)
                     (setq sql query)
                     (make-clutch-db-result :rows nil))))
          (should (equal (clutch-db-database conn) database))
          (should (equal (clutch-jdbc--conn-catalog conn) database))
          (clutch-db-list-table-entries conn)
          (should (string-match-p
                   (regexp-quote (format "database = '%s'" database)) sql)))))))

(ert-deftest clutch-db-test-jdbc-clickhouse-switch-encodes-the-url-database ()
  "ClickHouse switches should encode database names without losing URL routing."
  (let ((conn (make-clutch-jdbc-conn :params '(:driver clickhouse)))
        (database "库_+&"))
    (dolist (url '("jdbc:clickhouse://db:8123/proxy/old"
                   "jdbc:clickhouse://db:8123/proxy/old?database=old&ssl=true#tag"))
      (let* ((params (clutch-db-namespace-reconnect-params conn (list :url url) database))
             (rewritten (plist-get params :url)))
        (should (equal (plist-get params :database) database))
        (should (string-prefix-p "jdbc:clickhouse://db:8123/proxy/" rewritten))
        (should (string-match-p "%E5%BA%93_%2B%26" rewritten))
        (should (equal (clutch-jdbc--clickhouse-url-database rewritten) database))))))

(ert-deftest clutch-db-test-jdbc-clickhouse-switch-names-the-database-in-the-url ()
  "A ClickHouse switch should name the new database in the :url it reconnects with.
The new connection was opened from the unchanged :url and stayed in the
old database, while Clutch showed and listed the new one."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5 :params '(:driver clickhouse))))
    (pcase-dolist (`(,url ,expected)
                   '(("jdbc:clickhouse://db:8123/dba" "jdbc:clickhouse://db:8123/dbb")
                     ("jdbc:clickhouse://db:8123/dba?ssl=true"
                      "jdbc:clickhouse://db:8123/dbb?ssl=true")
                     ("jdbc:clickhouse://db:8123" "jdbc:clickhouse://db:8123/dbb")
                     ("jdbc:ch:http://db:8123/dba" "jdbc:ch:http://db:8123/dbb")
                     ("jdbc:clickhouse://db:8123/dba?x=1#dc1,r1"
                      "jdbc:clickhouse://db:8123/dbb?x=1#dc1,r1")
                     ("jdbc:ch://db#t" "jdbc:ch://db/dbb#t")
                     ("jdbc:clickhouse://db:8123?database=dba"
                      "jdbc:clickhouse://db:8123?database=dbb")
                     ("jdbc:clickhouse://db:8123/dbx?ssl=true&database=dba#t"
                      "jdbc:clickhouse://db:8123/dbx?ssl=true&database=dbb#t")
                     ("jdbc:clickhouse://db:8123?database=a&ssl=true&database=dba"
                      "jdbc:clickhouse://db:8123?database=dbb&ssl=true&database=dbb")
                     ("jdbc:clickhouse://db:8123/proxy/dba"
                      "jdbc:clickhouse://db:8123/proxy/dbb")
                     ("jdbc:clickhouse://db:8123/a/b/dba?ssl=true"
                      "jdbc:clickhouse://db:8123/a/b/dbb?ssl=true")
                     ("jdbc:clickhouse://db:8123/proxy/"
                      "jdbc:clickhouse://db:8123/proxy/dbb")))
      (ert-info (url)
        (let ((params (clutch-db-namespace-reconnect-params
                       conn (list :url url :user "u") "dbb")))
          (should (equal (plist-get params :url) expected))
          (should (equal (plist-get params :database) "dbb"))
          (should (equal (plist-get params :user) "u")))))
    (let ((params (clutch-db-namespace-reconnect-params
                   conn '(:host "db" :port 8123 :database "dba") "dbb")))
      (should (equal (plist-get params :database) "dbb"))
      (should-not (plist-get params :url)))))

(ert-deftest clutch-db-test-jdbc-clickhouse-search-table-entries-filters-system-tables ()
  "ClickHouse table search should filter discovered table entries by prefix."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :params '(:driver clickhouse
                                               :database "default"))))
    (cl-letf (((symbol-function 'clutch-jdbc--clickhouse-table-entries)
               (lambda (_conn)
                 '((:name "events" :type "TABLE" :schema "default")
                   (:name "clutch_live_smoke" :type "TABLE"
                    :schema "default" :source-schema "default")))))
      (should
       (equal (clutch-db-search-table-entries conn "clutch")
              '((:name "clutch_live_smoke" :type "TABLE"
                 :schema "default" :source-schema "default")))))))

(ert-deftest clutch-db-test-jdbc-cassandra-preview-preserves-cql-clauses ()
  "Use only a global CQL LIMIT and preserve an explicit user limit."
  (dolist (case '(("SELECT ts FROM events LIMIT 2" . "SELECT ts FROM events LIMIT 2")
                  ("SELECT k FROM partition LIMIT 1" . "SELECT k FROM partition LIMIT 1")
                  ("SELECT ts FROM events per /* scope */ partition // cap\n limit 2 ALLOW FILTERING"
                   . "SELECT ts FROM events per /* scope */ partition // cap\n limit 2 \nLIMIT 4 ALLOW FILTERING")
                  ("SELECT 'LIMIT' FROM events // LIMIT 1"
                   . "SELECT 'LIMIT' FROM events // LIMIT 1\nLIMIT 4")
                  ("UPDATE events SET x = 'LIMIT' WHERE id = 1"
                   . "UPDATE events SET x = 'LIMIT' WHERE id = 1")))
    (ert-info ((car case))
      (should (equal (clutch-jdbc--cassandra-preview-cql (car case) 4)
                     (cdr case))))))

(ert-deftest clutch-db-test-jdbc-clickhouse-column-details-omit-catalog ()
  "ClickHouse column metadata should map foreign keys without adding scope."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :params '(:driver clickhouse
                                                       :database "default")))
        calls)
    (cl-labels ((reply (op params)
                  (push (cons op params) calls)
                  (pcase op
                    ("get-primary-keys" '(:primary-keys ("id")))
                    ("get-foreign-keys"
                     '(:foreign-keys ((:fk-column "user_id"
                                                  :pk-table "users" :pk-column "id"))))
                    ("get-columns" `(:columns ((:name "id" :type "UInt64"
                                                      :nullable ,clutch-jdbc--json-false)
                                               (:name "user_id" :type "UInt64"
                                                      :nullable t :default "0"))))
                    (_ (ert-fail (format "unexpected op: %s" op))))))
      (cl-letf (((symbol-function 'clutch-jdbc--rpc)
                 (lambda (_conn op params &optional _timeout) (reply op params)))
                ((symbol-function 'clutch-jdbc--rpc-async)
                 (lambda (op params callback &rest _)
                   (funcall callback (reply op params))
                   t)))
        (dolist (async '(nil t))
          (let ((actual (if async
                            (let (value)
                              (clutch-db-column-details-async
                               conn "events" (lambda (columns) (setq value columns)))
                              value)
                          (clutch-db-column-details conn "events"))))
            (should
             (equal actual
                    '((:name "id" :type "UInt64" :backend-type "UInt64"
                             :nullable nil
                             :primary-key t :foreign-key nil :comment nil :default nil)
                      (:name "user_id" :type "UInt64" :backend-type "UInt64"
                             :nullable t
                             :primary-key nil
                             :foreign-key (:ref-table "users" :ref-column "id")
                             :comment nil :default "0"))))))
        (dolist (call calls)
          (should-not (alist-get 'catalog (cdr call)))
          (should-not (alist-get 'schema (cdr call))))))))

(ert-deftest clutch-db-test-jdbc-table-metadata-asks-about-the-table-s-scope ()
  "JDBC metadata for a qualified table should ask about that table's scope.
Without the schema and catalog that qualify it, the columns and keys of the
table of the same name in the connection's own scope answered for it."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :params '(:driver sqlserver :schema "dbo"
                                               :catalog "app")))
        scopes)
    (cl-flet ((note (op params)
                (push (list op (alist-get 'table params) (alist-get 'schema params)
                            (alist-get 'catalog params))
                      scopes)))
      (cl-letf (((symbol-function 'clutch-jdbc--rpc)
                 (lambda (_conn op params &optional _timeout)
                   (note op params)
                   (pcase op
                     ("get-primary-keys" '(:primary-keys ("id")))
                     ("get-foreign-keys" '(:foreign-keys nil))
                     ("get-columns" '(:columns ((:name "id" :type "INT")))))))
                ((symbol-function 'clutch-jdbc--rpc-async)
                 (lambda (op params callback &rest _)
                   (note op params)
                   (funcall callback (if (equal op "get-columns")
                                         '(:columns ((:name "id" :type "INT")))
                                       '(:foreign-keys nil)))
                   t)))
        (clutch-db-column-details conn "peo_ple" "alt_%\\scope" "other")
        (clutch-db-column-details-async conn "peo_ple" #'ignore nil "alt_%\\scope" "other")
        (clutch-db-foreign-keys-async conn "peo_ple" #'ignore nil "alt_%\\scope" "other")
        (clutch-db-list-columns-async conn "peo_ple" #'ignore nil "alt_%\\scope" "other")
        (clutch-db-list-columns conn "peo_ple")))
    (should (equal (nreverse scopes)
                   '(("get-primary-keys" "peo_ple" "alt_%\\scope" "other")
                     ("get-columns" "peo\\_ple" "alt\\_\\%\\\\scope" "other")
                     ("get-foreign-keys" "peo_ple" "alt_%\\scope" "other")
                     ("get-primary-keys" "peo_ple" "alt_%\\scope" "other")
                     ("get-columns" "peo\\_ple" "alt\\_\\%\\\\scope" "other")
                     ("get-foreign-keys" "peo_ple" "alt_%\\scope" "other")
                     ("get-foreign-keys" "peo_ple" "alt_%\\scope" "other")
                     ("get-columns" "peo\\_ple" "alt\\_\\%\\\\scope" "other")
                     ("get-columns" "peo\\_ple" "dbo" "app"))))))

(ert-deftest clutch-db-test-jdbc-foreign-keys-name-the-referenced-schema ()
  "A JDBC foreign key should name the schema of the table it references.
Following one into another schema opened the table of the same name in the
connection's own schema.  A driver without schemas reports an empty one."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5
                                     :params '(:driver sqlserver :schema "dbo"))))
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (&rest _)
                 '(:foreign-keys ((:fk-column "parent_id" :pk-table "parents"
                                   :pk-column "id" :pk-schema "alt")
                                  (:fk-column "kind_id" :pk-table "kinds"
                                   :pk-column "id" :pk-schema ""))))))
      (should (equal (clutch-db-foreign-keys conn "children")
                     '(("parent_id" :ref-table "parents" :ref-column "id"
                        :ref-schema "alt")
                       ("kind_id" :ref-table "kinds" :ref-column "id")))))))

(ert-deftest clutch-db-test-jdbc-er-metadata-keeps-scope-and-cancellation ()
  "ER metadata preserves key groups and never cancels the primary SQL lane."
  (let ((conn (make-clutch-jdbc-conn :conn-id 5 :busy t
                                     :params '(:driver sqlserver :schema "dbo"))))
    (dolist (cancel '(nil t))
      (let ((continue t) calls pending metadata failure)
        (cl-letf (((symbol-function 'clutch-jdbc--rpc-async)
                   (lambda (op params callback &rest _)
                     (should (equal (alist-get 'schema params)
                                    (if (equal op "get-columns") "side\\_1" "side_1")))
                     (should (equal (alist-get 'catalog params) "other"))
                     (push op calls)
                     (setq pending callback)
                     42))
                  ((symbol-function 'clutch-db-interrupt-query)
                   (lambda (_) (ert-fail "Metadata cancelled foreground SQL"))))
          (should (clutch-db-table-relations-async
                   conn "people" (lambda (value) (setq metadata value))
                   (lambda (error) (setq failure error)) "side_1" "other"
                   (lambda () continue)))
          (should (equal calls '("get-primary-keys")))
          (when cancel
            (should-not (clutch-db-interrupt-metadata conn))
            (setq continue nil))
          (while pending
            (let ((reply pending) (op (car calls)))
              (setq pending nil)
              (funcall reply
                       (pcase op
                         ("get-primary-keys" '(:primary-keys ("id")))
                         ("get-columns" '(:columns ((:name "id" :type "INT"))))
                         ("get-foreign-keys" '(:foreign-keys nil))
                         ("get-referencing-keys"
                          '(:keys ((:fk-table "child" :fk-schema "side_1"
                                              :fk-column "a" :pk-column "id" :fk-name "fk")
                                   (:fk-table "child" :fk-schema "side_1"
                                              :fk-column "b" :pk-column "other" :fk-name "fk"))))))))
          (if cancel
              (progn (should failure) (should-not metadata)
                     (should (= 1 (length calls))))
            (should-not failure)
            (should (plist-get (car (plist-get metadata :columns)) :primary-key))
            (should (equal (plist-get metadata :referencing-keys)
                           '((:table "child" :column "a" :ref-column "id"
                                     :schema "side_1" :constraint "fk")
                             (:table "child" :column "b" :ref-column "other"
                                     :schema "side_1" :constraint "fk"))))
            (should (equal (nreverse calls)
                           '("get-primary-keys" "get-columns"
                             "get-foreign-keys" "get-referencing-keys")))))))))

;;;; Unit tests — clutch-db-complete-tables (Oracle)

(ert-deftest clutch-db-test-jdbc-complete-tables-searches-rpc-without-schema-cache-dependency ()
  "JDBC completion should search remotely without reading Clutch schema cache."
  (let* ((conn (make-clutch-jdbc-conn :conn-id 5
                                      :params '(:driver oracle :user "scott")))
         captured-op)
    (cl-letf (((symbol-function 'clutch--schema-status-entry)
               (lambda (&rest _)
                 (ert-fail "JDBC backend should not read schema status")))
              ((symbol-function 'clutch--schema-for-connection)
               (lambda (&rest _)
                 (ert-fail "JDBC backend should not read schema cache")))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout)
                 (setq captured-op op)
                 (should (equal (alist-get 'prefix params) "US"))
                 '(:tables ((:name "USERS") (:name "USER_ROLES"))))))
      (let ((result (clutch-db-complete-tables conn "US")))
        (should (equal captured-op "search-tables"))
        (should (equal (sort (copy-sequence result) #'string<)
                       '("USERS" "USER_ROLES")))))))

(ert-deftest clutch-db-test-jdbc-rpc-async-times-out-and-cleans-up ()
  "Async JDBC RPC should call ERRBACK and clear state on timeout."
  (let ((clutch-jdbc--agent-process 'fake-proc)
        (buf (generate-new-buffer " *clutch-jdbc-async-timeout-test*"))
        (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
        (clutch-jdbc-rpc-timeout-seconds 1)
        timeout-message
        timer-fn)
    (unwind-protect
        (cl-letf (((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                  ((symbol-function 'clutch-jdbc--send)
                   (lambda (_op _params) 77))
                  ((symbol-function 'process-buffer) (lambda (_proc) buf))
                  ((symbol-function 'run-at-time)
                   (lambda (_secs _repeat fn)
                     (setq timer-fn fn)
                     'fake-timer)))
          (clutch-jdbc--rpc-async
           "get-tables" '((conn-id . 1))
           #'ignore
           (lambda (message)
             (setq timeout-message message)))
          (funcall timer-fn)
          (should (string-match-p "timeout waiting for async response" timeout-message))
          (should-not (gethash 77 clutch-jdbc--async-callbacks))
          (clutch-jdbc--agent-filter 'fake-proc "{\"id\":77,\"ok\":true}\n"))
      (when (buffer-live-p buf)
        (kill-buffer buf)))))

(ert-deftest clutch-db-test-jdbc-dispatch-async-response-remembers-conn-scoped-errors ()
  "Async JDBC failures should remember diagnostics and call ERRBACK."
  (let ((clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
        remembered
        errback-message)
    (puthash 77 (list :errback (lambda (message)
                                 (setq errback-message message))
                      :conn 'conn-77
                      :op 'get-tables)
             clutch-jdbc--async-callbacks)
    (cl-letf (((symbol-function 'run-at-time)
               (lambda (_secs _repeat fn &rest args)
                 (apply fn args)
                 nil))
              ((symbol-function 'clutch-jdbc--remember-error-response)
               (lambda (conn op response)
                 (setq remembered (list conn op response))))
              ((symbol-function 'message)
               (lambda (&rest _args) nil)))
      (should (clutch-jdbc--dispatch-async-response
               `(:id 77 :ok ,clutch-jdbc--json-false :error "metadata blew up")))
      (should (equal remembered
                     `(conn-77 get-tables
                               (:id 77 :ok
                                ,clutch-jdbc--json-false
                                :error "metadata blew up"))))
      (should (equal errback-message "metadata blew up")))))

(ert-deftest clutch-db-test-jdbc-dispatch-async-response-skips-disconnected-conn ()
  "A deferred JDBC callback should not run after its connection disconnects."
  (let* ((conn (make-clutch-jdbc-conn :conn-id 7 :params '(:driver jdbc)))
         (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         timer-fn
         callback-called)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (puthash 77 (list :callback (lambda (_result)
                                  (setq callback-called t))
                      :conn conn
                      :op 'get-tables)
             clutch-jdbc--async-callbacks)
    (cl-letf (((symbol-function 'run-at-time)
               (lambda (_secs _repeat fn &rest _args)
                 (setq timer-fn fn)
                 'fake-timer))
              ((symbol-function 'clutch-jdbc--agent-live-p) (lambda () nil)))
      (should (clutch-jdbc--dispatch-async-response
               '(:id 77 :ok t :result (:tables nil))))
      (clutch-db-disconnect conn)
      (funcall timer-fn)
      (should-not callback-called))))

(ert-deftest clutch-db-test-jdbc-validate-agent-jar-rejects-mismatch ()
  "JDBC agent startup should reject a jar with the wrong checksum."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-agent-"
    (let ((jar (expand-file-name "clutch-jdbc-agent-0.1.2.jar" tmpdir))
          (clutch-jdbc-agent-version "0.1.2")
          (clutch-jdbc-agent-sha256 "deadbeef"))
      (with-temp-file jar
        (insert "not a release jar"))
      (should-error (clutch-jdbc--validate-agent-jar jar) :type 'user-error))))

(ert-deftest clutch-db-test-jdbc-ensure-agent-cleans-stale-jars ()
  "Ensuring the agent should keep only the current versioned jar."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-agent-"
    (let* ((clutch-jdbc-agent-version "0.1.2")
           (jar (expand-file-name "clutch-jdbc-agent-0.1.2.jar" tmpdir))
           (stale-a (expand-file-name "clutch-jdbc-agent-0.1.0.jar" tmpdir))
           (stale-b (expand-file-name "clutch-jdbc-agent-0.1.1.jar" tmpdir))
           (clutch-jdbc-agent-sha256 nil))
      (make-directory (expand-file-name "drivers" tmpdir) t)
      (with-temp-file jar
        (insert "current"))
      (with-temp-file stale-a
        (insert "old-a"))
      (with-temp-file stale-b
        (insert "old-b"))
      (clutch-jdbc-ensure-agent)
      (should (file-exists-p jar))
      (should-not (file-exists-p stale-a))
      (should-not (file-exists-p stale-b)))))

(ert-deftest clutch-db-test-jdbc-ensure-agent-allows-custom-jar-when-checksum-disabled ()
  "Checksum verification can be disabled for a local custom jar."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-agent-"
    (let ((clutch-jdbc-agent-version "0.1.2")
          (clutch-jdbc-agent-sha256 nil)
          (jar (expand-file-name "clutch-jdbc-agent-0.1.2.jar" tmpdir)))
      (with-temp-file jar
        (insert "custom build"))
      (should (clutch-jdbc--agent-jar-valid-p jar))
      (should (progn (clutch-jdbc--validate-agent-jar jar) t)))))

(ert-deftest clutch-db-test-jdbc-setup-prerequisites-requires-agent-command ()
  "Missing JDBC agent should instruct the user to run the explicit install command."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-agent-"
    (let ((clutch-jdbc-agent-version "0.1.2"))
      (let ((err (should-error (clutch-jdbc--setup-prerequisites 'oracle)
                               :type 'user-error)))
        (should (string-match-p
                 "Run M-x clutch-jdbc-ensure-agent"
                 (cadr err)))))))

(ert-deftest clutch-db-test-jdbc-setup-prerequisites-points-to-install-driver ()
  "Missing Maven drivers should point users at `clutch-jdbc-install-driver'."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-agent-"
    (let ((jar (expand-file-name "clutch-jdbc-agent-0.1.2.jar" tmpdir))
          (clutch-jdbc-agent-version "0.1.2"))
      (make-directory (expand-file-name "drivers" tmpdir) t)
      (with-temp-file jar (insert "placeholder"))
      (cl-letf (((symbol-function 'clutch-jdbc--agent-jar-valid-p)
                 (lambda (_jar) t)))
        (let ((err (should-error
                    (clutch-jdbc--setup-prerequisites 'sqlserver)
                    :type 'user-error)))
          (should (string-match-p
                   "Run M-x clutch-jdbc-install-driver RET sqlserver"
                   (cadr err))))))))

(ert-deftest clutch-db-test-jdbc-setup-prerequisites-reports-manual-driver-url ()
  "Missing manual JDBC drivers should report the download URL and destination."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-agent-"
    (let* ((jar (expand-file-name "clutch-jdbc-agent-0.1.2.jar" tmpdir))
           (clutch-jdbc-agent-version "0.1.2")
           (dest (expand-file-name "db2jcc4.jar" (expand-file-name "drivers" tmpdir))))
      (make-directory (expand-file-name "drivers" tmpdir) t)
      (with-temp-file jar (insert "placeholder"))
      (cl-letf (((symbol-function 'clutch-jdbc--agent-jar-valid-p)
                 (lambda (_jar) t)))
        (let ((err (should-error (clutch-jdbc--setup-prerequisites 'db2)
                                 :type 'user-error)))
          (should (string-match-p "requires manual download" (cadr err)))
          (should (string-match-p "ibm.com/support/pages/db2-jdbc-driver-versions-and-downloads"
                                  (cadr err)))
          (should (string-match-p (regexp-quote dest) (cadr err))))))))

(ert-deftest clutch-db-test-jdbc-install-driver-installs-oracle-i18n-companion ()
  "Installing Oracle JDBC should also install the orai18n companion jar."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-driver-"
    (let (downloaded)
      (cl-letf (((symbol-function 'clutch-jdbc--download-maven-driver)
                 (lambda (_coords dest)
                   (push (file-name-nondirectory dest) downloaded)
                   (with-temp-file dest (insert "jar")))))
        (clutch-jdbc-install-driver 'oracle)
        (should (member "ojdbc8.jar" downloaded))
        (should (member "orai18n.jar" downloaded))))))

(ert-deftest clutch-db-test-jdbc-install-driver-removes-conflicting-oracle-jar ()
  "Installing an Oracle driver should remove the conflicting Oracle jar."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-driver-"
    (cl-letf (((symbol-function 'clutch-jdbc--download-maven-driver)
               (lambda (_coords dest)
                 (with-temp-file dest (insert "jar")))))
      (make-directory (expand-file-name "drivers" tmpdir) t)
      (with-temp-file (expand-file-name "drivers/ojdbc11.jar" tmpdir)
        (insert "jar"))
      (clutch-jdbc-install-driver 'oracle)
      (should (file-exists-p (expand-file-name "drivers/ojdbc8.jar" tmpdir)))
      (should-not (file-exists-p (expand-file-name "drivers/ojdbc11.jar" tmpdir))))))

(ert-deftest clutch-db-test-jdbc-install-driver-uses-maven-artifacts ()
  "Maven-backed JDBC drivers should request and install expected artifacts."
  (dolist (case '((sqlserver "drivers/mssql-jdbc.jar"
                    "com.microsoft.sqlserver:mssql-jdbc:13.4.0.jre11" equal)
                  (duckdb "drivers/duckdb_jdbc.jar"
                   "org.duckdb:duckdb_jdbc:1.5.3.0" equal)
                  (mongodb "drivers/mongodb-jdbc.jar"
                   "org.mongodb:mongodb-jdbc:3.0.6:all" equal)
                  (redshift "drivers/redshift-jdbc42.jar"
                   "com.amazon.redshift:redshift-jdbc42:" prefix)))
    (pcase-let ((`(,driver ,jar-path ,expected-coords ,match) case))
      (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-driver-"
        (let (requested-coords)
          (cl-letf (((symbol-function 'clutch-jdbc--download-maven-driver)
                     (lambda (coords dest)
                       (setq requested-coords coords)
                       (make-directory (file-name-directory dest) t)
                       (with-temp-file dest (insert "jar")))))
            (clutch-jdbc-install-driver driver)
            (pcase match
              ('equal (should (equal requested-coords expected-coords)))
              ('prefix (should (string-prefix-p expected-coords requested-coords))))
            (should (file-exists-p (expand-file-name jar-path tmpdir)))))))))

(ert-deftest clutch-db-test-jdbc-installable-drivers-excludes-companions ()
  "Logging companion jars should not appear as top-level install choices.
`oracle-i18n' is a companion of `oracle' too, but it stays installable on
its own so `clutch-jdbc-install-driver' accepts the driver named in the
orai18n warning."
  (let ((installable (clutch-jdbc--installable-drivers)))
    (should (memq 'oracle installable))
    (should (memq 'clickhouse installable))
    (should (memq 'oracle-i18n installable))
    (dolist (companion '(slf4j-api slf4j-nop))
      (should-not (memq companion installable)))))

(ert-deftest clutch-db-test-jdbc-install-driver-restarts-agent-only-on-change ()
  "A live agent should restart only when install actually changed drivers."
  (ert-info ("case: every jar is already installed")
    (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-driver-"
      (make-directory (expand-file-name "drivers" tmpdir) t)
      (with-temp-file (expand-file-name "drivers/ojdbc8.jar" tmpdir)
        (insert "jar"))
      (with-temp-file (expand-file-name "drivers/orai18n.jar" tmpdir)
        (insert "jar"))
      (let (stopped)
        (cl-letf (((symbol-function 'clutch-jdbc--agent-live-p) (lambda () t))
                  ((symbol-function 'clutch-jdbc--stop-agent)
                   (lambda () (setq stopped t)))
                  ((symbol-function 'clutch-jdbc--download-maven-driver)
                   (lambda (&rest _)
                     (error "Should not download an already-installed driver"))))
          (clutch-jdbc-install-driver 'oracle)
          (should-not stopped)))))
  (ert-info ("case: a driver jar is missing")
    (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-driver-"
      (let (stopped)
        (cl-letf (((symbol-function 'clutch-jdbc--agent-live-p) (lambda () t))
                  ((symbol-function 'clutch-jdbc--stop-agent)
                   (lambda () (setq stopped t)))
                  ((symbol-function 'clutch-jdbc--download-maven-driver)
                   (lambda (_coords dest)
                     (with-temp-file dest (insert "jar")))))
          (clutch-jdbc-install-driver 'oracle)
          (should stopped))))))

;;;; Unit tests — props normalization

(ert-deftest clutch-db-test-jdbc-connect-normalizes-plist-props ()
  "JDBC should normalize plist properties and preserve Oracle cancel overrides."
  (let (captured-params)
    (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
              ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn _op params &optional _timeout-seconds)
                 (setq captured-params params)
                 '(:conn-id 1))))
      (dolist (disable-oob '(nil "false"))
        (clutch-db-jdbc-connect
         'oracle
         `(:host "db" :port 1521 :database "svc"
           :user "scott" :password "tiger"
           :props (,@(when disable-oob (list :oracle.net.disableOob disable-oob))
                   :role "reporting" :schema "HR")))
        (should (equal (alist-get 'props captured-params)
                       `(("oracle.net.disableOob" . ,(or disable-oob "true"))
                         ("role" . "reporting") ("schema" . "HR"))))))))

(ert-deftest clutch-db-test-jdbc-connect-generic-requires-driver-class ()
  "Generic JDBC connections must explicitly name the JDBC driver class."
  (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
            ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
            ((symbol-function 'clutch-jdbc--rpc)
             (lambda (&rest _args)
               (error "connect RPC should not run without :driver-class"))))
    (let ((err (should-error
                (clutch-db-jdbc-connect
                 'jdbc
                 '(:url "jdbc:kingbase8://127.0.0.1:54321/test"
                   :user "system"))
                :type 'clutch-db-error)))
      (should (string-match-p ":driver-class"
                              (error-message-string err))))))

(ert-deftest clutch-db-test-jdbc-connect-generic-sends-driver-class ()
  "Generic JDBC connections should pass :driver-class through to the agent."
  (let (captured-params)
    (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
              ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn _op params &optional _timeout-seconds)
                 (setq captured-params params)
                 '(:conn-id 12))))
      (clutch-db-jdbc-connect
       'jdbc
       '(:url "jdbc:kingbase8://127.0.0.1:54321/test"
         :driver-class "com.kingbase8.Driver"
         :user "system")))
    (should (equal (alist-get 'driver-class captured-params)
                   "com.kingbase8.Driver"))))

;;;; Unit tests — row normalization

(ert-deftest clutch-db-test-jdbc-normalize-row ()
  "JDBC row normalization unwraps complete values and keeps scalars."
  (dolist (case
           '((("text"
               (:__type "clob" :length 10 :preview "hello clob")
               42)
              ("text" "hello clob" 42))
             (((:__type "clob" :length 0)) (""))
             (((:__type "clob" :length 2 :preview "😀")) ("😀"))
             (((:__type "clob" :length 6 :preview "中😀é文")) ("中😀é文"))
             (((:__type "clob" :length 4 :preview "𐀀􏿿")) ("𐀀􏿿"))
             (((:__type "blob" :length 5 :text "hello")) ("hello"))
             ((1 "str" nil t) (1 "str" nil t))))
    (pcase-let ((`(,row ,expected) case))
      (should (equal (clutch-jdbc--normalize-row row) expected)))))

(ert-deftest clutch-db-test-jdbc-clob-preview-boundary ()
  "CLOB completeness uses UTF-16 units, including the preview boundary."
  (dolist (text (list (make-string 256 ?a)
                      (make-string 128 ?😀)
                      (concat (make-string 254 ?中) "😀")))
    (dolist (size '(256 257 258))
      (let ((value (car (clutch-jdbc--normalize-row
                         (list (list :__type "clob" :length size
                                     :preview text))))))
        (if (= size 256)
            (should (equal value text))
          (should (clutch-db-value-preview-p value))
          (should (= (clutch-db-value-preview-length value) size))
          (should (equal (clutch-db-value-preview-text value) text)))))))

(ert-deftest clutch-db-test-jdbc-normalize-row-maps-json-false-sentinel ()
  "JDBC JSON false sentinels should become the generic :false in rows."
  (let* ((sentinel clutch-jdbc--json-false)
         (row (list sentinel t nil :false
                    (list :flag sentinel
                          :nested (list sentinel "x"))
                    (vector sentinel 7)))
         (expected (list :false t nil :false
                         (list :flag :false
                               :nested (list :false "x"))
                         (vector :false 7))))
    (should (equal (clutch-jdbc--normalize-row row) expected))))

;;;; Unit tests — registered JDBC driver support

(ert-deftest clutch-db-test-jdbc-build-url-for-registered-drivers ()
  "Registered JDBC URL builders should apply default and explicit ports."
  (dolist (case '((redshift
                   (:host "cluster.us-east-1.redshift.amazonaws.com"
                    :database "mydb")
                   "jdbc:redshift://cluster.us-east-1.redshift.amazonaws.com:5439/mydb")
                  (redshift
                   (:host "cluster.example.com" :port 5440
                    :database "analytics")
                   "jdbc:redshift://cluster.example.com:5440/analytics")
                  (clickhouse
                   (:host "ch.corp.com" :database "default")
                   "jdbc:clickhouse://ch.corp.com:8123/default")
                  (clickhouse
                   (:host "ch.corp.com" :port 8443 :database "analytics")
                   "jdbc:clickhouse://ch.corp.com:8443/analytics")))
    (pcase-let ((`(,driver ,params ,expected) case))
      (should (equal (clutch-jdbc--build-url driver params) expected)))))

(ert-deftest clutch-db-test-jdbc-oracle-keyword-probe-keeps-default-sql-product ()
  "Oracle identifier rendering should not change the global SQL dialect."
  (let ((default-product (default-value 'sql-product))
        (clutch-jdbc--oracle-display-keyword-cache
         (make-hash-table :test 'equal)))
    (should (clutch-jdbc--oracle-display-keyword-p "SELECT"))
    (should (eq (default-value 'sql-product) default-product))))

;;;; Unit tests — ClickHouse driver support

(ert-deftest clutch-db-test-jdbc-install-driver-installs-clickhouse ()
  "Installing ClickHouse JDBC should download the all-classifier artifact and companions."
  (clutch-db-test--with-jdbc-temp-dir tmpdir "clutch-jdbc-driver-"
    (let (all-coords)
      (cl-letf (((symbol-function 'clutch-jdbc--download-maven-driver)
                 (lambda (coords dest)
                   (push coords all-coords)
                   (with-temp-file dest (insert "jar")))))
        (clutch-jdbc-install-driver 'clickhouse)
        (should (cl-some (lambda (c) (string-match-p ":all\\'" c)) all-coords))
        (should (file-exists-p (expand-file-name "drivers/clickhouse-jdbc.jar" tmpdir)))
        (should (file-exists-p (expand-file-name "drivers/slf4j-api.jar" tmpdir)))
        (should (file-exists-p (expand-file-name "drivers/slf4j-nop.jar" tmpdir)))))))

(ert-deftest clutch-db-test-jdbc-download-maven-classifier ()
  "Maven downloader should handle 4-segment coords (with classifier)."
  (let (captured-url)
    (cl-letf (((symbol-function 'url-copy-file)
               (lambda (url _dest &rest _) (setq captured-url url))))
      ;; 4-segment: group:artifact:version:classifier
      (clutch-jdbc--download-maven-driver
       "com.clickhouse:clickhouse-jdbc:0.9.8:all" "/tmp/test.jar")
      (should (string-match-p "clickhouse-jdbc-0.9.8-all\\.jar" captured-url))
      ;; 3-segment: group:artifact:version (unchanged behavior)
      (clutch-jdbc--download-maven-driver
       "com.amazon.redshift:redshift-jdbc42:2.1.0.30" "/tmp/test2.jar")
      (should (string-match-p "redshift-jdbc42-2.1.0.30\\.jar" captured-url)))))

;;;; Unit tests — clutch-jdbc--conn-schema

(ert-deftest clutch-db-test-jdbc-conn-schema ()
  "JDBC connection schema should follow driver defaults and explicit params."
  (dolist (case '((oracle-default (:driver oracle :user "app_user") "APP_USER")
                  (explicit-schema
                   (:driver oracle :user "app_user" :schema "REPORTING")
                   "REPORTING")
                  (non-oracle (:driver sqlserver :user "sa") nil)))
    (pcase-let ((`(,label ,params ,expected) case))
      (ert-info ((format "case: %s" label))
        (let ((conn (make-clutch-jdbc-conn :params params)))
          (should (equal (clutch-jdbc--conn-schema conn) expected)))))))

(ert-deftest clutch-db-test-jdbc-list-schemas-filters-oracle-system-schemas ()
  "Oracle JDBC schema listing should filter common system schemas."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 7
               :params '(:driver oracle :user "app_user" :rpc-timeout 9))))
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn _op _params &optional _timeout-seconds)
                 '(:schemas ("SYS" "SYSTEM" "APP_USER" "ANALYTICS" "SALES")))))
      (should (equal (clutch-db-list-schemas conn)
                     '("APP_USER" "ANALYTICS" "SALES"))))))

(ert-deftest clutch-db-test-jdbc-duckdb-list-schemas-keeps-default-main ()
  "DuckDB schema listing should keep `main' in the current catalog."
  (let ((conn (make-clutch-jdbc-conn
               :driver 'jdbc
               :params '(:driver jdbc
                         :url "jdbc:duckdb:/tmp/clutch-test.duckdb")))
        captured-sql)
    (cl-letf (((symbol-function 'clutch-db-query)
               (lambda (_conn sql)
                 (setq captured-sql sql)
                 (make-clutch-db-result :rows '(("main") ("reporting"))))))
      (should (equal (clutch-db-list-schemas conn) '("main" "reporting")))
      (should
       (equal captured-sql
              (concat "SELECT schema_name FROM duckdb_schemas() "
                      "WHERE database_name = current_catalog() "
                      "ORDER BY schema_name"))))))

(ert-deftest clutch-db-test-jdbc-set-current-schema-contract ()
  "JDBC schema switching should support Oracle sessions and reject generic JDBC."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 7
               :params '(:driver oracle :user "app_user")))
        captured-op captured-params)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout-seconds)
                 (setq captured-op op
                       captured-params params)
                 '(:conn-id 7 :schema "ANALYTICS"))))
      (should (equal (clutch-db-set-current-schema conn "ANALYTICS") "ANALYTICS"))
      (should (equal captured-op "set-current-schema"))
      (should (= (alist-get 'conn-id captured-params) 7))
      (should (equal (alist-get 'schema captured-params) "ANALYTICS"))
      (should (equal (plist-get (clutch-jdbc-conn-params conn) :schema)
                     "ANALYTICS"))
      (ert-info ("a listed name is taken as it is, in any case")
        (dolist (schema '("Alt_Mixed" "alt_lower"))
          (should (equal (clutch-db-set-current-schema conn schema) schema))
          (should (equal (alist-get 'schema captured-params) schema))))))
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 7
               :params '(:driver jdbc :display-name "KingbaseES" :rpc-timeout 9))))
    (should-error
     (clutch-db-set-current-schema conn "public")
     :type 'user-error)))

(ert-deftest clutch-db-test-jdbc-oracle-connect-starts-in-its-schema ()
  "An Oracle connection that names a schema should start its session in it.
Connecting left the session in the user's own schema while Clutch showed
and browsed the named one, so after `clutch-switch-schema' the automatic
reconnect ran unqualified SQL in another schema than the one shown."
  (let (ops schemas disconnected)
    (cl-letf (((symbol-function 'clutch-jdbc--setup-prerequisites) #'ignore)
              ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout-seconds)
                 (push op ops)
                 (pcase op
                   ("connect" '(:conn-id 7))
                   ("set-current-schema"
                    (push (alist-get 'schema params) schemas)
                    (when (equal (alist-get 'schema params) "GONE")
                      (signal 'clutch-db-error '("ORA-01435: user does not exist")))
                    '(:conn-id 7)))))
              ((symbol-function 'clutch-db-disconnect)
               (lambda (conn) (setq disconnected conn))))
      (cl-flet ((connect (&rest extra)
                  (setq ops nil schemas nil disconnected nil)
                  (clutch-db-jdbc-connect
                   'oracle
                   (append extra '(:host "db" :port 1521 :database "svc"
                                   :user "scott" :password "tiger")))))
        (let ((conn (connect :schema "reporting")))
          (should (equal (reverse ops) '("connect" "set-current-schema")))
          (should (equal schemas '("REPORTING")))
          (should (equal (clutch-db-current-schema conn) "REPORTING")))
        (ert-info (":schema is read as Oracle reads an identifier")
          (connect :schema "Hr")
          (should (equal schemas '("HR")))
          (connect :schema "\"alt_lower\"")
          (should (equal schemas '("alt_lower"))))
        (connect)
        (should (equal ops '("connect")))
        (should (equal (cadr (should-error (connect :schema "gone")
                                           :type 'clutch-db-error))
                       "Could not start in schema gone: ORA-01435: user does not exist"))
        (should (= (clutch-jdbc-conn-conn-id disconnected) 7))))))

(ert-deftest clutch-db-test-jdbc-oracle-follows-a-typed-schema-switch ()
  "An ALTER SESSION run on Oracle should move Clutch into the schema it set.
Clutch went on showing, browsing and reconnecting to the schema it had,
and its metadata sessions stayed there."
  (let ((server-schema "SYSTEM")
        read-fails executed rpc-schemas messages)
    (cl-flet ((conn ()
                (make-clutch-jdbc-conn
                 :conn-id 7 :params (list :driver 'oracle :user "system"))))
      (cl-letf (((symbol-function 'clutch-jdbc--execute-rpc)
                 (lambda (_conn _op payload)
                   (let ((sql (alist-get 'sql payload)))
                     (push sql executed)
                     (cond
                      ((string-match-p "SYS_CONTEXT" sql)
                       (when read-fails
                         (signal 'clutch-db-error '("connection lost")))
                       (make-clutch-db-result :rows (list (list server-schema))))
                      ((string-match-p "\\`ALTER SESSION" sql)
                       (setq server-schema "Alt_Mixed")
                       (make-clutch-db-result :affected-rows 0))
                      (t (make-clutch-db-result :affected-rows 0))))))
                ((symbol-function 'clutch-jdbc--rpc)
                 (lambda (_conn op params &optional _timeout-seconds)
                   (should (equal op "set-current-schema"))
                   (push (alist-get 'schema params) rpc-schemas)
                   '(:conn-id 7)))
                ((symbol-function 'message)
                 (lambda (format-string &rest args)
                   (push (apply #'format format-string args) messages))))
        (ert-info ("ALTER SESSION moves every session, in the exact case")
          (let ((conn (conn))
                (sql "ALTER SESSION SET CURRENT_SCHEMA = \"Alt_Mixed\""))
            (should (clutch-db-result-p (clutch-db-query conn sql)))
            (should (clutch-db-namespace-switch-p conn sql))
            (should (equal rpc-schemas '("Alt_Mixed")))
            (should (equal (clutch-db-current-schema conn) "Alt_Mixed"))
            (should (equal (clutch-db-update-namespace-params
                            conn '(:driver oracle :user "system"))
                           '(:driver oracle :user "system" :schema "\"Alt_Mixed\"")))
            (ert-info ("the recorded name leads back to the schema")
              (should (equal (clutch-db-update-namespace-params
                              conn '(:driver oracle :user "system"
                                     :schema "\"Alt_Mixed\""))
                             '(:driver oracle :user "system"
                               :schema "\"Alt_Mixed\""))))))
        (ert-info ("an ALTER that leaves the schema keeps the parameters")
          (setq server-schema "SYSTEM" rpc-schemas nil)
          (let ((conn (conn))
                (sql "ALTER TABLE t ADD c NUMBER"))
            (clutch-db-query conn sql)
            (should (clutch-db-namespace-switch-p conn sql))
            (should-not rpc-schemas)
            (should (equal (clutch-db-update-namespace-params
                            conn '(:driver oracle :user "system"))
                           '(:driver oracle :user "system")))))
        (ert-info ("parameters that already lead to the schema stay as they are")
          (let ((conn (make-clutch-jdbc-conn
                       :conn-id 7 :params (list :driver 'oracle :user "system"
                                                :schema "SYSTEM"))))
            (should (equal (clutch-db-update-namespace-params
                            conn '(:driver oracle :user "system"))
                           '(:driver oracle :user "system"))))
          (let ((conn (make-clutch-jdbc-conn
                       :conn-id 7 :params (list :driver 'oracle :user "system"
                                                :schema "HR"))))
            (should (equal (clutch-db-update-namespace-params
                            conn '(:driver oracle :user "system" :schema "hr"))
                           '(:driver oracle :user "system" :schema "hr")))))
        (ert-info ("other statements are not followed")
          (setq executed nil)
          (let ((conn (conn)))
            (clutch-db-query conn "SELECT 1 FROM dual")
            (should (equal executed '("SELECT 1 FROM dual")))
            (should-not (clutch-db-namespace-switch-p conn "SELECT 1 FROM dual"))))
        (ert-info ("only Oracle is followed")
          (setq executed nil)
          (let ((conn (make-clutch-jdbc-conn
                       :conn-id 8 :params '(:driver sqlserver :user "sa"))))
            (clutch-db-query conn "ALTER TABLE t ADD c INT")
            (should (equal executed '("ALTER TABLE t ADD c INT")))
            (should-not (clutch-db-namespace-switch-p
                         conn "ALTER TABLE t ADD c INT"))))
        (ert-info ("failing to read the schema back only reports it")
          (setq read-fails t rpc-schemas nil messages nil)
          (let ((conn (conn)))
            (should (clutch-db-result-p
                     (clutch-db-query conn "ALTER SESSION SET CURRENT_SCHEMA = hr")))
            (should-not rpc-schemas)
            (should (equal (clutch-db-current-schema conn) "SYSTEM"))
            (should (equal messages
                           '("Could not follow the current schema: connection lost")))))))))

(ert-deftest clutch-db-test-jdbc-oracle-follows-before-the-async-callback ()
  "An asynchronous ALTER SESSION should be followed before its outcome arrives.
The console reads the schema back from the connection when the outcome
arrives, so it must already be the new one."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 7 :params (list :driver 'oracle :user "system")))
        seen)
    (cl-letf (((symbol-function 'clutch-jdbc--execute-rpc-async)
               (lambda (_conn _op _payload callback)
                 (funcall callback (make-clutch-db-result :affected-rows 0) nil)))
              ((symbol-function 'clutch-jdbc--execute-rpc)
               (lambda (_conn _op _payload)
                 (make-clutch-db-result :rows '(("HR")))))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (&rest _args) '(:conn-id 7))))
      (clutch-db-query-async conn "ALTER SESSION SET CURRENT_SCHEMA = hr"
                             (lambda (result error)
                               (setq seen (list (clutch-db-result-p result) error
                                                (clutch-db-current-schema conn)))))
      (should (equal seen '(t nil "HR"))))
    (ert-info ("a statement that failed is not followed")
      (let ((conn (make-clutch-jdbc-conn
                   :conn-id 8 :params (list :driver 'oracle :user "system")))
            (err '(clutch-db-error "ORA-01435: user does not exist"))
            followed)
        (cl-letf (((symbol-function 'clutch-jdbc--execute-rpc-async)
                   (lambda (_conn _op _payload callback)
                     (funcall callback nil err)))
                  ((symbol-function 'clutch-jdbc--execute-rpc)
                   (lambda (&rest _args) (setq followed t)))
                  ((symbol-function 'clutch-jdbc--rpc)
                   (lambda (&rest _args) (setq followed t))))
          (clutch-db-query-async conn "ALTER SESSION SET CURRENT_SCHEMA = nobody"
                                 (lambda (result error)
                                   (setq seen (list result error)))))
        (should-not followed)
        (should (equal seen (list nil err)))))
    (ert-info ("a quit while following still delivers the outcome once")
      (let ((conn (make-clutch-jdbc-conn
                   :conn-id 9 :params (list :driver 'oracle :user "system")))
            calls)
        (cl-letf (((symbol-function 'clutch-jdbc--execute-rpc-async)
                   (lambda (_conn _op _payload callback)
                     (funcall callback (make-clutch-db-result :affected-rows 0) nil)))
                  ((symbol-function 'clutch-jdbc--execute-rpc)
                   (lambda (&rest _args) (signal 'quit nil))))
          (condition-case nil
              (clutch-db-query-async conn "ALTER SESSION SET CURRENT_SCHEMA = hr"
                                     (lambda (result error)
                                       (push (list (clutch-db-result-p result) error)
                                             calls)))
            (quit nil)))
        (should (equal calls '((t nil))))))))

(ert-deftest clutch-db-test-mysql-plan-legacy-server ()
  "Older MySQL plans use table steps without invented costs or hierarchy."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :server-version "5.7.44")))
    (should (equal (clutch-db-plan-sql conn "SELECT 1" nil)
                   "EXPLAIN SELECT 1"))
    (should-error (clutch-db-plan-sql conn "SELECT 1" t) :type 'user-error)
    (should
     (equal (clutch-db-plan
             conn (make-clutch-db-result
                   :columns '((:name "id") (:name "select_type") (:name "table")
                              (:name "type") (:name "key") (:name "rows")
                              (:name "Extra"))
                   :rows '((1 "SIMPLE" "people" "ALL" nil 12 "Using where"))))
            '(:unit nil :roots
              ((:label "SIMPLE: people; access ALL; Using where" :rows 12))))))
  (should (equal (clutch-db-plan-sql
                  (make-mysql-conn :server-version "8.0.15") "SELECT 1" nil)
                 "EXPLAIN SELECT 1"))
  (should-error (clutch-db-plan-sql
                 (make-mysql-conn :server-version "8.0.17") "SELECT 1" t)
                :type 'user-error)
  ;; The handshake reports the server's own string, suffix included.
  (should (equal (clutch-db-plan-sql
                  (make-mysql-conn :server-version "5.7.44-log") "SELECT 1" nil)
                 "EXPLAIN SELECT 1"))
  (should (equal (clutch-db-plan-sql
                  (make-mysql-conn :server-version "8.0.36-0ubuntu0.22.04.1")
                  "SELECT 1" t)
                 "EXPLAIN ANALYZE SELECT 1")))

(ert-deftest clutch-db-test-mysql-plan-reads-tree-text ()
  "A MySQL tree plan becomes nested nodes with the planner's total cost,
or, when measured, each step's time per loop times its loops; MariaDB,
which has no tree format, has no plan."
  (require 'clutch-db-mysql)
  (let* ((conn (make-mysql-conn :server-version "8.0.40"))
         (plan (lambda (text)
                 (clutch-db-plan conn (make-clutch-db-result
                                       :rows (list (list text)))))))
    (should (equal (clutch-db-plan-sql conn "SELECT 1" nil)
                   "EXPLAIN FORMAT=TREE SELECT 1"))
    (should (equal (clutch-db-plan-sql conn "SELECT 1" t)
                   "EXPLAIN ANALYZE SELECT 1"))
    (should-not (clutch-db-plan-sql
                 (make-mysql-conn :server-version "10.11.6-MariaDB") "SELECT 1"
                 nil))
    (should (equal (funcall plan "-> Nested loop inner join  (cost=2.5..4.95 rows=11)
    -> Filter: (c.a_id is not null)  (cost=1.35 rows=11)
        -> Table scan on c  (cost=1.35 rows=11)
    -> Single-row index lookup on a using PRIMARY (id=c.a_id)  (cost=0.26 rows=1)
")
                   '(:unit cost
                     :roots ((:label "Nested loop inner join" :total 4.95 :rows 11
                              :children
                              ((:label "Filter: (c.a_id is not null)" :total 1.35
                                :rows 11
                                :children ((:label "Table scan on c" :total 1.35
                                            :rows 11 :children nil)))
                               (:label "Single-row index lookup on a using PRIMARY (id=c.a_id)"
                                :total 0.26 :rows 1 :children nil)))))))
    (should (equal (funcall plan "-> Nested loop inner join  (cost=4.95 rows=11) (actual time=0.081..0.146 rows=11 loops=1)
    -> Table scan on c  (cost=1.35 rows=11) (actual time=0.044..0.065 rows=11 loops=1)
    -> Index lookup on a using k (k=c.k)  (cost=0.26 rows=1) (actual time=0.25..0.5 rows=1 loops=4)
    -> Table scan on d  (cost=1.1e+3 rows=5) (never executed)
")
                   '(:unit ms
                     :roots ((:label "Nested loop inner join" :total 0.146 :rows 11
                              :children
                              ((:label "Table scan on c" :total 0.065 :rows 11
                                :children nil)
                               (:label "Index lookup on a using k (k=c.k)"
                                :total 2.0 :rows 1 :children nil)
                               (:label "Table scan on d" :total 0 :rows nil
                                :children nil)))))))))

(ert-deftest clutch-db-test-jdbc-plan-follows-the-url ()
  "A JDBC connection has the plan of the database its URL names: JSON
text for PostgreSQL, the tree format for MySQL, and none otherwise."
  (cl-flet ((conn (url) (make-clutch-jdbc-conn :driver 'jdbc
                                               :params (list :url url)))
            (result (value) (make-clutch-db-result :rows (list (list value)))))
    (let ((pg (conn "jdbc:postgresql://db/app"))
          (mysql (conn "jdbc:mysql://db/app")))
      (should (equal (clutch-db-plan-sql pg "SELECT 1" t)
                     "EXPLAIN (FORMAT JSON, ANALYZE) SELECT 1"))
      (should (equal (clutch-db-plan-sql mysql "SELECT 1" nil)
                     "EXPLAIN FORMAT=TREE SELECT 1"))
      (should-not (clutch-db-plan-sql (conn "jdbc:oracle:thin:@db:1521/x")
                                      "SELECT 1" nil))
      (should (equal (clutch-db-plan
                      pg (result "[{\"Plan\": {\"Node Type\": \"Seq Scan\",
                                    \"Relation Name\": \"t\", \"Alias\": \"t\",
                                    \"Total Cost\": 1.5, \"Plan Rows\": 3}}]"))
                     '(:unit cost
                       :roots ((:label "Seq Scan on t" :total 1.5 :rows 3
                                :children nil)))))
      (should (equal (clutch-db-plan
                      mysql (result "-> Table scan on t  (cost=0.55 rows=3)\n"))
                     '(:unit cost
                       :roots ((:label "Table scan on t" :total 0.55 :rows 3
                                :children nil))))))))

(ert-deftest clutch-db-test-mysql-results-show-their-warnings ()
  "A MySQL result with warnings should show what SHOW WARNINGS lists.
A statement without warnings asks nothing more, and one whose warnings
cannot be read still delivers its result, with the reason as a message."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "app"))
        (readable t)
        queries)
    (cl-letf (((symbol-function 'mysql-query)
               (lambda (_conn sql)
                 (push sql queries)
                 (cond
                  ((not (equal sql "SHOW WARNINGS LIMIT 100"))
                   (make-mysql-result
                    :connection conn :affected-rows 1
                    :warnings (cond ((string-prefix-p "INSERT" sql) 2)
                                    ((string-prefix-p "LOAD" sql) 80)
                                    (t 0))))
                  ((eq readable 'timeout) (signal 'mysql-timeout '("read timed out")))
                  (readable
                   (make-mysql-result
                    :connection conn
                    :rows '(("Warning" 1265 "Data truncated for column 'n' at row 1")
                            ("Note" 1051 "Unknown table 't'"))))
                  (t (signal 'mysql-query-error '("lost")))))))
      (should (equal (clutch-db-result-messages
                      (clutch-db-query conn "INSERT INTO t VALUES (1)"))
                     '("Warning (1265): Data truncated for column 'n' at row 1"
                       "Note (1051): Unknown table 't'")))
      ;; Warnings the server did not keep, or past the limit, are counted.
      (should (equal (car (last (clutch-db-result-messages
                                 (clutch-db-query conn "LOAD DATA INFILE 'x' INTO TABLE t"))))
                     "78 more warnings not shown"))
      (setq queries nil)
      (should-not (clutch-db-result-messages
                   (clutch-db-query conn "UPDATE t SET n = 1")))
      (should (equal queries '("UPDATE t SET n = 1")))
      (setq readable nil)
      (should (equal (clutch-db-result-messages
                      (clutch-db-query conn "INSERT INTO t VALUES (2)"))
                     '("Warnings could not be read: lost")))
      ;; A timeout resynchronizes or closes CONN before the result returns.
      (let (interrupted)
        (setq readable 'timeout)
        (cl-letf (((symbol-function 'clutch-db-interrupt-query)
                   (lambda (actual) (setq interrupted actual) t)))
          (should (string-prefix-p
                   "Warnings could not be read: "
                   (car (clutch-db-result-messages
                         (clutch-db-query conn "INSERT INTO t VALUES (3)")))))
          (should (eq interrupted conn)))))
    ;; Asking for the database after a USE would replace the warnings.
    (let (finish result)
      (setq queries nil)
      (cl-letf (((symbol-function 'mysql-query)
                 (lambda (_conn sql)
                   (push sql queries)
                   (make-mysql-result :connection conn :rows '(("Note" 1 "kept")))))
                ((symbol-function 'mysql-query-async)
                 (lambda (_conn _sql callback) (setq finish callback)))
                ((symbol-function 'mysql-refresh-current-database)
                 (lambda (_conn) (push "SELECT DATABASE()" queries))))
        (should (clutch-db-query-async conn "USE app"
                                       (lambda (r _error) (setq result r))))
        (funcall finish (make-mysql-result :connection conn :warnings 1) nil)
        (should (equal (reverse queries) '("SHOW WARNINGS LIMIT 100" "SELECT DATABASE()")))
        (should (equal (clutch-db-result-messages result) '("Note (1): kept")))))))

(ert-deftest clutch-db-test-mysql-set-current-schema-updates-connection-database ()
  "MySQL schema switching should execute USE and update the connection database."
  (let ((conn (make-mysql-conn :database "sales"))
        executed-sql)
    (cl-letf (((symbol-function 'mysql-query)
               (lambda (_conn sql)
                 (setq executed-sql sql)
                 (make-mysql-result :connection conn :affected-rows 0))))
      (should (equal (clutch-db-set-current-schema conn "analytics") "analytics"))
      (should (equal executed-sql "USE `analytics`"))
      (should (equal (mysql-current-database conn) "analytics")))))

(ert-deftest clutch-db-test-mysql-records-the-database-a-use-chose ()
  "A USE through the MySQL adapter should leave mysql.el on its database.
mysql.el kept the database it connected to, so a console went on showing
and loading that one after a typed USE.  A USE whose database cannot be
recorded still delivers its own outcome, and a timeout while asking goes
through the adapter's timeout recovery."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "app"))
        refreshed outcomes)
    (cl-flet ((note (result error) (push (list result error) outcomes)))
      (cl-letf (((symbol-function 'mysql-query)
                 (lambda (_conn _sql) (make-mysql-result)))
                ((symbol-function 'mysql-query-async)
                 (lambda (_conn _sql callback)
                   (funcall callback (make-mysql-result) nil)))
                ((symbol-function 'mysql-refresh-current-database)
                 (lambda (mysql-conn) (push mysql-conn refreshed) "other")))
        (clutch-db-query conn "USE other")
        (clutch-db-query conn "SELECT 1")
        (clutch-db-query-async conn "/* go */ use other" #'note)
        (should (equal refreshed (list conn conn)))
        (should (clutch-db-namespace-switch-p conn "-- go\nUSE other"))
        (should-not (clutch-db-namespace-switch-p conn "SELECT 1"))
        (let (messages recovered)
          (cl-letf (((symbol-function 'mysql-refresh-current-database)
                     (lambda (_conn) (signal 'mysql-error '("Lost connection"))))
                    ((symbol-function 'message)
                     (lambda (format-string &rest args)
                       (push (apply #'format format-string args) messages))))
            (clutch-db-query-async conn "USE other" #'note)
            (should (clutch-db-query conn "USE other"))
            (cl-letf (((symbol-function 'mysql-refresh-current-database)
                       (lambda (_conn) (signal 'mysql-timeout '("Read timeout"))))
                      ((symbol-function 'clutch-db-mysql--handle-query-timeout)
                       (lambda (_conn _err)
                         (setq recovered t)
                         (signal 'clutch-db-error '("Query timed out")))))
              (clutch-db-query-async conn "USE other" #'note)))
          (should recovered)
          (should (= (length messages) 3))
          (should (cl-every (lambda (text)
                              (string-prefix-p "Could not read the current database back"
                                               text))
                            messages)))))
    (should (= (length outcomes) 3))
    (should (cl-every #'car outcomes))))

(ert-deftest clutch-db-test-mysql-asks-for-the-database-after-a-drop ()
  "A DROP through the MySQL adapter should have mysql.el ask for its database.
Dropping the current database leaves the session with none, but mysql.el
kept its name, so a console went on showing that database, and its
reconnect asked for one that no longer existed.  Loading its tables then
failed too, as SHOW TABLES needs a database; the server says whether one
is current, since an older mysql.el records none after a USE."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "app"))
        refreshed)
    (cl-letf (((symbol-function 'mysql-query)
               (lambda (_conn _sql) (make-mysql-result)))
              ((symbol-function 'mysql-query-async)
               (lambda (_conn _sql callback)
                 (funcall callback (make-mysql-result) nil)))
              ((symbol-function 'mysql-refresh-current-database)
               (lambda (mysql-conn)
                 (push mysql-conn refreshed)
                 (setf (mysql-conn-database mysql-conn) nil))))
      (clutch-db-query conn "DROP DATABASE app")
      (should-not (clutch-db-current-schema conn))
      (should (equal (clutch-db-update-namespace-params conn '(:database "app"))
                     '(:database nil)))
      (cl-flet ((tables-for (reply)
                  ;; SHOW TABLES answers with REPLY: rows, or an error.
                  (cl-letf (((symbol-function 'mysql-query)
                             (lambda (_conn _sql)
                               (if (stringp reply)
                                   (signal 'mysql-query-error (list reply))
                                 (make-mysql-result :rows reply)))))
                    (clutch-db-list-tables conn))))
        (should-not (tables-for "[1046] (3D000) No database selected"))
        (should (equal (tables-for '(("t1") ("t2"))) '("t1" "t2")))
        (should-error (tables-for "[1142] (42000) SHOW command denied")
                      :type 'clutch-db-error))
      (clutch-db-query-async conn "/* go */ drop schema if exists app" #'ignore)
      (should (equal refreshed (list conn conn)))
      (should (clutch-db-namespace-switch-p conn "DROP DATABASE app"))
      (should-not (clutch-db-namespace-switch-p conn "CREATE DATABASE app")))))

(ert-deftest clutch-db-test-mysql-set-auto-commit-signals-a-clutch-error ()
  "A failure to set MySQL's commit mode should signal `clutch-db-error'.
It escaped as a raw `mysql-error', which a reconnect that restores the
commit mode passed on unexplained."
  (require 'clutch-db-mysql)
  (cl-letf (((symbol-function 'mysql-set-autocommit)
             (lambda (_conn _auto-commit)
               (signal 'mysql-query-error '("[2013] Lost connection")))))
    (should-error (clutch-db-set-auto-commit (make-mysql-conn) nil)
                  :type 'clutch-db-error)))

(ert-deftest clutch-db-test-pg-disconnect-keeps-the-commit-mode ()
  "A disconnected PostgreSQL connection should still say it was in manual mode.
Disconnecting cleared the mode, so the connection that replaced a session
retired after a quit came back in Auto mode."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :database "test")))
    (cl-letf (((symbol-function 'pgsql-disconnect) #'ignore))
      (clutch-db-set-auto-commit conn nil)
      (clutch-db-disconnect conn)
      (should (clutch-db-manual-commit-p conn)))))

;;;; Unit tests — backend registry

(ert-deftest clutch-db-test-backend-features ()
  "Test that backend features are correctly registered."
  :tags '(:smoke)
  (let ((mysql-features (alist-get 'mysql clutch-backend--registry))
        (pg-features (alist-get 'pg clutch-backend--registry))
        (sqlite-features (clutch-backend-feature 'sqlite))
        (jdbc-features (clutch-backend-feature 'jdbc))
        (clickhouse-features (clutch-backend-feature 'clickhouse))
        (mongodb-features (clutch-backend-feature 'mongodb))
        (redis-features (clutch-backend-feature 'redis)))
    ;; MySQL backend
    (should mysql-features)
    (should (eq (plist-get mysql-features :require) 'clutch-db-mysql))
    (should (eq (plist-get mysql-features :connect-fn) 'clutch-db-mysql-connect))
    (should (equal (plist-get mysql-features :display-name) "MySQL"))
    (should (= (plist-get mysql-features :default-port) 3306))
    (should (eq (plist-get mysql-features :support-level) 'core))
    (should (eq (plist-get mysql-features :data-model) 'relational))
    (should (eq (plist-get mysql-features :sql-product) 'mysql))
    ;; PostgreSQL backend
    (should pg-features)
    (should (eq (plist-get pg-features :require) 'clutch-db-pg))
    (should (eq (plist-get pg-features :connect-fn) 'clutch-db-pg-connect))
    (should (equal (plist-get pg-features :display-name) "PostgreSQL"))
    (should (= (plist-get pg-features :default-port) 5432))
    (should (eq (plist-get pg-features :support-level) 'core))
    (should (eq (plist-get pg-features :data-model) 'relational))
    (should (eq (plist-get pg-features :sql-product) 'postgres))
    (should (eq (plist-get sqlite-features :data-model) 'relational))
    ;; Generic JDBC backend
    (should jdbc-features)
    (should (eq (plist-get jdbc-features :require) 'clutch-db-jdbc))
    (should (functionp (plist-get jdbc-features :connect-fn)))
    (should (eq (plist-get jdbc-features :support-level) 'basic))
    (should-not (clutch-backend-manual-choice-p 'jdbc))
    (should (eq (plist-get clickhouse-features :require) 'clutch-db-jdbc))
    (should (equal (plist-get clickhouse-features :display-name) "ClickHouse"))
    (should (= (plist-get clickhouse-features :default-port) 8123))
    (should (eq (plist-get clickhouse-features :support-level) 'basic))
    (should (eq (plist-get mongodb-features :require) 'clutch-mongodb))
    (should (eq (plist-get mongodb-features :connect-fn)
                'clutch-mongodb-connect))
    (should (equal (plist-get mongodb-features :display-name) "MongoDB"))
    (should (= (plist-get mongodb-features :default-port) 27017))
    (should (eq (plist-get mongodb-features :support-level) 'basic))
    (should (eq (plist-get mongodb-features :data-model) 'document))
    (should (clutch-backend-manual-choice-p 'mongodb))
    (should-not (clutch-backend-feature 'sql-interface-mongodb))
    (should (eq (plist-get redis-features :require) 'clutch-redis))
    (should (equal (plist-get redis-features :display-name) "Redis"))
    (should (= (plist-get redis-features :default-port) 6379))
    (should (eq (plist-get redis-features :support-level) 'basic))
    (should (eq (plist-get redis-features :data-model) 'key-value))
    (should (eq (clutch-backend-query-mode 'redis) #'clutch-redis-mode)))
  (let ((jdbc-loads 0)
        (orig-require (symbol-function 'require)))
    (cl-letf (((symbol-function 'require)
               (lambda (feature &rest args)
                 (when (eq feature 'clutch-db-jdbc)
                   (cl-incf jdbc-loads))
                 (apply orig-require feature args))))
      (should-not (clutch-backend-normalize nil))
      (should-not (clutch-backend-feature nil))
      (should (= jdbc-loads 0)))))

(ert-deftest clutch-db-test-sql-surface-p-follows-data-model-and-surface ()
  "SQL surface detection should not treat every non-document backend as SQL."
  (let ((clutch-backend--registry
         (append clutch-backend--registry
                 '((docdb . (:display-name "DocDB"
                              :data-model document
                              :surfaces
                              ((query-service . (:execution-model sql
                                                 :transport jdbc)))))))))
    (cl-letf (((symbol-function 'clutch-db-backend-key)
               (lambda (conn)
                 (pcase conn
                   ('mysql-conn 'mysql)
                   ('mongo-conn 'mongodb)
                   ('doc-conn 'docdb)
                   ('redis-conn 'redis)
                   (_ nil)))))
      (should (clutch-db-sql-surface-p 'mysql-conn nil))
      (should-not (clutch-db-sql-surface-p 'mongo-conn nil))
      (should (clutch-db-sql-surface-p
               'mongo-conn '(:backend mongodb :surface sql-interface)))
      (should-not (clutch-db-sql-surface-p
                   'mongo-conn '(:backend mongodb :surface sql)))
      (should (clutch-db-sql-surface-p
               'doc-conn '(:backend docdb :surface query-service)))
      (should (clutch-backend-jdbc-transport-p
               'docdb '(:surface query-service)))
      (should-not (clutch-db-sql-surface-p 'doc-conn nil))
      (should-not (clutch-db-sql-surface-p 'redis-conn nil)))))

(ert-deftest clutch-db-test-backend-query-mode-follows-surface-metadata ()
  "Query console modes should come from backend registry surface metadata."
  (let ((clutch-backend--registry
         '((mongodb . (:query-mode clutch-mongodb-mode
                       :query-mode-require clutch-document
                       :surfaces ((sql-interface . (:query-mode clutch-mode)))))))
        required)
    (cl-letf (((symbol-function 'require)
               (lambda (feature &optional _filename _noerror)
                 (push feature required)
                 t)))
      (should (eq (clutch-backend-query-mode
                   'mongodb
                   '(:backend mongodb))
                  'clutch-mongodb-mode))
      (should (equal required '(clutch-document)))
      (setq required nil)
      (should (eq (clutch-backend-query-mode
                   'mongodb
                   '(:backend mongodb :surface sql-interface))
                  'clutch-mode))
      (should-not required))))

(ert-deftest clutch-db-test-manual-backend-choices-follow-registry ()
  "Manual connect choices should include registered concrete backend metadata."
  (require 'clutch)
  (let ((choices (clutch--manual-backend-choices)))
    (should (member 'mysql choices))
    (should (member 'clickhouse choices))
    (should (member 'mongodb choices))
    (should-not (member 'sql-interface-mongodb choices))
    (should-not (member 'jdbc choices))
    (dolist (backend choices)
      (should (clutch-backend-display-name backend))
      (unless (eq backend 'sqlite)
        (should (numberp (clutch-backend-default-port backend)))))))

(ert-deftest clutch-db-test-connect-requires-selected-backend-only ()
  "`clutch-db-connect' should require only the selected adapter."
  (let ((clutch-backend--registry
         '((mysql . (:require clutch-db-mysql :connect-fn clutch-db-mysql-connect))
           (pg . (:require clutch-db-pg :connect-fn clutch-db-pg-connect))))
        required)
    (cl-letf (((symbol-function 'require)
               (lambda (feature &optional _filename _noerror)
                 (push feature required)
                 t))
              ((symbol-function 'clutch-db-mysql-connect)
               (lambda (params)
                 (cons 'mysql-conn params)))
              ((symbol-function 'clutch-db-pg-connect)
               (lambda (params)
                 (cons 'pg-conn params)))
              ((symbol-function 'clutch-db-init-connection)
               #'ignore))
      (should (equal (clutch-db-connect 'mysql '(:database "app"))
                     '(mysql-conn :database "app")))
      (should (equal (nreverse required) '(clutch-db-mysql))))))

(ert-deftest clutch-db-test-generic-jdbc-display-name-prefers-custom-label ()
  "Generic JDBC connections should honor a user-facing display label."
  (require 'clutch)
  (let ((conn (make-clutch-jdbc-conn
               :params '(:driver jdbc :display-name "KingbaseES"))))
    (should (clutch-backend-jdbc-transport-p 'jdbc '(:backend jdbc)))
    (should (clutch-backend-jdbc-transport-p
             'clickhouse '(:backend clickhouse)))
    (should (eq (clutch-db-backend-key
                 (make-clutch-jdbc-conn :params '(:driver clickhouse)))
                'clickhouse))
    (should (equal (clutch--backend-display-name-from-params
                    '(:backend jdbc :display-name "KingbaseES"))
                   "KingbaseES"))
    (should (equal (clutch-db-display-name conn) "KingbaseES"))))

(ert-deftest clutch-db-test-build-conn-routes-generic-jdbc-through-jdbc-backend ()
  "The generic JDBC backend should pass :url through to `clutch-db-connect'."
  :tags '(:smoke)
  (require 'clutch)
  (let (captured-backend captured-params)
    (cl-letf (((symbol-function 'clutch--resolve-password)
               (lambda (_params) "secret"))
              ((symbol-function 'clutch-db-connect)
               (lambda (backend params)
                 (setq captured-backend backend
                       captured-params params)
                 'fake-conn))
              ((symbol-function 'clutch--connection-alive-p)
               (lambda (_conn) t)))
      (should (eq (clutch-open-connection
                   '(:backend jdbc
                     :url "jdbc:kingbase8://127.0.0.1:54321/test"
                     :display-name "KingbaseES"
                     :user "system"))
                  'fake-conn))
      (should (eq captured-backend 'jdbc))
      (should (equal (plist-get captured-params :url)
                     "jdbc:kingbase8://127.0.0.1:54321/test"))
      (should (equal (plist-get captured-params :display-name) "KingbaseES"))
      (should (equal (plist-get captured-params :password) "secret"))
      (should-not (plist-member captured-params :backend)))))

(ert-deftest clutch-db-test-unknown-backend ()
  "Test that connecting with unknown backend signals error."
  (should-error
   (clutch-db-connect 'unknown '(:host "localhost"))
   :type 'user-error))

(ert-deftest clutch-db-test-native-backend-missing-package-errors-clearly ()
  "Missing optional protocol packages should raise a direct backend error."
  (dolist (case '((mysql mysql "mysql.el")
                  (pg pgsql "pgsql.el")))
    (pcase-let ((`(,backend ,protocol ,expected) case))
      (ert-info ((symbol-name backend))
        (let ((orig-require (symbol-function 'require)))
          (cl-letf (((symbol-function 'require)
                     (lambda (requested &optional filename noerror)
                       (if (eq requested protocol)
                           (if noerror nil
                             (signal 'file-missing
                                     (list "Cannot open load file"
                                           "No such file or directory"
                                           (symbol-name protocol))))
                         (funcall orig-require requested filename noerror)))))
            (condition-case err
                (progn
                  (clutch-db-connect backend '(:host "localhost"))
                  (should nil))
              (clutch-db-error
               (should (string-match-p expected (cadr err)))))))))))

(ert-deftest clutch-db-test-jdbc-driver-backend-loads-jdbc-on-demand ()
  "Driver-style JDBC backends should load `clutch-db-jdbc' on demand."
  (let ((clutch-backend--registry
         '((mysql . (:require clutch-db-mysql :connect-fn clutch-db-mysql-connect))
           (pg . (:require clutch-db-pg :connect-fn clutch-db-pg-connect))
           (sqlite . (:require clutch-db-sqlite :connect-fn clutch-db-sqlite-connect))))
        required
        captured-params)
    (cl-letf (((symbol-function 'require)
               (lambda (feature &optional _filename _noerror)
                 (pcase feature
                   ('clutch-db-jdbc
                    (setq required t)
                    (push (cons 'oracle
                                (list :require 'clutch-db-jdbc
                                      :connect-fn (lambda (params)
                                                    (setq captured-params params)
                                                    'fake-conn)))
                          clutch-backend--registry)
                    t)
                   (_ t))))
              ((symbol-function 'clutch-db-init-connection)
               (lambda (_conn) nil)))
      (should (eq (clutch-db-connect 'oracle '(:user "scott" :database "orcl"))
                  'fake-conn))
      (should required)
      (should (equal captured-params '(:user "scott" :database "orcl"))))))

;;;; Unit tests — MySQL type category mapping

(ert-deftest clutch-db-test-mysql-type-categories ()
  "Test MySQL type to category mapping."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (dolist (case `((,mysql-type-long 33 numeric)
                  (,mysql-type-float 33 numeric)
                  (,mysql-type-double 33 numeric)
                  (,mysql-type-decimal 33 numeric)
                  (,mysql-type-longlong 33 numeric)
                  (,mysql-type-date 33 date)
                  (,mysql-type-time 33 time)
                  (,mysql-type-datetime 33 datetime)
                  (,mysql-type-timestamp 33 datetime)
                  (,mysql-type-blob 63 blob)
                  (,mysql-type-blob 33 text)
                  (,mysql-type-json 63 json)
                  (9999 0 text)))
    (pcase-let ((`(,type ,charset ,expected) case))
      (should (eq (clutch-db-mysql--type-category type charset)
                  expected)))))

(ert-deftest clutch-db-test-mysql-convert-columns ()
  "Test MySQL column conversion."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (let* ((mysql-cols (list (list :name "id" :type mysql-type-long :character-set 33)
                           (list :name "data" :type mysql-type-json :character-set 63)
                           (list :name "blob_bin" :type mysql-type-blob :character-set 63)
                           (list :name "blob_txt" :org-table "" :org-name "v" :type mysql-type-blob :character-set 33)
                           (list :name "created" :type mysql-type-datetime :character-set 33)))
         (converted (clutch-db-mysql--convert-columns mysql-cols)))
    (should (= (length converted) 5))
    (should (equal (plist-get (nth 0 converted) :name) "id"))
    (should (eq (plist-get (nth 0 converted) :type-category) 'numeric))
    (should (equal (plist-get (nth 1 converted) :name) "data"))
    (should (eq (plist-get (nth 1 converted) :type-category) 'json))
    (should (equal (plist-get (nth 2 converted) :name) "blob_bin"))
    (should (eq (plist-get (nth 2 converted) :type-category) 'blob))
    (should (equal (plist-member (nth 3 converted) :source-column) '(:source-column nil)))
    (should (eq (plist-get (nth 3 converted) :type-category) 'text))
    (should (equal (plist-get (nth 4 converted) :name) "created"))
    (should (eq (plist-get (nth 4 converted) :type-category) 'datetime))))

;;;; Unit tests — PostgreSQL type category mapping

(ert-deftest clutch-db-test-pg-type-categories ()
  "Test PostgreSQL OID to category mapping."
  (require 'clutch-db-pg)
  (dolist (case `((,clutch-db-test--pg-oid-int4 numeric)
                  (,clutch-db-test--pg-oid-int8 numeric)
                  (,clutch-db-test--pg-oid-float8 numeric)
                  (,clutch-db-test--pg-oid-numeric numeric)
                  (,clutch-db-test--pg-oid-date date)
                  (,clutch-db-test--pg-oid-time time)
                  (,clutch-db-test--pg-oid-timestamp datetime)
                  (,clutch-db-test--pg-oid-timestamptz datetime)
                  (,clutch-db-test--pg-oid-bytea blob)
                  (,clutch-db-test--pg-oid-json json)
                  (,clutch-db-test--pg-oid-jsonb json)
                  (,clutch-db-pg--oid-bool text)
                  (999999 text)))
    (pcase-let ((`(,oid ,expected) case))
      (should (eq (clutch-db-pg--type-category oid) expected)))))

(ert-deftest clutch-db-test-pg-convert-columns ()
  "PostgreSQL column conversion should preserve names, categories and types."
  (require 'clutch-db-pg)
  (let* ((pg-cols `((:name "id" :type-oid 23)
                    (:name "data" :type-oid 3802)
                    (:name "created" :type-oid 1114)
                    (:name "precision" :type-oid ,clutch-db-test--pg-oid-int4-array)))
         (converted (clutch-db-pg--result-columns
                     (clutch-db-test--make-pg-connection) pg-cols)))
    (should (= (length converted) 4))
    (cl-loop for column in converted
             for (name category) in '(("id" numeric) ("data" json)
                                      ("created" datetime))
             do (ert-info (name)
                  (should (equal (plist-get column :name) name))
                  (should (eq (plist-get column :type-category) category))))
    (should (equal (plist-get (nth 3 converted) :name) "precision"))
    (should (equal (plist-get (nth 3 converted) :backend-type) "_int4"))))

(ert-deftest clutch-db-test-pg-array-params-use-postgresql-literals ()
  "PostgreSQL array params should render and execute as array literals."
  (require 'clutch-db-pg)
  (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
         (param (clutch-db-typed-param "[0,1,2]" "_int4")))
    (should (equal
             (clutch-db-value-to-literal
              conn (clutch-db-typed-param :false "bool"))
             "false"))
    (should (string-match-p
             (regexp-quote "{0,1,2}")
             (clutch-db-value-to-literal conn param)))
    (should (equal (clutch-db-pg--typed-arguments (list param))
                   (list (cons [0 1 2] "_int4"))))
    (should (equal (clutch-db-pg--typed-arguments
                    (list (clutch-db-typed-param [0 1 2] "_int4")))
                   (list (cons [0 1 2] "_int4"))))
    (should
     (equal
      (clutch-db-pg--typed-arguments
       (list (clutch-db-typed-param
              "[[true,false,null],[false,true,null]]" "_bool")))
      (list (cons (vector (vector t nil pgsql-null)
                          (vector nil t pgsql-null))
                  "_bool"))))
    (should (equal (clutch-db-pg--typed-arguments
                    (list (clutch-db-typed-param "[0:2]={1,2,3}" "_int4")))
                   (list (cons "[0:2]={1,2,3}" "_int4"))))))

(ert-deftest clutch-db-test-pg-timestamptz-params-carry-the-local-offset ()
  "A timestamptz param without an offset should carry Emacs's offset then.
Clutch shows a timestamptz in Emacs's local time, and PostgreSQL would read
text without an offset in its session time zone.  The preview should show
the text that is sent."
  (require 'clutch-db-pg)
  (clutch-db-test--with-time-zone "America/New_York"
    (let ((conn (clutch-db-test--make-pg-connection :database "test")))
      (pcase-dolist (`(,value ,sent)
                     '(("2026-01-15 12:00:00" "2026-01-15 12:00:00-05:00")
                       ("2026-07-15 12:00" "2026-07-15 12:00-04:00")
                       ((:year 2026 :month 7 :day 15
                         :hours 12 :minutes 0 :seconds 0)
                        "2026-07-15 12:00:00-04:00")
                       ("2026-07-15 12:00:00+00" "2026-07-15 12:00:00+00")
                       ("infinity" "infinity")))
        (let ((param (clutch-db-typed-param value "timestamptz")))
          (should (equal (clutch-db-pg--typed-arguments (list param))
                         (list (cons sent "timestamptz"))))
          (should (equal (clutch-db-value-to-literal conn param)
                         (format "'%s'" sent)))))
      (should (equal (clutch-db-pg--typed-arguments
                      (list (clutch-db-typed-param "2026-01-15 12:00:00"
                                                   "timestamp")))
                     (list (cons "2026-01-15 12:00:00" "timestamp")))))))

(ert-deftest clutch-db-test-pg-execute-params-uses-public-value-contract ()
  "PostgreSQL parameter execution should use pgsql.el's typed public API."
  (require 'clutch-db-pg)
  (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
         (client (clutch-db-pg--connection-client conn))
         captured-sql
         captured-arguments)
    (clutch-db-test--with-pgsql-results
      (cl-letf (((symbol-function 'pgsql-exec-params)
                 (lambda (actual-client sql typed-arguments)
                   (should (eq actual-client client))
                   (setq captured-sql sql
                         captured-arguments typed-arguments)
                   (clutch-db-test--make-pg-result
                    :rows '(("ok"))
                    :affected-rows 1))))
        (let ((result
               (clutch-db-execute-params
                conn
                "SELECT ?, ?, ?, ?, ?, ?, ?"
                (list (clutch-db-typed-param nil "text")
                      (clutch-db-typed-param :false "bool")
                      (clutch-db-typed-param
                       "[true,false,null]" "_bool")
                      (clutch-db-typed-param [1 2 3] "_int4")
                      (clutch-db-typed-param
                       '(:year 2026 :month 7 :day 17) "date")
                      (clutch-db-typed-param
                       '(:year 2026 :month 7 :day 17
                         :hours 9 :minutes 8 :seconds 7)
                       "timestamp")
                      (clutch-db-typed-param
                       "[0:2]={1,2,3}" "_int4")))))
          (should (equal captured-sql
                         "SELECT $1, $2, $3, $4, $5, $6, $7"))
          (should
           (equal captured-arguments
                  (list (cons pgsql-null "text")
                        (cons nil "bool")
                        (cons (vector t nil pgsql-null) "_bool")
                        (cons [1 2 3] "_int4")
                        (cons "2026-07-17" "date")
                        (cons "2026-07-17 09:08:07" "timestamp")
                        (cons "[0:2]={1,2,3}" "_int4"))))
          (should (equal (clutch-db-result-rows result) '(("ok"))))
          (should (= (clutch-db-result-affected-rows result) 1)))))))

(ert-deftest clutch-db-test-pg-column-details-read-only-means-always ()
  "Only a column the server computes refuses UPDATE; a serial or BY DEFAULT one takes it."
  (require 'clutch-db-pg)
  (cl-flet ((detail (default generated)
              (clutch-db-pg--column-details-row
               (list "c" "integer" "int4" "NO" nil nil nil default generated nil)
               nil nil)))
    (dolist (case '(("ALWAYS" nil t t) ("YES" nil t nil)
                    ("NO" "nextval('s'::regclass)" t nil) ("NO" nil nil nil)))
      (pcase-let ((`(,generated ,default ,generated-p ,read-only-p) case))
        (let ((detail (detail default generated)))
          (should (eq (and (plist-get detail :generated) t) generated-p))
          (should (eq (plist-get detail :read-only) read-only-p)))))))

(ert-deftest clutch-db-test-pg-column-details-keep-array-display-type ()
  "PostgreSQL column details should keep display type while saving backend type."
  (require 'clutch-db-pg)
  (let ((detail (clutch-db-pg--column-details-row
                 '("precision" "ARRAY" "_int4" "YES" nil nil nil nil "NO" nil)
                 nil nil)))
    (should (equal (plist-get detail :type) "ARRAY"))
    (should (equal (plist-get detail :backend-type) "_int4"))))

;;;; XTDB

(ert-deftest clutch-db-test-xtdb-column-details-map-xtdb-types ()
  "XTDB columns should carry the PostgreSQL types that its parameters take.
_id is the key, any other column may be left out, system columns are
generated, and a type with no single PostgreSQL type keeps its XTDB name.
A union of number types takes the types of its members, one of which each
value is sent as, and the :null a union gains with a NULL adds none."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-pg--make-xtdb-connection
                 :client (clutch-db-test--make-pg-client))))
      (cl-letf (((symbol-function 'pgsql-escape-literal)
                 (lambda (value) (format "'%s'" value)))
                ((symbol-function 'clutch-db-pg--exec)
                 (lambda (_conn _sql)
                   (clutch-db-test--make-pg-result
                    :rows '(("_id" ":utf8")
                            ("_valid_from" ":instant")
                            ("age" ":i64")
                            ("born" "[:? :date :day]")
                            ("seen" "[:union [:? :timestamp-tz :micro \"+08:00\"] [:timestamp-tz :micro \"Z\"]]")
                            ("mixed" "[:union [:? :i32] :i16]")
                            ("score" "[:union :i64 :f64 [:? :null]]")
                            ("label" "[:union :i64 :utf8]")
                            ("tags" "[:? [:list :utf8]]"))))))
        (let ((details (clutch-db-column-details conn "people")))
          (cl-flet ((get (name key)
                      (plist-get (cl-find name details
                                          :key (lambda (detail)
                                                 (plist-get detail :name))
                                          :test #'equal)
                                 key)))
            (should (equal (get "_id" :backend-type) "text"))
            (should (get "_id" :primary-key))
            (should-not (get "_id" :nullable))
            (should (get "_valid_from" :generated))
            (should (get "_valid_from" :read-only))
            (should-not (get "age" :read-only))
            (should (equal (get "age" :type) "bigint"))
            (should (equal (get "age" :backend-type) "int8"))
            (should (get "age" :nullable))
            (should (equal (get "born" :backend-type) "date"))
            (should (equal (get "seen" :backend-type) "timestamptz"))
            (should (equal (get "mixed" :type) "[:union [:? :i32] :i16]"))
            (should (equal (get "mixed" :backend-type) '("int4" "int2")))
            (should (equal (get "score" :backend-type) '("int8" "float8")))
            (should-not (get "label" :backend-type))
            (should (equal (get "tags" :type) "[:? [:list :utf8]]"))
            (should-not (get "tags" :backend-type))))))))

(ert-deftest clutch-db-test-xtdb-connects-through-the-postgresql-adapter ()
  "The xtdb backend should open a pgsql.el connection keyed as XTDB.
A :schema or :search-path, which XTDB cannot switch to, should be refused
before connecting."
  (require 'clutch-db-pg)
  (should (eq (plist-get (clutch-backend-feature 'xtdb) :sql-product)
              'postgres))
  (let ((connects 0))
    (cl-letf (((symbol-function 'pgsql-connect)
               (lambda (&rest args)
                 (cl-incf connects)
                 (clutch-db-test--make-pg-client
                  :host (plist-get args :host)
                  :database (plist-get args :database)))))
      (should-error (clutch-db-pg-xtdb-connect '(:host "xt" :schema "public"))
                    :type 'user-error)
      (should-error (clutch-db-pg-xtdb-connect
                     '(:host "xt" :search-path "public"))
                    :type 'user-error)
      (should (= connects 0))
      (let ((conn (clutch-db-pg-xtdb-connect '(:host "xt" :database "xtdb"))))
        (should (clutch-db-pg--xtdb-connection-p conn))
        (should (eq (clutch-db-backend-key conn) 'xtdb))
        (should (equal (clutch-db-primary-key-columns conn "people")
                       '("_id")))))))

(ert-deftest clutch-db-test-xtdb-result-json-columns-carry-no-type ()
  "XTDB reports a column with no PostgreSQL type, such as a time, as json.
Such a result column should carry no type, so a staged value takes the
type of the column details; on PostgreSQL a json column stays json."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((pg-result (clutch-db-test--make-pg-result
                      :columns
                      `((:name "age" :type-oid ,clutch-db-test--pg-oid-int8)
                        (:name "starts" :type-oid ,clutch-db-test--pg-oid-json)))))
      (cl-flet ((columns (conn)
                  (clutch-db-result-columns
                   (clutch-db-pg--wrap-result conn pg-result))))
        (let ((xtdb (columns (clutch-db-pg--make-xtdb-connection
                              :client (clutch-db-test--make-pg-client))))
              (pg (columns (clutch-db-test--make-pg-connection))))
          (should (equal (plist-get (car xtdb) :backend-type) "int8"))
          (should (equal (cadr xtdb) '(:name "starts")))
          (should (equal (plist-get (cadr pg) :backend-type) "json"))
          (should (eq (plist-get (cadr pg) :type-category) 'json)))))))

(ert-deftest clutch-db-test-xtdb-staged-dml-leaves-affected-rows-unknown ()
  "XTDB reports zero rows for any DML, so the count should be unknown.
A PostgreSQL connection keeps the reported count."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (cl-letf (((symbol-function 'pgsql-exec-params)
               (lambda (&rest _)
                 (clutch-db-test--make-pg-result :command-tag "UPDATE 0"
                                                 :affected-rows 0))))
      (let ((params (list (clutch-db-typed-param "Ann" "text")
                          (clutch-db-typed-param "p1" "text")))
            (sql "UPDATE people SET name = ? WHERE _id = ?"))
        (should-not
         (clutch-db-result-affected-rows
          (clutch-db-execute-params
           (clutch-db-pg--make-xtdb-connection
            :client (clutch-db-test--make-pg-client))
           sql params)))
        (should
         (eql (clutch-db-result-affected-rows
               (clutch-db-execute-params
                (clutch-db-test--make-pg-connection) sql params))
              0))))))

(ert-deftest clutch-db-test-xtdb-number-union-values-take-a-member-type ()
  "A value for a column of several number types should take one that holds it.
An integer takes an integer type whose range holds it, and otherwise a
number takes the decimal type, which keeps every digit, before a float; a
value that is no number takes none."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (let ((cases '(("7" ("int8" "float8") "int8")
                   (" 3.5 " ("int8" "float8") "float8")
                   (2 ("int8" "float8") "int8")
                   (nil ("int8" "float8") "int8")
                   ("x" ("int8" "float8") nil)
                   ("99999999999999999999" ("int8" "float8") "float8")
                   ("32768" ("int2" "float4") "float4")
                   ("40000" ("int2" "int8") "int8")
                   ("7" ("float8" "numeric") "numeric")
                   ("0.12345678901234567890123456789" ("numeric" "float8")
                    "numeric")))
          sent)
      (cl-letf (((symbol-function 'pgsql-exec-params)
                 (lambda (_client _sql arguments)
                   (setq sent arguments)
                   (clutch-db-test--make-pg-result :command-tag "UPDATE 0"
                                                   :affected-rows 0))))
        (clutch-db-execute-params
         (clutch-db-pg--make-xtdb-connection
          :client (clutch-db-test--make-pg-client))
         (format "UPDATE t SET %s WHERE _id = ?"
                 (mapconcat (lambda (_case) "n = ?") cases ", "))
         (append (mapcar (lambda (case)
                           (clutch-db-typed-param (nth 0 case) (nth 1 case)))
                         cases)
                 (list (clutch-db-typed-param "p1" "text"))))
        (should (equal (mapcar #'cdr sent)
                       (append (mapcar (lambda (case) (nth 2 case)) cases)
                               '("text"))))))))

(ert-deftest clutch-db-test-xtdb-refuses-staged-changes-in-manual-mode ()
  "Staged changes should need Auto mode on XTDB, which has no savepoints."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-pg--make-xtdb-connection
               :client (clutch-db-test--make-pg-client)
               :manual-commit t))
        called)
    (should-error (clutch-db-call-with-atomic-batch conn (lambda () (setq called t)))
                  :type 'user-error)
    (should-not called)))

(ert-deftest clutch-db-test-xtdb-manual-mode-begins-only-to-write ()
  "XTDB in Manual mode should open a transaction only before SQL that writes.
XTDB cannot mix queries and DML in a transaction and took one opened
before a SELECT as read-only, so the next INSERT failed.  An ASSERT opens
one too, since it guards the writes after it.  Background metadata waits
while any transaction is open, as a catalog query would fail it."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (let* ((client (clutch-db-test--make-pg-client))
           (conn (clutch-db-pg--make-xtdb-connection :client client :manual-commit t))
           sent)
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (push sql sent)
                   (clutch-db-test--make-pg-result)))
                ((symbol-function 'pgsql-busy-p) #'ignore))
        (pcase-dolist (`(,sql ,begins)
                       '(("SELECT * FROM t" nil)
                         ("BEGIN READ ONLY" nil)
                         ("ASSERT 1 = 1" t)
                         ("INSERT INTO t (_id) VALUES (1)" t)
                         ("ERASE FROM t WHERE _id = 1" t)))
          (ert-info (sql)
            (setq sent nil)
            (clutch-db-pg--ensure-foreground-transaction conn sql)
            (should (equal sent (and begins '("BEGIN READ WRITE"))))))
        (should-not (clutch-db-busy-p conn))
        (setf (plist-get client :transaction-status) 'in-transaction)
        (setq sent nil)
        (clutch-db-pg--ensure-foreground-transaction conn "INSERT INTO t (_id) VALUES (2)")
        (should-not sent)
        (should (clutch-db-busy-p conn))))))

(ert-deftest clutch-db-test-xtdb-lists-no-objects-or-schemas ()
  "XTDB has no objects but tables and no schema to switch to.
Listing them should send no catalog query."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-pg--make-xtdb-connection
               :client (clutch-db-test--make-pg-client))))
    (cl-letf (((symbol-function 'clutch-db-pg--exec)
               (lambda (_conn sql) (error "Unexpected query: %s" sql))))
      (dolist (category '(indexes sequences procedures functions triggers))
        (should-not (clutch-db-list-objects conn category)))
      (should-not (clutch-db-list-schemas conn)))))

(ert-deftest clutch-db-test-pg-metadata-normalizes-null-sentinels ()
  "PostgreSQL metadata should not expose pgsql.el's SQL NULL sentinel."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (cl-flet ((metadata-row (&rest values)
                (car (clutch-db-pg--metadata-rows
                      (clutch-db-test--make-pg-result :rows (list values))))))
      (let ((detail
             (clutch-db-pg--column-details-row
              (metadata-row "id" "integer" "int4" "NO"
                            pgsql-null pgsql-null pgsql-null pgsql-null
                            "NO" pgsql-null)
              '("id") nil)))
        (should (equal (plist-get detail :type) "integer"))
        (should (eq (plist-get detail :primary-key) t))
        (should-not (plist-get detail :default))
        (should-not (plist-get detail :generated))
        (should-not (plist-get detail :comment)))
      (cl-letf (((symbol-function 'pgsql-escape-identifier)
                 (lambda (name) (format "\"%s\"" name))))
        (should
         (equal (clutch-db-pg--format-column-ddl
                 (metadata-row "id" "integer" pgsql-null "NO"))
                "    \"id\" integer NOT NULL"))
        (should
         (equal (clutch-db-pg--format-column-ddl
                 '("name" "character varying(20)" "'guest'::text" "YES"))
                "    \"name\" character varying(20) DEFAULT 'guest'::text"))))))

(ert-deftest clutch-db-test-pg-wrap-result-normalizes-public-value-model ()
  "PostgreSQL results should normalize pgsql.el values for Clutch."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let* ((conn (clutch-db-test--make-pg-connection :database "test"))
           (timestamptz (encode-time 45 30 8 7 4 2026))
           (pg-result (clutch-db-test--make-pg-result
                       :columns
                       `((:name "due_on" :type-oid ,clutch-db-test--pg-oid-date)
                         (:name "starts_at" :type-oid ,clutch-db-test--pg-oid-time)
                         (:name "opened_at" :type-oid ,clutch-db-test--pg-oid-timestamp)
                         (:name "shipped_at" :type-oid ,clutch-db-test--pg-oid-timestamptz)
                         (:name "missing" :type-oid ,clutch-db-test--pg-oid-int4)
                         (:name "enabled" :type-oid 16)
                         (:name "flags" :type-oid 1000)
                         (:name "shipments" :type-oid 1185))
                       :rows
                       `(("2024-06-01" "09:10:11.250"
                          "2024-01-15 13:45:30.125" ,timestamptz
                          ,pgsql-null nil
                          [,pgsql-null nil t]
                          ;; pgsql.el decodes timestamptz as (TICKS . HZ) with
                          ;; a fraction, an integer without, text otherwise.
                          [,(time-convert (time-add timestamptz 0.25) 1000000)
                           ,(time-convert timestamptz 'integer)
                           "infinity" ,pgsql-null])))))
      (let* ((result (clutch-db-pg--wrap-result conn pg-result))
             (row (car (clutch-db-result-rows result))))
        (should (equal (nth 0 row)
                       '(:year 2024 :month 6 :day 1)))
        (should (equal (nth 1 row)
                       '(:hours 9 :minutes 10 :seconds 11.25 :negative nil)))
        (should (equal (nth 2 row)
                       '(:year 2024 :month 1 :day 15
                         :hours 13 :minutes 45 :seconds 30.125)))
        (should (equal (nth 3 row)
                       '(:year 2026 :month 4 :day 7
                         :hours 8 :minutes 30 :seconds 45)))
        (should-not (nth 4 row))
        (should (eq (nth 5 row) :false))
        (should (equal (nth 6 row) [nil :false t]))
        (should (equal (nth 7 row)
                       ["2026-04-07 08:30:45.25" "2026-04-07 08:30:45"
                        "infinity" nil]))
        (should (equal (clutch--format-value (nth 7 row))
                       (concat "[\"2026-04-07 08:30:45.25\","
                               "\"2026-04-07 08:30:45\",\"infinity\",null]")))))))

;;;; Unit tests — SQL building (paged queries)

(ert-deftest clutch-db-test-build-paged-sql-limit-offset ()
  "MySQL and PostgreSQL share LIMIT/OFFSET paging, quoted per dialect."
  :tags '(:smoke)
  (require 'clutch-db-mysql)
  (require 'mysql)
  (require 'clutch-db-pg)
  (let ((mysql-conn (make-mysql-conn :host "localhost"))
        (pg-conn (clutch-db-test--make-pg-connection :host "localhost")))
    (dolist (case
             `(("mysql basic pagination" ,mysql-conn "SELECT * FROM t" 0 10
                nil nil ("LIMIT 10" "OFFSET 0") nil)
               ("mysql page 2" ,mysql-conn "SELECT * FROM t" 1 10 nil nil
                ("OFFSET 10") nil)
               ("mysql explicit offset" ,mysql-conn "SELECT * FROM t" 9 10
                nil 70 ("LIMIT 10" "OFFSET 70") nil)
               ("mysql with order" ,mysql-conn "SELECT * FROM t" 0 10
                ("name" . "ASC") nil ("ORDER BY" "ASC") nil)
               ("mysql replaces existing order by" ,mysql-conn
                "SELECT * FROM t ORDER BY created_at DESC" 0 10
                ("name" . "ASC") nil ("ORDER BY `name` ASC")
                ("ORDER BY created_at DESC.*ORDER BY"))
               ("mysql already has limit" ,mysql-conn
                "SELECT * FROM t LIMIT 5" 0 10 nil nil
                ("\\`SELECT \\* FROM t LIMIT 5\\'") nil)
               ("mysql nested limit" ,mysql-conn
                "SELECT * FROM (SELECT * FROM t LIMIT 1) AS sub" 0 10 nil nil
                ("FROM (SELECT \\* FROM t LIMIT 1) AS sub"
                 "LIMIT 10 OFFSET 0\\'")
                nil)
               ("pg basic pagination" ,pg-conn "SELECT * FROM t" 0 10 nil nil
                ("LIMIT 10" "OFFSET 0") nil)
               ("pg page 3 size 25" ,pg-conn "SELECT * FROM t" 2 25 nil nil
                ("LIMIT 25" "OFFSET 50") nil)
               ("pg explicit offset" ,pg-conn "SELECT * FROM t" 9 10 nil 70
                ("LIMIT 10" "OFFSET 70") nil)
               ("pg with descending order" ,pg-conn "SELECT * FROM t" 0 10
                ("id" . "DESC") nil ("ORDER BY" "DESC") nil)
               ("pg replaces existing order by" ,pg-conn
                "SELECT * FROM t ORDER BY created_at DESC" 0 10
                ("id" . "ASC") nil ("ORDER BY \"id\" ASC")
                ("ORDER BY created_at DESC.*ORDER BY"))
               ("pg trailing semicolon" ,pg-conn "SELECT * FROM t;" 0 10
                nil nil ("LIMIT 10") (";\\s*LIMIT"))
               ("pg nested limit" ,pg-conn
                "SELECT * FROM (SELECT * FROM t LIMIT 1) AS sub" 0 10 nil nil
                ("FROM (SELECT \\* FROM t LIMIT 1) AS sub"
                 "LIMIT 10 OFFSET 0\\'")
                nil)))
      (pcase-let ((`(,label ,conn ,input-sql ,page ,page-size ,order-by
                     ,offset ,matches ,not-matches)
                   case))
        (ert-info ((format "case: %s" label))
          (let ((sql (clutch-db-build-paged-sql conn input-sql page page-size
                                                 order-by offset)))
            (dolist (pattern matches)
              (should (string-match-p pattern sql)))
            (dolist (pattern not-matches)
              (should-not (string-match-p pattern sql)))))))))

(ert-deftest clutch-db-test-jdbc-build-paged-sql-dialects ()
  "JDBC pagination should follow dialect-specific offset syntax."
  (dolist (case
           (append
            '(("sqlserver explicit offset" (:driver sqlserver) "SELECT * FROM t"
               9 10 70 ("OFFSET 70 ROWS" "FETCH NEXT 10 ROWS ONLY") nil)
              ("oracle explicit offset" (:driver oracle) "SELECT * FROM t"
               9 10 70 ("ROWNUM <= 80" "rn > 70") nil)
              ("oracle CTE with q-quote" (:driver oracle)
               "WITH c AS (SELECT q'[don't ) SELECT]' AS s FROM dual) SELECT * FROM c"
               0 10 nil
               ("\\`SELECT \\* FROM (WITH c AS (SELECT q'\\[don't ) SELECT\\]' AS s FROM dual) SELECT \\* FROM c) WHERE ROWNUM <= 10\\'")
               nil)
              ("sqlserver preserves ORDER BY" (:driver sqlserver)
               "SELECT * FROM t ORDER BY created_at DESC" 0 10 nil
               ("ORDER BY created_at DESC"
                "OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY\\'")
               ("ORDER BY created_at DESC.*ORDER BY"))
              ("duckdb limit offset" (:url "jdbc:duckdb:/tmp/test.duckdb")
               "SELECT * FROM t ORDER BY created_at DESC" 0 10 nil
               ("ORDER BY created_at DESC LIMIT 10 OFFSET 0\\'")
               ("FETCH NEXT")))
            (mapcar
             (lambda (params)
               (list (format "limit offset %S" params) params
                     "SELECT * FROM t ORDER BY created_at DESC" 0 10 nil
                     '("ORDER BY created_at DESC LIMIT 10 OFFSET 0\\'")
                     '("FETCH NEXT")))
             '((:driver redshift)
               (:driver clickhouse)
               (:url "jdbc:redshift://cluster.example.com:5439/analytics")
               (:url "jdbc:clickhouse://ch.example.com:8123/default")))))
    (pcase-let ((`(,label ,params ,input-sql ,page ,page-size ,offset
                          ,matches ,not-matches)
                 case))
      (ert-info ((format "case: %s" label))
        (let* ((conn (make-clutch-jdbc-conn :params params))
             (sql (clutch-db-build-paged-sql
                   conn
                   input-sql
                   page
                   page-size
                   nil
                   offset)))
        (dolist (pattern matches)
          (should (string-match-p pattern sql)))
        (dolist (pattern not-matches)
          (should-not (string-match-p pattern sql)))))))
  (let ((oracle (make-clutch-jdbc-conn :params '(:driver oracle)))
        (sqlserver (make-clutch-jdbc-conn :params '(:driver sqlserver))))
    (should (clutch-db-paged-sql-requires-unique-labels-p oracle))
    (should-not (clutch-db-paged-sql-requires-unique-labels-p sqlserver))
    (should-not (clutch-db-paged-sql-requires-unique-labels-p
                 (make-clutch-jdbc-conn :params '(:url "jdbc:duckdb:/tmp/test.duckdb"))))
    (should (clutch-db-paged-sql-ambiguous-column-error-p
             oracle '(clutch-db-error "ORA-00918: column ambiguously defined")))
    (should (clutch-db-paged-sql-ambiguous-column-error-p
             oracle '(clutch-db-error "failed" (:diag (:vendor-code 918)))))
    (should-not (clutch-db-paged-sql-ambiguous-column-error-p
                 oracle '(clutch-db-error "ORA-00942: table or view does not exist")))
    (should-not (clutch-db-paged-sql-ambiguous-column-error-p
                 sqlserver '(clutch-db-error "ORA-00918: column ambiguously defined")))
    (should (equal (clutch-db-build-count-sql
                    oracle
                    "WITH c AS (SELECT q'[don't ) SELECT]' AS s FROM dual) SELECT * FROM c")
                   "WITH c AS (SELECT q'[don't ) SELECT]' AS s FROM dual) SELECT COUNT(*) FROM (SELECT * FROM c) clutch_count"))
    (should (equal (clutch-db-build-count-sql
                    oracle
                    "SELECT q'[don't ORDER BY data]' AS txt FROM dual")
                   "SELECT COUNT(*) FROM (SELECT q'[don't ORDER BY data]' AS txt FROM dual) clutch_count"))
    (should (equal (clutch-db-build-count-sql
                    oracle
                    "SELECT q'[don't ORDER BY data]' AS txt FROM dual ORDER BY 1")
                   "SELECT COUNT(*) FROM (SELECT q'[don't ORDER BY data]' AS txt FROM dual) clutch_count"))
    (should (equal (clutch-db-apply-where
                    oracle
                    "SELECT q'[don't ORDER BY data]' AS txt FROM dual"
                    "TXT IS NOT NULL")
                   "SELECT * FROM (SELECT q'[don't ORDER BY data]' AS txt FROM dual) clutch_filter WHERE TXT IS NOT NULL"))
    (should (equal (clutch-db-build-paged-sql
                    oracle
                    "SELECT q'[don't ORDER BY data]' AS txt FROM dual"
                    0 10 '("TXT" . "ASC"))
                   "SELECT * FROM (SELECT q'[don't ORDER BY data]' AS txt FROM dual ORDER BY \"TXT\" ASC) WHERE ROWNUM <= 10"))
    (should (equal (clutch-db-build-paged-sql
                    oracle
                    "SELECT q'[don't LIMIT 1]' AS txt FROM dual"
                    0 10)
                   "SELECT * FROM (SELECT q'[don't LIMIT 1]' AS txt FROM dual) WHERE ROWNUM <= 10"))))

(ert-deftest clutch-db-test-jdbc-paged-sql-sees-a-multi-line-order-by-in-sql-mode ()
  "Paging from a SQL buffer must find an ORDER BY split across lines.
`sql-mode' gives newlines comment-end syntax, so the clause and the
trailing semicolon went unseen and SQL Server got a second ORDER BY."
  (with-temp-buffer
    (sql-mode)
    (should (equal (clutch-db-build-paged-sql
                    (make-clutch-jdbc-conn :params '(:driver sqlserver))
                    "SELECT * FROM t\nORDER\nBY id;\n" 0 10)
                   (concat "SELECT * FROM t\nORDER\nBY id"
                           " OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY")))))

(ert-deftest clutch-db-test-jdbc-paged-sql-closes-a-trailing-comment ()
  "JDBC paging must not append its clauses inside a trailing comment.
Oracle's closing parenthesis and SQL Server's OFFSET/FETCH were commented
out, which broke the Oracle statement and left SQL Server unpaged."
  (dolist (case '((oracle ") WHERE ROWNUM <= 10")
                  (sqlserver "OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY")))
    (ert-info ((symbol-name (car case)))
      (should (string-search
               (cadr case)
               (clutch-db-sql-mask-literal-or-comment
                (clutch-db-build-paged-sql
                 (make-clutch-jdbc-conn :params (list :driver (car case)))
                 "SELECT * FROM t -- note" 0 10)))))))

(ert-deftest clutch-db-test-jdbc-source-table-scope-follows-dialect-rules ()
  "JDBC source tables should preserve scope and dialect identifier rules."
  (let ((conn (make-clutch-jdbc-conn :params '(:driver oracle))))
    (should (equal (clutch-db--source-table-name conn "users") "USERS"))
    (should (equal (clutch-db--source-table-name conn "APP.users") "USERS"))
    (should (equal (clutch-db--source-table-name conn "\"MixedCase\"")
                   "MixedCase"))
    (should (equal (clutch-db--source-table-name conn "APP.\"MixedCase\"")
                   "MixedCase"))
    (should (equal (clutch-db--source-table-schema conn "app.users")
                   "APP"))
    (should (equal (clutch-db--source-table-schema
                    conn "\"App\".\"MixedCase\"")
                   "App")))
  ;; Snowflake and DB2 fold unquoted names too, but their catalogs are
  ;; asked for names as written until that is verified against them.
  (dolist (driver '(snowflake db2))
    (let ((conn (make-clutch-jdbc-conn :params (list :driver driver))))
      (should (eq (clutch-db-identifier-case conn) 'upper))
      (should (equal (clutch-db--source-table-name conn "app.users") "users"))
      (should (equal (clutch-db--source-table-schema conn "app.users") "app"))))
  (let ((conn (make-clutch-jdbc-conn :params '(:driver sqlserver))))
    (should (equal (clutch-db--source-table-name
                    conn "analytics.dbo.orders")
                   "orders"))
    (should (equal (clutch-db--source-table-schema
                    conn "analytics.dbo.orders")
                   "dbo"))
    (should (equal (clutch-db--source-table-catalog
                    conn "analytics.dbo.orders")
                   "analytics"))
    (should (equal (clutch-db--source-table-catalog
                    conn "[Sales DB].[reporting].[Order.Items]")
                   "Sales DB"))
    (should (equal (clutch-db--source-table-schema
                    conn "[Sales DB].[reporting].[Order.Items]")
                   "reporting"))
    (should (equal (clutch-db--source-table-name
                    conn "[Sales DB].[reporting].[Order.Items]")
                   "Order.Items"))))

;;;; Unit tests — SQL escaping

(ert-deftest clutch-db-test-mysql-escape ()
  "Test MySQL identifier and literal escaping via generic interface."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (let ((conn (make-mysql-conn :host "localhost")))
    ;; Identifier escaping
    (should (equal (clutch-db-escape-identifier conn "table")
                   "`table`"))
    (should (equal (clutch-db-escape-identifier conn "my`table")
                   "`my``table`"))
    ;; Literal escaping
    (should (equal (clutch-db-escape-literal conn "hello")
                   "'hello'"))
    (should (equal (clutch-db-escape-literal conn "it's")
                   "'it\\'s'"))))

(ert-deftest clutch-db-test-pg-escape ()
  "Test PostgreSQL identifier and literal escaping via generic interface."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :host "localhost")))
    ;; Identifier escaping
    (should (equal (clutch-db-escape-identifier conn "table")
                   "\"table\""))
    (should (equal (clutch-db-escape-identifier conn "my\"table")
                   "\"my\"\"table\""))
    ;; Literal escaping
    (should (equal (clutch-db-escape-literal conn "hello")
                   "'hello'"))
    (should (equal (clutch-db-escape-literal conn "it's")
                   "'it''s'"))))

(ert-deftest clutch-db-test-jdbc-clickhouse-escape ()
  "ClickHouse JDBC should leave simple identifiers bare and backtick-escape others."
  (let ((conn (make-clutch-jdbc-conn :params '(:driver clickhouse))))
    (should (equal (clutch-db-escape-identifier conn "background_schedule_pool_log")
                   "background_schedule_pool_log"))
    (should (equal (clutch-db-escape-identifier conn "order-items")
                   "`order-items`"))
    (should (equal (clutch-db-escape-identifier conn "my`table")
                   "`my``table`"))))

;;;; Unit tests — metadata accessors

(ert-deftest clutch-db-test-mysql-object-warmup-uses-wire-async ()
  "Warmup sends asynchronously, queues when busy, and shares object mapping."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "testdb")))
    (cl-letf (((symbol-function 'mysql-query-async) nil))
      (should-not (clutch-db-list-objects-async
                   conn 'indexes (lambda (_) (ert-fail "Unsupported async API replied")))))
    (dolist (case '((indexes (("ix" "goods" 0)))
                    (procedures (("refresh" "PROCEDURE")))
                    (functions (("total" "FUNCTION")))
                    (triggers (("audit" "goods" "UPDATE" "AFTER")))
                    (sequences nil)))
      (pcase-let ((`(,category ,rows) case))
        (let (pending sent expected actual failure)
          (cl-letf (((symbol-function 'mysql-live-p) (lambda (_) t))
                    ((symbol-function 'mysql-query)
                     (lambda (_conn _sql) (make-mysql-result :rows rows)))
                    ((symbol-function 'mysql-busy-p) (lambda (_) nil))
                    ((symbol-function 'mysql-query-async)
                     (lambda (_conn sql callback) (setq sent sql pending callback)))
                    ((symbol-function 'run-with-idle-timer)
                     (lambda (&rest _) (ert-fail "Synchronous idle fallback"))))
            (setq expected (clutch-db-list-objects conn category))
            (should (clutch-db-list-objects-async
                     conn category (lambda (entries) (setq actual entries))
                     (lambda (error) (setq failure error))))
            (unless (eq category 'sequences)
              (should sent)
              (should-not actual)
              (funcall pending (make-mysql-result :rows rows) nil))
            (should (equal actual expected))
            (when pending
              (setq pending nil failure nil)
              (should (clutch-db-list-objects-async
                       conn category #'ignore (lambda (error) (setq failure error))))
              (funcall pending nil '(mysql-query-error "denied"))
              (should (string-match-p "denied" failure))
              (setq failure nil)
              (cl-letf (((symbol-function 'mysql-query-async)
                         (lambda (&rest _) (signal 'mysql-connection-error '("closed")))))
                (should (clutch-db-list-objects-async
                         conn category #'ignore (lambda (error) (setq failure error))))
                (should (string-match-p "closed" failure))))))))
    (let ((busy t) sent pending retry actual)
      (cl-letf (((symbol-function 'mysql-live-p) (lambda (_) t))
                ((symbol-function 'mysql-busy-p) (lambda (_) busy))
                ((symbol-function 'mysql-query-async)
                 (lambda (_conn sql callback) (setq sent sql pending callback)))
                ((symbol-function 'run-with-timer)
                 (lambda (_delay _repeat fn) (setq retry fn))))
        (should (clutch-db-list-objects-async
                 conn 'indexes (lambda (entries) (setq actual entries))))
        (should-not sent)
        (should retry)
        (setq busy nil)
        (funcall retry)
        (should sent)
        (funcall pending (make-mysql-result :rows '(("ix" "goods" 0))) nil)
        (should (equal (plist-get (car actual) :name) "ix"))))))

(ert-deftest clutch-db-test-mysql-metadata ()
  "Test MySQL metadata accessors."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (let ((conn (make-mysql-conn :host "example.com" :port 3307
                                :user "testuser" :database "testdb")))
    (should (equal (clutch-db-host conn) "example.com"))
    (should (= (clutch-db-port conn) 3307))
    (should (equal (clutch-db-user conn) "testuser"))
    (should (equal (clutch-db-database conn) "testdb"))
    (should (eq (clutch-db-backend-key conn) 'mysql))
    (should (equal (clutch-db-display-name conn) "MySQL"))))

(ert-deftest clutch-db-test-mysql-symbol-help-parses-help-result ()
  "MySQL HELP should parse descriptions and escape its lookup argument."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (pcase-dolist
      (`(,symbol ,rows ,expected-sql ,expected)
       `(("abs"
          (("ABS"
            "Syntax:\n\nABS(X)\n\nReturns absolute value.\nURL: https://example.invalid"
            ""))
          "HELP 'ABS'" (:sig "ABS(X)" :desc "Returns absolute value."))
         ("x' UNION SELECT 1 -- " nil
          ,(concat "HELP " (mysql-escape-literal "X' UNION SELECT 1 -- ")) nil)))
    (ert-info (symbol)
      (let ((conn (make-mysql-conn :host "localhost"))
            (result (make-mysql-result :rows rows))
            reply (doc 'pending))
        (when expected
          (cl-letf (((symbol-function 'mysql-query) (lambda (_conn _sql) result)))
            (should (equal (clutch-db-symbol-help conn symbol) expected))))
        (cl-letf (((symbol-function 'mysql-query-async)
                   (lambda (_conn sql callback)
                     (should (equal sql expected-sql))
                     (setq reply callback))))
          (should (clutch-db-symbol-help-async conn symbol
                                               (lambda (value err)
                                                 (should-not err)
                                                 (setq doc value))))
          (funcall reply result nil)
          (should (equal doc expected)))))))

(ert-deftest clutch-db-test-mysql-list-table-entries-carries-comments ()
  "MySQL table discovery should return comments with table entries."
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "app"))
        captured-sql)
    (cl-letf (((symbol-function 'mysql-query)
               (lambda (_conn sql)
                 (setq captured-sql sql)
                 (make-mysql-result
                  :rows '(("orders" "BASE TABLE" "订单" "app")
                          ("audit_log" "BASE TABLE" nil "app"))))))
      (should
       (equal (clutch-db-list-table-entries conn)
              '((:name "orders" :type "TABLE" :schema "app"
                 :source-schema "app" :comment "订单")
                (:name "audit_log" :type "TABLE" :schema "app"
                 :source-schema "app" :comment nil))))
      (should (string-match-p "TABLE_COMMENT" captured-sql)))))

(ert-deftest clutch-db-test-pg-metadata ()
  "Test PostgreSQL metadata accessors."
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :host "example.com" :port 5433
                                                   :user "pguser" :database "pgdb")))
    (clutch-db-test--with-pgsql-client
      (should (equal (clutch-db-host conn) "example.com"))
      (should (= (clutch-db-port conn) 5433))
      (should (equal (clutch-db-user conn) "pguser"))
      (should (equal (clutch-db-database conn) "pgdb"))
      (should (eq (clutch-db-backend-key conn) 'pg))
      (should (equal (clutch-db-display-name conn) "PostgreSQL")))))

(ert-deftest clutch-db-test-adapter-disconnect-errors-surface ()
  "Native and JDBC adapter disconnect failures should remain visible."
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (cl-letf (((symbol-function 'clutch-db-live-p) (lambda (_) t)))
    (dolist (case `((,(make-mysql-conn :host "localhost") mysql-disconnect mysql-error)
                    (,(clutch-db-test--make-pg-connection :host "localhost") pgsql-disconnect pgsql-error)
                    (,(make-clutch-db-sqlite-conn :handle 'sqlite-handle) sqlite-close sqlite-error)
                    (,(make-clutch-jdbc-conn :conn-id 7) clutch-jdbc--send wrong-type-argument)))
      (pcase-let ((`(,conn ,disconnect-function ,error-type) case))
        (cl-letf (((symbol-function disconnect-function)
                   (lambda (&rest _args) (signal error-type '("close failed")))))
          (should-error (clutch-db-disconnect conn) :type error-type))))))

(ert-deftest clutch-db-test-pg-primary-keys-use-compatible-int2vector-ordering ()
  "PostgreSQL primary keys should preserve compatible int2vector order."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "test"))
          sql)
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client actual-sql)
                   (setq sql actual-sql)
                   (clutch-db-test--make-pg-result
                    :rows '(("tenant_id") ("id"))))))
        (should (equal (clutch-db-primary-key-columns conn "orders")
                       '("tenant_id" "id")))
        (should (string-search
                 "generate_subscripts(i.indkey::smallint[], 1)" sql))
        (should (string-search "a.attnum = pk.key_array[pk.ord]" sql))
        (should (string-search "ORDER BY pk.ord" sql))
        (should-not (string-search "array_position" sql))))))

(ert-deftest clutch-db-test-pg-list-schemas-filters-system-schemas ()
  "PostgreSQL schema listing should omit built-in system schemas."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "test"))
          captured-sql)
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (setq captured-sql sql)
                   (clutch-db-test--make-pg-result
                    :rows '(("app") ("public"))))))
        (should (equal (clutch-db-list-schemas conn) '("app" "public")))
        (should (string-match-p "information_schema" captured-sql))
        (should (string-match-p "NOT LIKE 'pg" captured-sql))))))

(ert-deftest clutch-db-test-pg-list-table-entries-carries-comments ()
  "PostgreSQL table discovery should return comments with table entries."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "app"))
          captured-sql)
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (setq captured-sql sql)
                   (clutch-db-test--make-pg-result
                    :rows `(("orders" "TABLE" "订单" "public")
                            ("audit_log" "TABLE" ,pgsql-null "public"))))))
        (should
         (equal (clutch-db-list-table-entries conn)
                '((:name "orders" :type "TABLE" :schema "public"
                   :source-schema "public" :comment "订单")
                  (:name "audit_log" :type "TABLE" :schema "public"
                   :source-schema "public" :comment nil))))
        (should (string-match-p "obj_description" captured-sql))))))

(ert-deftest clutch-db-test-pg-list-tables-uses-current-schema ()
  "PostgreSQL table listing should be scoped to the active search_path schema."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "test"))
          captured-sql)
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (setq captured-sql sql)
                   (clutch-db-test--make-pg-result :rows '(("users"))))))
        (should (equal (clutch-db-list-tables conn) '("users")))
        (should (string-match-p "schemaname = current_schema()" captured-sql))
        (should-not (string-match-p "NOT IN" captured-sql))))))

(ert-deftest clutch-db-test-pg-current-schema-caches-result ()
  "PostgreSQL current schema lookup should cache the result on the connection."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "test"))
          (calls 0))
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client _sql)
                   (setq calls (1+ calls))
                   (clutch-db-test--make-pg-result :rows '(("public"))))))
        (should (equal (clutch-db-current-schema conn) "public"))
        (should (equal (clutch-db-current-schema conn) "public"))
        (should (= calls 1))))))

(ert-deftest clutch-db-test-transaction-open-p-reports-the-server ()
  "PostgreSQL and MySQL should report an open transaction as their server does.
PostgreSQL says so in every ReadyForQuery and MySQL in the status flags of
its OK and EOF packets; other backends cannot tell, and say so."
  (require 'clutch-db-pg)
  (require 'clutch-db-mysql)
  (clutch-db-test--with-pgsql-client
    (let ((conn (clutch-db-test--make-pg-connection)))
      (pcase-dolist (`(,status ,open)
                     '((idle nil) (in-transaction t) (failed-transaction t)))
        (setf (plist-get (clutch-db-pg--connection-client conn) :transaction-status)
              status)
        (should (eq (clutch-db-transaction-open-p conn) open)))))
  (should (eq (clutch-db-transaction-open-p (make-mysql-conn :status-flags #x0003))
              t))
  (should (eq (clutch-db-transaction-open-p (make-mysql-conn :status-flags #x0002))
              nil))
  (should (eq (clutch-db-transaction-open-p
               (make-clutch-jdbc-conn :conn-id 1 :params '(:driver oracle)))
              'unknown))
  (should (eq (clutch-db-transaction-open-p 'opaque-conn) 'unknown)))

(ert-deftest clutch-db-test-pg-resolution-context-follows-the-whole-path ()
  "PostgreSQL's resolution context should be the database and its effective path.
The current schema alone is s1 for both s1, s2 and s1, s3, which resolve
an unqualified name to different tables.  The path is asked once and
again after SQL that may change it, a rollback included."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (let ((conn (clutch-db-test--make-pg-connection
                 :database "app" :transaction-status 'idle))
          (path "{pg_catalog,s1,s2}")
          (asked 0))
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (cond
                    ((equal sql "SELECT current_schema(), current_schemas(true)")
                     (cl-incf asked)
                     (clutch-db-test--make-pg-result :rows `(("s1" ,path))))
                    ((string-match-p "TO s1, s3" sql)
                     (setq path "{pg_catalog,s1,s3}")
                     (clutch-db-test--make-pg-result :command-tag "SET"))
                    ((equal sql "ROLLBACK")
                     (setq path "{pg_catalog,s1,s2}")
                     (clutch-db-test--make-pg-result :command-tag "ROLLBACK"))
                    (t (clutch-db-test--make-pg-result))))))
        (should (equal (clutch-db-current-schema conn) "s1"))
        (should (equal (clutch-db-resolution-context conn)
                       '("app" "{pg_catalog,s1,s2}")))
        (should (equal (alist-get 'search-path (clutch-db-metadata-scope conn)) path))
        (should (= asked 1))
        (clutch-db-query conn "SET search_path TO s1, s3")
        (should (equal (clutch-db-resolution-context conn)
                       '("app" "{pg_catalog,s1,s3}")))
        (should (= asked 2))
        (ert-info ("a rollback that undoes the SET is asked about too")
          (clutch-db-query conn "ROLLBACK")
          (should (equal (clutch-db-resolution-context conn)
                         '("app" "{pg_catalog,s1,s2}")))
          (should (= asked 3)))))))

(ert-deftest clutch-db-test-resolution-context-defaults-to-database-and-schema ()
  "A backend's resolution context should default to its database and schema."
  (cl-letf (((symbol-function 'clutch-db-database) (lambda (_conn) "app"))
            ((symbol-function 'clutch-db-current-schema) (lambda (_conn) "sales")))
    (should (equal (clutch-db-resolution-context (list 'opaque-conn))
                   '("app" "sales")))))

(ert-deftest clutch-db-test-pg-null-schema-and-comment-stay-nil ()
  "PostgreSQL nullable metadata cells should cross the adapter as nil."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "test")))
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (cond
                    ((equal sql "SELECT current_schema(), current_schemas(true)")
                     (clutch-db-test--make-pg-result :rows `((,pgsql-null ["pg_catalog"]))))
                    ((string-match-p "SELECT obj_description" sql)
                     (clutch-db-test--make-pg-result
                      :rows `((,pgsql-null))))
                    (t (ert-fail (format "Unexpected SQL: %s" sql)))))))
        (should-not (clutch-db-current-schema conn))
        (should-not (clutch-db-table-comment conn "demo"))))))

(ert-deftest clutch-db-test-pg-set-current-schema-updates-search-path-cache ()
  "PostgreSQL schema switching should issue SET search_path and update cache."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (let ((conn (clutch-db-test--make-pg-connection :database "test"))
          executed-sql)
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (setq executed-sql sql)
                   (clutch-db-test--make-pg-result :rows '(("app" ["pg_catalog" "app"]))))))
        (should (equal (clutch-db-set-current-schema conn "app") "app"))
        (should (equal executed-sql "SET search_path TO \"app\""))
        (should (equal (clutch-db-current-schema conn) "app"))
        (should (equal (alist-get 'search-path (clutch-db-metadata-scope conn)) ["pg_catalog" "app"]))))))

(ert-deftest clutch-db-test-pg-connect-applies-schema-via-search-path ()
  "PostgreSQL connect should restore a requested schema via search_path."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (let (captured-args executed-sql)
      (cl-letf (((symbol-function 'pgsql-connect)
                 (lambda (&rest args)
                   (setq captured-args args)
                   (clutch-db-test--make-pg-client
                    :host "127.0.0.1" :port 54321
                    :user "system" :database "test")))
                ((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (setq executed-sql sql)
                   (clutch-db-test--make-pg-result :rows '(("app" ["pg_catalog" "app"]))))))
        (let ((conn (clutch-db-pg-connect
                     '(:host "127.0.0.1"
                       :port 54321
                       :database "test"
                       :user "system"
                       :password "123456"
                       :schema "app"))))
          (should (equal (plist-get captured-args :database) "test"))
          (should (equal (plist-get captured-args :user) "system"))
          (should-not (plist-member captured-args :schema))
          (should (equal executed-sql "SET search_path TO \"app\""))
          (should (equal (clutch-db-current-schema conn) "app")))))))

(ert-deftest clutch-db-test-pg-follows-a-typed-search-path ()
  "The adapter should ask the server again after SQL that may move its path.
It went on reporting the schema it cached first, so a console showed and
loaded that one after a typed SET search_path, and a reconnect set it again.
A quoted name, a comment or a rollback that undid the SET kept even a plain
SET from being followed.  XTDB has no search_path to switch."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "test"))
          (path "public")
          (status 'idle)
          (asked 0)
          (shown 0))
      (cl-flet ((server (sql)
                  (cond
                   ((equal sql "SELECT current_schema(), current_schemas(true)")
                    (cl-incf asked)
                    (clutch-db-test--make-pg-result
                     :rows `((,(if (equal path "nowhere")
                                   pgsql-null
                                 (car (split-string path ", "))) ,path))))
                   ((equal sql "SHOW search_path")
                    (cl-incf shown)
                    (clutch-db-test--make-pg-result :rows `((,path))))
                   (t
                    (cond
                     ((string-match-p "TO alt, public" sql)
                      (setq path "alt, public"))
                     ((string-match-p "TO nowhere" sql)
                      (setq path "nowhere"))
                     ((equal sql "BEGIN")
                      (setq status 'in-transaction))
                     ((string-match-p "\\`\\(?:RESET\\|ROLLBACK\\)" sql)
                      (setq path "public"
                            status 'idle)))
                    (clutch-db-test--make-pg-result)))))
        (cl-letf (((symbol-function 'pgsql-exec)
                   (lambda (_client sql) (server sql)))
                  ((symbol-function 'pgsql-exec-async)
                   (lambda (_client sql callback)
                     (funcall callback (server sql) nil)))
                  ((symbol-function 'pgsql-transaction-status)
                   (lambda (_client) status)))
          (should (equal (clutch-db-current-schema conn) "public"))
          (clutch-db-query conn "SET \"search_path\" TO alt, public -- note")
          (should (equal (clutch-db-current-schema conn) "alt"))
          (clutch-db-query conn "RESET /* back */ search_path")
          (should (equal (clutch-db-current-schema conn) "public"))
          (clutch-db-query-async conn "SET search_path TO alt, public" #'ignore)
          (should (equal (clutch-db-current-schema conn) "alt"))
          (should (equal (clutch-db-update-namespace-params conn '(:schema "public"))
                         '(:schema "public" :search-path "alt, public")))
          ;; Every buffer on the connection asks; the server is asked once.
          (clutch-db-update-namespace-params conn nil)
          (should (= shown 1))
          (clutch-db-query conn "SET search_path TO nowhere")
          (setq asked 0)
          (should-not (clutch-db-current-schema conn))
          (should-not (clutch-db-current-schema conn))
          (should (= asked 1))
          (clutch-db-query conn "BEGIN")
          (clutch-db-query conn "SET search_path TO alt, public")
          (clutch-db-rollback conn)
          (should (equal (clutch-db-current-schema conn) "public"))
          (dolist (sql '("-- go\nCOMMIT" "ROLLBACK TO SAVEPOINT s" "SET LOCAL x TO 1"
                         "PREPARE TRANSACTION 'p'"))
            (should (clutch-db-namespace-switch-p conn sql)))
          (dolist (sql '("SELECT 1" "SHOW search_path" "RELEASE SAVEPOINT s"))
            (should-not (clutch-db-namespace-switch-p conn sql)))
          (should-not (clutch-db-namespace-switch-p
                       (clutch-db-pg--make-xtdb-connection)
                       "SET search_path TO alt")))))))

(ert-deftest clutch-db-test-pg-reconnect-params-keep-out-an-uncommitted-path ()
  "PostgreSQL reconnect params should leave out a path its transaction can undo.
A path set inside a transaction went into them at once, so a connection
lost before the transaction ended came back on it, though the server had
rolled it back with the transaction.  A commit that chains the next
transaction keeps the path however it is written, as the server tags it
COMMIT, and PREPARE TRANSACTION keeps a plain SET."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let ((conn (clutch-db-test--make-pg-connection :database "test"))
          (path "public")
          (status 'idle)
          next)
      (cl-letf (((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (if (equal sql "SHOW search_path")
                       (clutch-db-test--make-pg-result :rows `((,path)))
                     ;; Running SQL leaves the server where the step says.
                     (pcase-let ((`(,tag ,status-after ,path-after) next))
                       (setq status status-after
                             path path-after)
                       (clutch-db-test--make-pg-result :command-tag tag)))))
                ((symbol-function 'pgsql-exec-async)
                 (lambda (client sql callback)
                   (funcall callback (pgsql-exec client sql) nil)))
                ((symbol-function 'pgsql-transaction-status)
                 (lambda (_client) status)))
        (cl-flet ((reconnect-path (sql tag status-after path-after &optional async)
                    ;; The server tags SQL with TAG and has STATUS-AFTER and
                    ;; PATH-AFTER once it ran.
                    (setq next (list tag status-after path-after))
                    (if async
                        (clutch-db-query-async conn sql #'ignore)
                      (clutch-db-query conn sql))
                    (plist-get (clutch-db-update-namespace-params
                                conn '(:search-path "before"))
                               :search-path)))
          (should (equal (reconnect-path "SET search_path TO alt"
                                         "SET" 'idle "alt")
                         "alt"))
          (should (equal (reconnect-path "SET search_path TO beta"
                                         "SET" 'in-transaction "beta")
                         "before"))
          (should (equal (reconnect-path "SET search_path TO beta"
                                         "SET" 'in-transaction "beta" t)
                         "before"))
          (should (equal (reconnect-path "SET LOCAL search_path TO gamma"
                                         "SET" 'in-transaction "gamma")
                         "before"))
          (should (equal (reconnect-path "ROLLBACK TO SAVEPOINT s"
                                         "ROLLBACK" 'in-transaction "beta")
                         "before"))
          (should (equal (reconnect-path "ROLLBACK AND CHAIN"
                                         "ROLLBACK" 'in-transaction "alt")
                         "before"))
          (should (equal (reconnect-path "SET search_path TO beta"
                                         "SET" 'in-transaction "beta")
                         "before"))
          (should (equal (reconnect-path "COMMIT AND CHAIN"
                                         "COMMIT" 'in-transaction "beta")
                         "beta"))
          (should (equal (reconnect-path
                          "COMMIT /* outer /* inner */ outer */ AND CHAIN -- last"
                          "COMMIT" 'in-transaction "delta")
                         "delta"))
          ;; A COMMIT of a failed transaction rolls it back.
          (should (equal (reconnect-path "COMMIT AND CHAIN"
                                         "ROLLBACK" 'in-transaction "delta")
                         "before"))
          ;; The REPL sends a line of statements together.
          (should (equal (reconnect-path "COMMIT; BEGIN; SET search_path TO gamma"
                                         "SET" 'in-transaction "gamma")
                         "before"))
          (should (equal (reconnect-path "SET LOCAL search_path TO gamma"
                                         "SET" 'in-transaction "gamma")
                         "before"))
          (should (equal (reconnect-path "PREPARE TRANSACTION 'p'"
                                         "PREPARE TRANSACTION" 'idle "beta")
                         "beta")))))))

(ert-deftest clutch-db-test-pg-transaction-commands-ask-for-the-path-again ()
  "PostgreSQL commit and rollback should ask for the path with none open too.
A COMMIT that fails rolls its transaction back, the SET made in it too,
but the console went on showing that SET's schema after clutch-rollback,
as the adapter found no transaction to end and kept its cached path."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (dolist (finish (list #'clutch-db-rollback #'clutch-db-commit
                          (lambda (conn) (clutch-db-set-auto-commit conn t))))
      (let ((conn (clutch-db-test--make-pg-connection :database "test"))
            (schema "alt"))
        (cl-letf (((symbol-function 'pgsql-exec)
                   (lambda (_client _sql)
                     (clutch-db-test--make-pg-result :rows `((,schema [,schema])))))
                  ((symbol-function 'pgsql-transaction-status) (lambda (_client) 'idle)))
          (should (equal (clutch-db-current-schema conn) "alt"))
          (setq schema "public")
          (should-not (funcall finish conn))
          (should (equal (clutch-db-current-schema conn) "public")))))))

(ert-deftest clutch-db-test-pg-connect-restores-a-whole-search-path ()
  "PostgreSQL connect should restore a whole search_path in place of a schema.
Setting only the current schema of a path such as alt, public left public
out, so its tables no longer resolved unqualified after a reconnect."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let (executed)
      (cl-letf (((symbol-function 'pgsql-connect)
                 (lambda (&rest _args)
                   (clutch-db-test--make-pg-client
                    :host "127.0.0.1" :port 54321
                    :user "system" :database "test")))
                ((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (push sql executed)
                   (clutch-db-test--make-pg-result))))
        (clutch-db-pg-connect
         '(:host "127.0.0.1" :port 54321 :database "test" :user "system"
           :password "123456" :schema "app"
           :search-path "alt, \"My Schema\""))
        (should (equal executed
                       '("SELECT set_config('search_path', 'alt, \"My Schema\"', false)")))))))

(ert-deftest clutch-db-test-pg-connect-normalizes-tls-to-sslmode ()
  "PostgreSQL backend connect should pass canonical SSLMODE to pgsql.el."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-results
    (let (captured-args)
      (cl-letf (((symbol-function 'pgsql-connect)
                 (lambda (&rest args)
                   (setq captured-args args)
                   (clutch-db-test--make-pg-client
                    :host "127.0.0.1" :port 5432
                    :user "postgres" :database "test")))
                ((symbol-function 'pgsql-exec)
                 (lambda (&rest _args)
                   (clutch-db-test--make-pg-result))))
        (clutch-db-pg-connect
         '(:host "127.0.0.1"
           :port 5432
           :database "test"
           :user "postgres"
           :password "secret"
           :tls t))
        (should (eq (plist-get captured-args :sslmode) 'require))
        (should-not (plist-member captured-args :tls))
        (should-not (plist-member captured-args :tls-options))))))

(ert-deftest clutch-db-test-pg-connect-applies-timeout-defaults ()
  "PostgreSQL connect applies timeout defaults and preserves explicit values."
  (require 'clutch-db-pg)
  (clutch-db-test--with-pgsql-client
    (let ((clutch-connect-timeout-seconds 12)
          (clutch-read-idle-timeout-seconds 34)
          (clutch-query-timeout-seconds 56)
          captured-args
          executed-sql)
      (cl-letf (((symbol-function 'pgsql-connect)
                 (lambda (&rest args)
                   (setq captured-args args)
                   (clutch-db-test--make-pg-client
                    :host "127.0.0.1" :port 5432
                    :user "postgres" :database "test")))
                ((symbol-function 'pgsql-exec)
                 (lambda (_client sql)
                   (setq executed-sql sql)
                   (clutch-db-test--make-pg-result))))
        (dolist (case '((nil 12 34 56000)
                        ((:connect-timeout 7 :read-idle-timeout 23
                                           :query-timeout 9) 7 23 9000)))
          (pcase-let ((`(,overrides ,connect ,read ,statement-ms) case))
            (clutch-db-pg-connect
             (append overrides '(:host "127.0.0.1" :port 5432
                                       :database "test" :user "postgres"
                                       :password "secret")))
            (should (= (plist-get captured-args :connect-timeout) connect))
            (should (= (plist-get captured-args :read-timeout) read))
            (should (equal executed-sql
                           (format "SET statement_timeout = %d" statement-ms)))))
        ;; The shipped default sets no statement timeout.
        (let ((clutch-query-timeout-seconds
               (eval (car (get 'clutch-query-timeout-seconds 'standard-value)) t)))
          (setq executed-sql nil)
          (clutch-db-pg-connect '(:host "127.0.0.1" :port 5432 :database "test"
                                        :user "postgres" :password "secret"))
          (should-not executed-sql))))))

(ert-deftest clutch-db-test-mysql-connect-wire-params ()
  "MySQL connect should pass only adapter-native params to `mysql-connect'."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (let ((base '(:host "127.0.0.1"
                :port 3306
                :database "mysql"
                :user "root"
                :password "secret")))
    (dolist (case '((tls-disabled (:tls nil) nil nil
                     ((:tls))
                     (:ssl-mode))
                    (timeout-defaults nil 12 34
                     ((:connect-timeout . 12) (:read-idle-timeout . 34))
                     nil)
                    (pass-entry (:pass-entry "prod-db") nil nil
                     ((:password . "secret"))
                     (:pass-entry))))
      (pcase-let ((`(,label ,extra ,connect-timeout ,read-timeout
                            ,expected ,absent)
                   case))
        (ert-info ((format "case: %s" label))
          (let ((clutch-connect-timeout-seconds
                 (or connect-timeout clutch-connect-timeout-seconds))
                (clutch-read-idle-timeout-seconds
                 (or read-timeout clutch-read-idle-timeout-seconds))
                captured-args)
            (cl-letf (((symbol-function 'mysql-connect)
                       (lambda (&rest args)
                         (setq captured-args args)
                         (make-mysql-conn :host "127.0.0.1" :port 3306
                                          :user "root"
                                          :database "mysql-wire"))))
              (clutch-db-mysql-connect (append base extra))
              (dolist (pair expected)
                (should (plist-member captured-args (car pair)))
                (should (equal (plist-get captured-args (car pair))
                               (cdr pair))))
              (dolist (key absent)
                (should-not (plist-member captured-args key))))))))
    ;; mysql.el rejects the conflict before any I/O; it must still arrive as
    ;; a `clutch-db-error'.
    (let ((err (should-error
                (clutch-db-mysql-connect
                 (append base '(:tls t :ssl-mode disabled)))
                :type 'clutch-db-error)))
      (should (string-match-p "Conflicting" (error-message-string err))))))

(ert-deftest clutch-db-test-mysql-interrupt-kills-query-and-drains-original-conn ()
  "MySQL interrupt should kill through a helper connection that names no database.
KILL QUERY needs none, and the one the connection was opened on may have
been dropped since.  Only a synchronous query is drained; an asynchronous
one reads its own verdict."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (let* ((conn (make-mysql-conn :host "127.0.0.1"
                                :port 3306
                                :user "root"
                                :database "test"
                                :connection-id 123
                                :read-idle-timeout 30))
         (killer (make-mysql-conn :connection-id 999))
         (captured-connect-args nil)
         (captured-sql nil)
         (drained nil)
         (disconnected nil))
    (puthash conn
             '(:host "127.0.0.1"
               :port 3306
               :user "root"
               :password "secret"
               :database "test"
               :read-idle-timeout 30)
             clutch-db-mysql--connection-params)
    (cl-letf (((symbol-function 'mysql-connect)
               (lambda (&rest args)
                 (setq captured-connect-args args)
                 killer))
              ((symbol-function 'mysql-query)
               (lambda (mysql-conn sql)
                 (when (eq mysql-conn killer)
                   (setq captured-sql sql))
                 (make-mysql-result :connection mysql-conn :status "OK")))
              ((symbol-function 'mysql-drain-query-response)
               (lambda (mysql-conn timeout)
                 (should (eq mysql-conn conn))
                 (should (= timeout clutch-db-mysql-cancel-timeout-seconds))
                 (setq drained t)
                 (signal 'mysql-query-error '("[1317] Query execution was interrupted"))))
              ((symbol-function 'mysql-disconnect)
               (lambda (mysql-conn)
                 (when (eq mysql-conn killer)
                   (setq disconnected t)))))
      (should (clutch-db-interrupt-query conn))
      (should (equal captured-sql "KILL QUERY 123"))
      (should (equal (plist-get captured-connect-args :password) "secret"))
      (should-not (plist-get captured-connect-args :database))
      (should (equal (plist-get captured-connect-args :read-idle-timeout)
                     clutch-db-mysql-cancel-timeout-seconds))
      (should drained)
      (should disconnected)
      (should (= (mysql-conn-read-idle-timeout conn) 30))
      (setq drained nil captured-sql nil)
      (let ((pending t))
        (cl-letf (((symbol-function 'mysql-async-pending-p)
                   (lambda (mysql-conn) (and pending (eq mysql-conn conn))))
                  ((symbol-function 'mysql-connect)
                   (lambda (&rest _args)
                     ;; The query finishes while the killer connects.
                     (setq pending nil)
                     killer)))
          (should (clutch-db-interrupt-query conn))))
      (should (equal captured-sql "KILL QUERY 123"))
      (should-not drained))))

(ert-deftest clutch-db-test-mysql-query-async-wraps-outcomes-or-declines ()
  "MySQL should start SQL without blocking when mysql.el can."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (let ((conn (make-mysql-conn :host "127.0.0.1" :port 3306))
        (server-error '(mysql-query-error "[1317] Query execution was interrupted"))
        finish outcomes)
    (cl-letf (((symbol-function 'mysql-query-async)
               (lambda (actual-conn sql callback)
                 (should (eq actual-conn conn))
                 (should (equal sql "SELECT 1"))
                 (setq finish callback)
                 nil)))
      (should (clutch-db-query-async
               conn "SELECT 1"
               (lambda (result error) (push (list result error) outcomes))))
      (should-not outcomes)
      (funcall finish (make-mysql-result :connection conn
                                         :columns '((:name "n" :type 8))
                                         :rows '((1)))
               nil)
      (should (equal (clutch-db-result-rows (caar outcomes)) '((1))))
      (funcall finish nil server-error)
      (should (equal (cadar outcomes)
                     '(clutch-db-error "[1317] Query execution was interrupted"))))
    (cl-letf (((symbol-function 'mysql-query-async)
               (lambda (&rest _) (signal 'mysql-error '("Connection busy")))))
      (should-error (clutch-db-query-async conn "SELECT 1" #'ignore)
                    :type 'clutch-db-error))
    (cl-letf (((symbol-function 'mysql-query-async) nil))
      (should-not (clutch-db-query-async conn "SELECT 1" #'ignore)))))

(ert-deftest clutch-db-test-pg-interrupt-query-return-contract ()
  "PostgreSQL interrupt should reuse synchronized clients without recancelling."
  (require 'clutch-db-pg)
  (dolist (case '((synchronized t nil nil t 0)
                  (busy-success t t nil t 1)
                  (busy-error t t t nil 1)
                  (dead nil nil t nil 1)))
    (pcase-let ((`(,label ,live ,busy ,cancel-error ,expected ,expected-calls)
                 case))
      (ert-info ((format "case: %s" label))
        (let* ((conn (clutch-db-test--make-pg-connection
                      :host "127.0.0.1" :port 5432))
               (client (clutch-db-pg--connection-client conn))
               (cancel-calls 0))
          (cl-letf (((symbol-function 'pgsql-live-p)
                     (lambda (actual-client)
                       (should (eq actual-client client))
                       live))
                    ((symbol-function 'pgsql-busy-p)
                     (lambda (actual-client)
                       (should (eq actual-client client))
                       busy))
                    ((symbol-function 'pgsql-cancel)
                     (lambda (actual-client)
                       (should (eq actual-client client))
                       (cl-incf cancel-calls)
                       (when cancel-error
                         (signal 'pgsql-connection-error '("cancel failed")))
                       t)))
            (should (eq (clutch-db-interrupt-query conn) expected))
            (should (= cancel-calls expected-calls))))))))

(ert-deftest clutch-db-test-jdbc-metadata-derived-from-url ()
  "Generic JDBC metadata accessors should derive host/port/database from :url."
  (let ((conn (make-clutch-jdbc-conn
               :params '(:driver jdbc
                         :url "jdbc:kingbase8://127.0.0.1:54321/test"
                         :display-name "KingbaseES"
                         :user "system"))))
    (should (equal (clutch-db-host conn) "127.0.0.1"))
    (should (= (clutch-db-port conn) 54321))
    (should (equal (clutch-db-user conn) "system"))
    (should (equal (clutch-db-database conn) "test"))
    (should (equal (clutch-db-display-name conn) "KingbaseES"))))

;;;; Live integration tests — MySQL

(defun clutch-db-test--mysql-live-configured-p ()
  "Return non-nil when MySQL live connection data is configured."
  clutch-db-test-mysql-password)

(defun clutch-db-test--mysql-live-params ()
  "Return connection params for MySQL live tests."
  (list :host clutch-db-test-mysql-host
        :port clutch-db-test-mysql-port
        :user clutch-db-test-mysql-user
        :password clutch-db-test-mysql-password
        :database clutch-db-test-mysql-database))

(defun clutch-db-test--pg-live-configured-p ()
  "Return non-nil when PostgreSQL live connection data is configured."
  clutch-db-test-pg-password)

(defun clutch-db-test--pg-live-params ()
  "Return connection params for PostgreSQL live tests."
  (list :host clutch-db-test-pg-host
        :port clutch-db-test-pg-port
        :user clutch-db-test-pg-user
        :password clutch-db-test-pg-password
        :database clutch-db-test-pg-database))

(defun clutch-db-test--require-cross-sql-live-backends ()
  "Skip unless the current cross-backend live tests have both SQL backends."
  (unless (and (clutch-db-test--mysql-live-configured-p)
               (clutch-db-test--pg-live-configured-p))
    (ert-skip "Set both MySQL and PostgreSQL live credentials for cross-backend tests")))

(defmacro clutch-db-test--with-mysql (var &rest body)
  "Execute BODY with VAR bound to a MySQL connection.
Skips if `clutch-db-test-mysql-password' is nil."
  (declare (indent 1))
  `(if (not (clutch-db-test--mysql-live-configured-p))
       (ert-skip "Set clutch-db-test-mysql-password to enable MySQL live tests")
     ;; Local MySQL 8 containers usually present self-signed certs.  The native
     ;; client auto-upgrades to TLS for `caching_sha2_password', so disable
     ;; certificate verification here unless the caller has installed a trust
     ;; chain explicitly.
     (clutch-db-test--with-local-mysql-tls
       (let ((,var (clutch-db-connect
                    'mysql
                    (clutch-db-test--mysql-live-params))))
         (unwind-protect
             (progn ,@body)
           (clutch-db-disconnect ,var))))))

(defun clutch-db-test--assert-live-basic-query (conn)
  "Assert the standard live smoke query against CONN."
  (let ((result (clutch-db-query conn "SELECT 1 AS n, 'hello' AS s")))
    (should (clutch-db-result-p result))
    (should (= (length (clutch-db-result-columns result)) 2))
    (should (= (length (clutch-db-result-rows result)) 1))
    (let ((row (car (clutch-db-result-rows result))))
      (should (= (car row) 1))
      (should (equal (cadr row) "hello")))))

(defun clutch-db-test--assert-live-basic-dml (conn)
  "Assert the standard live DML round-trip against CONN."
  (clutch-db-query conn "CREATE TEMPORARY TABLE _db_test (id INT, val TEXT)")
  (let ((result (clutch-db-query conn
                 "INSERT INTO _db_test VALUES (1, 'a'), (2, 'b')")))
    (should (= (clutch-db-result-affected-rows result) 2)))
  (let ((result (clutch-db-query conn "SELECT * FROM _db_test")))
    (should (= (length (clutch-db-result-rows result)) 2))))

(defmacro clutch-db-test--define-live-basic-tests (prefix with-macro tags display-name)
  "Define shared live tests for PREFIX using WITH-MACRO, TAGS, and DISPLAY-NAME."
  `(progn
     (ert-deftest ,(intern (format "%s-live-connect" prefix)) ()
       ,(format "Test %s connection via clutch-db-connect." display-name)
       :tags ',tags
       (,with-macro conn
         (should (clutch-db-live-p conn))
         (should (equal (clutch-db-display-name conn) ,display-name))))
     (ert-deftest ,(intern (format "%s-live-query" prefix)) ()
       ,(format "Test %s query via clutch-db-query." display-name)
       :tags ',tags
       (,with-macro conn
         (clutch-db-test--assert-live-basic-query conn)))
     (ert-deftest ,(intern (format "%s-live-dml" prefix)) ()
       ,(format "Test %s DML operations." display-name)
       :tags ',tags
       (,with-macro conn
         (clutch-db-test--assert-live-basic-dml conn)))
     (ert-deftest ,(intern (format "%s-live-error" prefix)) ()
       ,(format "Test %s error handling." display-name)
       :tags ',tags
       (,with-macro conn
         (should-error (clutch-db-query conn "SELEC BAD")
                       :type 'clutch-db-error)))))

(defun clutch-db-test--mongodb-live-configured-p ()
  "Return non-nil when native MongoDB live connection data is configured."
  (and clutch-db-test-mongodb-live-enabled
       clutch-db-test-mongodb-database
       (or clutch-db-test-mongodb-url
           clutch-db-test-mongodb-host)))

(defun clutch-db-test--mongodb-live-params ()
  "Return connection params for native MongoDB live tests."
  (let ((params (if clutch-db-test-mongodb-url
                    (list :url clutch-db-test-mongodb-url)
                  (list :host clutch-db-test-mongodb-host
                        :port clutch-db-test-mongodb-port))))
    (setq params
          (plist-put params :database clutch-db-test-mongodb-database))
    (when clutch-db-test-mongodb-auth-database
      (setq params
            (plist-put params :auth-database
                       clutch-db-test-mongodb-auth-database)))
    (when clutch-db-test-mongodb-user
      (setq params (plist-put params :user clutch-db-test-mongodb-user)))
    (when clutch-db-test-mongodb-password
      (setq params
            (plist-put params :password clutch-db-test-mongodb-password)))
    (when clutch-db-test-mongodb-props
      (setq params (plist-put params :props clutch-db-test-mongodb-props)))
    params))

(defmacro clutch-db-test--with-mongodb (var &rest body)
  "Execute BODY with VAR bound to a live native MongoDB connection.
Skips unless `clutch-db-test-mongodb-live-enabled' is non-nil."
  (declare (indent 1))
  `(if (not (clutch-db-test--mongodb-live-configured-p))
       (ert-skip "Set clutch-db-test-mongodb-live-enabled and connection data to enable native MongoDB live tests")
     (require 'clutch-mongodb)
     (let ((,var (clutch-db-connect
                  'mongodb
                  (clutch-db-test--mongodb-live-params))))
       (unwind-protect
           (progn ,@body)
         (clutch-db-disconnect ,var)))))

(defun clutch-db-test--redis-live-configured-p ()
  "Return non-nil when Redis live connection data is configured."
  (and clutch-db-test-redis-live-enabled
       clutch-db-test-redis-host
       clutch-db-test-redis-port))

(defun clutch-db-test--redis-live-params ()
  "Return connection params for Redis live tests."
  (let ((params (list :host clutch-db-test-redis-host
                      :port clutch-db-test-redis-port
                      :database clutch-db-test-redis-database)))
    (when clutch-db-test-redis-user
      (setq params (plist-put params :user clutch-db-test-redis-user)))
    (when clutch-db-test-redis-password
      (setq params (plist-put params :password clutch-db-test-redis-password)))
    params))

(defmacro clutch-db-test--with-redis (var &rest body)
  "Execute BODY with VAR bound to a live Redis connection."
  (declare (indent 1))
  `(if (not (clutch-db-test--redis-live-configured-p))
       (ert-skip "Set clutch-db-test-redis-live-enabled and connection data to enable Redis live tests")
     (require 'clutch-redis)
     (let ((,var (clutch-db-connect
                  'redis
                  (clutch-db-test--redis-live-params))))
       (unwind-protect
           (progn ,@body)
         (clutch-db-disconnect ,var)))))

(defun clutch-db-test--redis-live-key (suffix)
  "Return an isolated Redis key name using SUFFIX."
  (clutch-db-test--live-name (format "clutch:redis:%s" suffix)))

(clutch-db-test--define-live-basic-tests
 clutch-db-test-mysql
 clutch-db-test--with-mysql
 (:db-live :mysql-live)
 "MySQL")

(ert-deftest clutch-db-test-mysql-live-results-show-warnings ()
  "MySQL warnings raised by a statement should come with its result."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (let ((messages (clutch-db-result-messages
                     (clutch-db-query
                      conn "DROP TABLE IF EXISTS clutch_no_such_table"))))
      (should (= (length messages) 1))
      (should (string-match-p
               "\\`Note (1051): Unknown table '.*clutch_no_such_table'\\'"
               (car messages))))))

(ert-deftest clutch-db-test-mysql-live-authinfo-profile-connect ()
  "MySQL should connect through an authinfo `:profile-entry'."
  :tags '(:db-live :mysql-live)
  (if (not (clutch-db-test--mysql-live-configured-p))
      (ert-skip "Set clutch-db-test-mysql-password to enable MySQL live tests")
    (clutch-db-test--with-local-mysql-tls
      (clutch-db-test--with-authinfo-profile-conn
          conn "mysql-"
          (list "login" clutch-db-test-mysql-user
                "password" clutch-db-test-mysql-password
                "db-host" clutch-db-test-mysql-host
                "port" clutch-db-test-mysql-port
                "database" clutch-db-test-mysql-database)
          '(:backend mysql)
        (should (clutch-db-live-p conn))
        (should (equal (clutch-db-user conn)
                       clutch-db-test-mysql-user))
        (should (equal (clutch-db-database conn)
                       clutch-db-test-mysql-database))
        (clutch-db-test--assert-live-basic-query conn)))))

(ert-deftest clutch-db-test-mysql-live-interrupt-keeps-connection-usable ()
  "Interrupt a synchronous read, stop its SQL, and reuse the same session."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (clutch-db-test--with-mysql watcher
      (let* ((id (mysql-connection-id conn))
             (sql "SELECT SLEEP(10) INTO @sleep_result")
             (lookup (format "SELECT INFO FROM INFORMATION_SCHEMA.PROCESSLIST WHERE ID = %d" id))
             ;; Deliver quit to the synchronous read only once MySQL is running SQL.
             (timer (run-at-time
                     0 0.1
                     (lambda ()
                       (when (equal sql (caar (clutch-db-result-rows
                                               (clutch-db-query watcher lookup))))
                         (signal 'quit nil))))))
        (unwind-protect
            (condition-case nil
                (progn (clutch-db-query conn sql)
                       (ert-fail "Query returned before interruption"))
              (quit nil))
          (cancel-timer timer))
        (should (clutch-db-interrupt-query conn))
        ;; A naturally completed SLEEP would have stored zero.
        (should (equal (clutch-db-result-rows
                        (clutch-db-query conn "SELECT CONNECTION_ID(), @sleep_result <=> 0"))
                       (list (list id 0))))))))

(ert-deftest clutch-db-test-mysql-live-manual-batch-preserves-select-lock ()
  "An empty Manual batch preserves locks acquired by a result-set query."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (clutch-db-test--with-mysql watcher
      (let ((table (clutch-db-test--live-name "clutch_eof_lock")))
        (unwind-protect
            (progn
              (clutch-db-query conn
                               (format "CREATE TABLE %s(id INT PRIMARY KEY, value INT) ENGINE=InnoDB" table))
              (clutch-db-query conn (format "INSERT INTO %s VALUES(1,0)" table))
              (clutch-db-query watcher "SET innodb_lock_wait_timeout=1")
              (clutch-db-set-auto-commit conn nil)
              (dolist (prepared '(nil t))
                (clutch-db-rollback conn)
                (let ((sql (format "SELECT * FROM %s WHERE id=1 FOR UPDATE" table)))
                  (if prepared (clutch-db-execute-params conn sql nil)
                    (clutch-db-query conn sql)))
                (clutch-db-call-with-atomic-batch conn #'ignore)
                (let ((err (should-error
                            (clutch-db-query watcher
                                             (format "UPDATE %s SET value=1 WHERE id=1" table))
                            :type 'clutch-db-error)))
                  (should (string-match-p "1205" (error-message-string err))))
                (clutch-db-rollback conn)
                (should (= (clutch-db-result-affected-rows
                            (clutch-db-query watcher
                                             (format "UPDATE %s SET value=value+1 WHERE id=1" table)))
                           1))))
          (clutch-db-rollback conn)
          (clutch-db-query conn (format "DROP TABLE IF EXISTS %s" table)))))))

(ert-deftest clutch-db-test-mysql-live-timeout-recovers-connection ()
  "Query and fault-delayed metadata timeouts resynchronize before reuse."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (let ((clutch-db-mysql-cancel-timeout-seconds 2)
          (old-timeout (mysql-conn-read-idle-timeout conn))
          (query (symbol-function 'mysql-query)))
      (unwind-protect
          (progn
            ;; Expire the USE read immediately; recovery reads its real OK or ERR.
            (cl-letf* ((select (symbol-function 'mysql-select-database))
                       ((symbol-function 'mysql-select-database)
                        (lambda (c database)
                          (cl-letf (((mysql-conn-read-idle-timeout c) 0))
                            (let ((err (should-error (funcall select c database) :type 'mysql-timeout)))
                              (signal (car err) (cdr err)))))))
              (should (equal (clutch-db-set-current-schema conn "information_schema")
                             "information_schema"))
              (should (string-search "[1049]" (cadr (should-error
                  (clutch-db-set-current-schema conn "clutch_missing_timeout_schema")
                  :type 'clutch-db-error)))))
            (should (equal (clutch-db-current-schema conn) "information_schema"))
            (should (equal (caar (clutch-db-result-rows (clutch-db-query conn "SELECT DATABASE()")))
                           "information_schema"))
            (setf (mysql-conn-read-idle-timeout conn) 0.2)
            (dolist (entry '(query metadata))
              (ert-info ((format "timeout entry: %s" entry))
                (let (message)
                  ;; Delay the metadata read on the real server.  The killer
                  ;; connection still sends its original KILL QUERY command.
                  (cl-letf (((symbol-function 'mysql-query)
                             (lambda (connection sql)
                               (funcall query connection
                                        (if (and (eq entry 'metadata)
                                                 (eq connection conn))
                                            "SELECT SLEEP(5)" sql)))))
                    (condition-case err
                        (if (eq entry 'metadata)
                            (clutch-db-referencing-keys conn "probe")
                          (clutch-db-query conn "SELECT SLEEP(5)"))
                      (clutch-db-error
                       (setq message (error-message-string err)))))
                  (should (string-match-p "restored MySQL connection" message))
                  (let ((result (clutch-db-query conn "SELECT 1 AS n")))
                    (should (= (caar (clutch-db-result-rows result)) 1)))))))
        (setf (mysql-conn-read-idle-timeout conn) old-timeout)))))

(ert-deftest clutch-db-test-mysql-live-scoped-column-details ()
  "Same-named tables in different databases retain their own column details."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (let* ((schema (format "clutch_details_%d" (emacs-pid)))
           (local (concat schema "_current"))
           (current (clutch-db-current-schema conn)))
      (unwind-protect
          (progn
            (clutch-db-query conn (format "CREATE DATABASE %s" schema))
            (clutch-db-query conn (format "CREATE DATABASE %s" local))
            (clutch-db-query conn (format "CREATE TABLE %s.people (name INTEGER COMMENT 'wrong')" local))
            (clutch-db-set-current-schema conn local)
            (clutch-db-query conn (format "CREATE TABLE %s.parent (id VARCHAR(17) PRIMARY KEY)" schema))
            (clutch-db-query conn (format "CREATE TABLE %s.people (name VARCHAR(17) PRIMARY KEY COMMENT 'other comment', CONSTRAINT fk_people FOREIGN KEY (name) REFERENCES %s.parent(id))" schema schema))
            (let ((column (car (clutch-db-column-details conn "people" schema))))
              (should (equal (plist-get column :type) "varchar(17)"))
              (should (equal (plist-get column :comment) "other comment"))
              (should (plist-get column :primary-key))
              (should (equal (plist-get column :foreign-key)
                             `(:ref-table "parent" :ref-column "id"
                               :ref-schema ,schema :constraint "fk_people"))))
            (clutch-db-query conn "CREATE TEMPORARY TABLE people (TempCode INT)")
            (should (equal (clutch-db-resolve-column-names conn '("tempcode" "TEMPCODE") "people")
                           '(("tempcode" . "TempCode") ("TEMPCODE" . "TempCode"))))
            (should (equal local (clutch-db-current-schema conn))))
        (clutch-db-set-current-schema conn current)
        (clutch-db-query conn (format "DROP DATABASE IF EXISTS %s" schema))
        (clutch-db-query conn (format "DROP DATABASE IF EXISTS %s" local))))))

(ert-deftest clutch-db-test-mysql-live-keys-pair-columns-across-databases ()
  "MySQL keys pair their columns and name the database they reference."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (let* ((parents (format "clutch_fk_parents_%d" (emacs-pid)))
           (children (format "clutch_fk_children_%d" (emacs-pid))))
      (unwind-protect
          (progn
            (dolist (sql
                     (list
                      (format "CREATE DATABASE %s" parents)
                      (format "CREATE DATABASE %s" children)
                      (format "CREATE TABLE %s.pair (a INT, b INT, PRIMARY KEY (a, b))" parents)
                      (format "CREATE TABLE %s.local (id INT PRIMARY KEY)" children)
                      (format "CREATE TABLE %s.child (x INT, y INT, l INT,
 CONSTRAINT fk_a_local FOREIGN KEY (l) REFERENCES %s.local (id),
 CONSTRAINT fk_b_pair FOREIGN KEY (x, y) REFERENCES %s.pair (a, b))"
                              children children parents)))
              (clutch-db-query conn sql))
            (should (equal (clutch-db-foreign-keys conn "child" children)
                           `(("l" :ref-table "local" :ref-column "id"
                              :ref-schema ,children :constraint "fk_a_local")
                             ("x" :ref-table "pair" :ref-column "a"
                              :ref-schema ,parents :constraint "fk_b_pair")
                             ("y" :ref-table "pair" :ref-column "b"
                              :ref-schema ,parents :constraint "fk_b_pair"))))
            (should (equal (clutch-db-referencing-keys conn "pair" parents)
                           `((:table "child" :schema ,children :column "x"
                              :ref-column "a" :constraint "fk_b_pair")
                             (:table "child" :schema ,children :column "y"
                              :ref-column "b" :constraint "fk_b_pair")))))
        (clutch-db-query conn (format "DROP DATABASE IF EXISTS %s" children))
        (clutch-db-query conn (format "DROP DATABASE IF EXISTS %s" parents))))))

(ert-deftest clutch-db-test-mysql-live-schema ()
  "Test MySQL schema introspection."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    ;; list-tables
    (let ((tables (clutch-db-list-tables conn)))
      (should (listp tables))
      (should (> (length tables) 0)))
    ;; list-columns
    (let ((columns (clutch-db-list-columns conn "user")))
      (should (listp columns))
      (should (member "Host" columns)))
    ;; object definition
    (let ((ddl (clutch-db-object-definition
                conn '(:name "user" :type "TABLE"))))
      (should (stringp ddl))
      (should (string-match-p "CREATE\\( TABLE\\| .* VIEW\\)" ddl)))))

(ert-deftest clutch-db-test-mysql-live-row-identity-uses-unique-not-null ()
  "MySQL should use a non-null unique key when no primary key exists."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (let* ((table (format "clutch_rowid_unique_%d" (emacs-pid)))
           (drop-sql (format "DROP TABLE IF EXISTS %s" table))
           (create-sql
            (format "CREATE TABLE %s (code VARCHAR(32) NOT NULL, name VARCHAR(64), UNIQUE KEY uq_code (code))"
                    table)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query conn create-sql)
            (let ((candidate (car (clutch-db-row-identity-candidates
                                   conn table))))
              (should (equal (plist-get candidate :kind) 'unique-key))
              (should (equal (plist-get candidate :name) "uq_code"))
              (should (equal (plist-get candidate :columns) '("code")))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-mysql-live-row-identity-sees-generated-invisible-pk ()
  "MySQL generated invisible primary keys should behave as primary keys."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (let* ((table (format "clutch_rowid_gipk_%d" (emacs-pid)))
           (drop-sql (format "DROP TABLE IF EXISTS %s" table)))
      (condition-case err
          (progn
            (clutch-db-query
             conn "SET SESSION show_gipk_in_create_table_and_information_schema=ON")
            (clutch-db-query
             conn "SET SESSION sql_generate_invisible_primary_key=ON"))
        (clutch-db-error
         (if (string-prefix-p "[1193]" (clutch-db--error-message err))
             (ert-skip "MySQL generated invisible primary keys are unavailable")
           (signal (car err) (cdr err)))))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query
             conn
             (format "CREATE TABLE %s (name VARCHAR(64)) ENGINE=InnoDB" table))
            (should (equal (clutch-db-primary-key-columns conn table)
                           '("my_row_id")))
            (let ((candidate (car (clutch-db-row-identity-candidates
                                   conn table))))
              (should (equal (plist-get candidate :kind) 'primary-key))
              (should (equal (plist-get candidate :columns) '("my_row_id")))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-mysql-live-index-details-filter-by-target-table ()
  "MySQL index details should stay scoped to the target table."
  :tags '(:db-live :mysql-live)
  (clutch-db-test--with-mysql conn
    (let* ((suffix (emacs-pid))
           (table-a (format "clutch_idx_a_%d" suffix))
           (table-b (format "clutch_idx_b_%d" suffix))
           (drop-a (format "DROP TABLE IF EXISTS %s" table-a))
           (drop-b (format "DROP TABLE IF EXISTS %s" table-b))
           (create-a
            (format "CREATE TABLE %s (id INT PRIMARY KEY, code INT, KEY idx_same (code))"
                    table-a))
           (create-b
            (format "CREATE TABLE %s (id INT PRIMARY KEY, other_code INT, KEY idx_same (other_code))"
                    table-b)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-a)
            (clutch-db-query conn drop-b)
            (clutch-db-query conn create-a)
            (clutch-db-query conn create-b)
            (let ((details-a (clutch-db-object-details
                              conn
                              (list :name "idx_same" :type "INDEX"
                                    :target-table table-a)))
                  (details-b (clutch-db-object-details
                              conn
                              (list :name "idx_same" :type "INDEX"
                                    :target-table table-b))))
              (should (equal (mapcar (lambda (col) (plist-get col :name))
                                     details-a)
                             '("code")))
              (should (equal (mapcar (lambda (col) (plist-get col :name))
                                     details-b)
                             '("other_code")))))
        (ignore-errors (clutch-db-query conn drop-a))
        (ignore-errors (clutch-db-query conn drop-b))))))

(ert-deftest clutch-db-test-mysql-object-definition-empty-rows-errors-cleanly ()
  "MySQL table definition should signal `clutch-db-error' on empty row sets."
  (let ((conn (make-mysql-conn :host "localhost")))
    (cl-letf (((symbol-function 'mysql-query)
               (lambda (_conn _sql)
                 (make-mysql-result :rows nil))))
      (should-error
       (clutch-db-object-definition
        conn '(:name "missing_table" :type "TABLE"))
       :type 'clutch-db-error))))

;;;; Live integration tests — PostgreSQL

(defmacro clutch-db-test--with-pg (var &rest body)
  "Execute BODY with VAR bound to a PostgreSQL connection.
Skips if `clutch-db-test-pg-password' is nil."
  (declare (indent 1))
  `(if (not (clutch-db-test--pg-live-configured-p))
       (ert-skip "Set clutch-db-test-pg-password to enable PostgreSQL live tests")
     (let ((,var (clutch-db-connect
                  'pg
                  (clutch-db-test--pg-live-params))))
       (unwind-protect
           (progn ,@body)
         (clutch-db-disconnect ,var)))))

(clutch-db-test--define-live-basic-tests
 clutch-db-test-pg
 clutch-db-test--with-pg
 (:db-live :pg-live)
 "PostgreSQL")

(ert-deftest clutch-db-test-pg-live-results-carry-notices ()
  "PostgreSQL notices raised by a statement should come with its result."
  :tags '(:db-live :pg-live)
  (skip-unless (fboundp 'pgsql-result-notices))
  (clutch-db-test--with-pg conn
    (should (equal (clutch-db-result-messages
                    (clutch-db-query
                     conn "DO $$ BEGIN RAISE NOTICE '% records moved', 10; END $$"))
                   '("NOTICE:  10 records moved")))))

(ert-deftest clutch-db-test-pg-live-public-value-and-transaction-contract ()
  "PostgreSQL should preserve typed values and recover failed transactions."
  :tags '(:db-live :pg-live)
  (clutch-db-test--with-pg conn
    (let* ((result
            (clutch-db-execute-params
             conn
             "SELECT ?::int4, ?::text, ?::bool, ?::bool[], ?::int4[], ?::date, ?::timestamp, array_lower(?::int4[], 1), ?::int4[]"
             (list (clutch-db-typed-param 42 "int4")
                   (clutch-db-typed-param nil "text")
                   (clutch-db-typed-param :false "bool")
                   (clutch-db-typed-param
                    "[true,false,null]" "_bool")
                   (clutch-db-typed-param [1 2 3] "_int4")
                   (clutch-db-typed-param
                    '(:year 2026 :month 7 :day 17) "date")
                   (clutch-db-typed-param
                    '(:year 2026 :month 7 :day 17
                      :hours 9 :minutes 8 :seconds 7)
                    "timestamp")
                   (clutch-db-typed-param "[0:2]={1,2,3}" "_int4")
                   (clutch-db-typed-param "[0:2]={1,2,3}" "_int4"))))
           (row (car (clutch-db-result-rows result))))
      (should
       (equal row
              '(42 nil :false [t :false nil] [1 2 3]
                (:year 2026 :month 7 :day 17)
                (:year 2026 :month 7 :day 17
                 :hours 9 :minutes 8 :seconds 7)
                0 [1 2 3]))))
    (clutch-db-query
     conn "CREATE TEMP TABLE clutch_failed_commit_contract (id int)")
    (clutch-db-set-auto-commit conn nil)
    (clutch-db-query
     conn "INSERT INTO clutch_failed_commit_contract VALUES (1)")
    (should-not (clutch-db-column-details conn "clutch_missing_relation"))
    (should (= (caar (clutch-db-result-rows
                      (clutch-db-query conn "SELECT count(*) FROM clutch_failed_commit_contract")))
               1))
    (should-error (clutch-db-query conn "SELECT 1 / 0")
                  :type 'clutch-db-error)
    (should (eq (clutch-db-commit conn) 'rolled-back))
    (should (= (caar (clutch-db-result-rows
                      (clutch-db-query
                       conn "SELECT count(*) FROM clutch_failed_commit_contract")))
               0))
    (clutch-db-set-auto-commit conn t)
    (should-not (clutch-db-manual-commit-p conn))))

(ert-deftest clutch-db-test-pg-live-timestamptz-params-keep-emacs-local-time ()
  "A timestamptz written back should be the time Clutch showed for it.
The session time zone differs from Emacs's here, as it often does."
  :tags '(:db-live :pg-live)
  (clutch-db-test--with-pg conn
    (clutch-db-test--with-time-zone "Asia/Shanghai"
      (clutch-db-query conn "SET TIME ZONE 'UTC'")
      (let* ((shown (car (clutch-db-result-rows
                          (clutch-db-query
                           conn "SELECT timestamptz '2026-01-02 03:04:05.123456+00'"))))
             (row (car (clutch-db-result-rows
                        (clutch-db-execute-params
                         conn
                         "SELECT ? = timestamptz '2026-01-02 03:04:05.123456+00', to_char(? AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
                         (list (clutch-db-typed-param (car shown) "timestamptz")
                               (clutch-db-typed-param "2026-01-02 11:04:06"
                                                      "timestamptz")))))))
        (should (equal (car shown)
                       '(:year 2026 :month 1 :day 2
                         :hours 11 :minutes 4 :seconds 5.123456)))
        (should (equal row '(t "2026-01-02 03:04:06")))))))

(ert-deftest clutch-db-test-pg-live-keyboard-quit-keeps-connection-usable ()
  "PostgreSQL keyboard quit should not be cancelled twice by the adapter."
  :tags '(:db-live :pg-live)
  (clutch-db-test--with-pg conn
    (let ((client (clutch-db-pg--connection-client conn))
          (cancel-function (symbol-function 'pgsql-cancel))
          (cancel-count 0)
          caught timer)
      (unwind-protect
          (cl-letf (((symbol-function 'pgsql-cancel)
                     (lambda (actual-client)
                       (cl-incf cancel-count)
                       (funcall cancel-function actual-client))))
            (setq timer (run-at-time 0.2 nil #'keyboard-quit))
            (condition-case nil
                (clutch-db-query conn "SELECT pg_sleep(5)")
              (quit
               (setq caught t)
               (should (clutch-db-interrupt-query conn))))
            (should caught)
            ;; pgsql.el performs its internal CancelRequest and drain without
            ;; re-entering the public explicit-cancel operation.  Clutch must
            ;; not issue another cancellation after the quit is re-signaled.
            (should (= cancel-count 0))
            (should (eq (clutch-db-pg--connection-client conn) client))
            (should (clutch-db-live-p conn))
            (should (= (caar (clutch-db-result-rows
                              (clutch-db-query conn "SELECT 11")))
                       11)))
        (when timer
          (cancel-timer timer))))))

(ert-deftest clutch-db-test-pg-live-query-timeout-keeps-connection-usable ()
  "PostgreSQL statement timeout should preserve the synchronized client."
  :tags '(:db-live :pg-live)
  (if (not (clutch-db-test--pg-live-configured-p))
      (ert-skip "Set clutch-db-test-pg-password to enable PostgreSQL live tests")
    (let ((conn (clutch-db-connect
                 'pg
                 (plist-put (clutch-db-test--pg-live-params)
                            :query-timeout 1))))
      (unwind-protect
          (let ((client (clutch-db-pg--connection-client conn)))
            (should-error (clutch-db-query conn "SELECT pg_sleep(2)")
                          :type 'clutch-db-error)
            (should (eq (clutch-db-pg--connection-client conn) client))
            (should (= (caar (clutch-db-result-rows
                              (clutch-db-query conn "SELECT 17")))
                       17)))
        (clutch-db-disconnect conn)))))

(ert-deftest clutch-db-test-pg-live-authinfo-profile-provides-backend ()
  "PostgreSQL should connect when authinfo profile provides the backend."
  :tags '(:db-live :pg-live)
  (if (not (clutch-db-test--pg-live-configured-p))
      (ert-skip "Set clutch-db-test-pg-password to enable PostgreSQL live tests")
    (clutch-db-test--with-authinfo-profile-conn
        conn "pg-"
        (list "backend" "pg"
              "login" clutch-db-test-pg-user
              "password" clutch-db-test-pg-password
              "db-host" clutch-db-test-pg-host
              "port" clutch-db-test-pg-port
              "database" clutch-db-test-pg-database)
        nil
      (should (clutch-db-live-p conn))
      (should (equal (clutch-db-user conn)
                     clutch-db-test-pg-user))
      (should (equal (clutch-db-database conn)
                     clutch-db-test-pg-database))
      (clutch-db-test--assert-live-basic-query conn))))

(ert-deftest clutch-db-test-pg-live-schema ()
  "Test PostgreSQL schema introspection."
  :tags '(:db-live :pg-live)
  (clutch-db-test--with-pg conn
    (let* ((table (clutch-db-test--live-name "clutch_schema"))
           (drop-sql (format "DROP TABLE IF EXISTS %s" table)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query
             conn
             (format "CREATE TABLE %s (tenant_id SMALLINT, id SERIAL,
name TEXT, PRIMARY KEY (tenant_id, id))"
                     table))
            (let ((tables (clutch-db-list-tables conn)))
              (should (listp tables))
              (should (member table tables)))
            (let ((columns (clutch-db-list-columns conn table)))
              (should (listp columns))
              (should (member "tenant_id" columns))
              (should (member "id" columns))
              (should (member "name" columns)))
            (should (equal (clutch-db-primary-key-columns conn table)
                           '("tenant_id" "id")))
            (let ((ddl (clutch-db-object-definition
                        conn (list :name table :type "TABLE"))))
              (should (stringp ddl))
              (should (string-match-p "CREATE TABLE" ddl))
              (should (string-match-p
                       (regexp-quote "\"tenant_id\" smallint") ddl))
              (should (string-match-p
                       (regexp-quote "\"id\" integer DEFAULT nextval(") ddl))
              (should-not (string-match-p "pgsql-null" ddl)))
            (let* ((view (concat table "_v"))
                   (drop-view (format "DROP VIEW IF EXISTS %s" view)))
              (clutch-db-query conn (format "CREATE VIEW %s AS SELECT 1 AS id" view))
              (unwind-protect
                  (clutch-db-test--with-pg reader
                    (clutch-db-query reader "BEGIN ISOLATION LEVEL REPEATABLE READ")
                    (let ((entry (seq-find (lambda (e) (equal (plist-get e :name) view))
                                           (clutch-db-list-table-entries reader))))
                      (should entry)
                      (clutch-db-query conn drop-view)
                      (should-not (clutch-db-object-definition reader entry)))
                    (clutch-db-test--assert-live-basic-query reader))
                (clutch-db-query conn drop-view))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-pg-live-foreign-keys-pair-columns-across-schemas ()
  "PostgreSQL keys pair columns, cross schemas and need no ownership.
Each column of a composite key gets its own referenced column, a key to
another schema is reported in both directions, a same-named key of
another table stays out, and a user who reads only the child table sees
every key."
  :tags '(:db-live :pg-live)
  (clutch-db-test--with-pg conn
    (let* ((parents (clutch-db-test--live-name "clutch_fk_parents"))
           (children (clutch-db-test--live-name "clutch_fk_children"))
           (reader (clutch-db-test--live-name "clutch_fk_reader"))
           (expected
            `(("l" :ref-table "local" :ref-column "id" :ref-schema ,children
               :constraint "fk_a_local")
              ("o" :ref-table "other" :ref-column "id" :ref-schema ,parents
               :constraint "fk_b_other")
              ("x" :ref-table "pair" :ref-column "a" :ref-schema ,parents
               :constraint "fk_c_pair")
              ("y" :ref-table "pair" :ref-column "b" :ref-schema ,parents
               :constraint "fk_c_pair")
              ("p" :ref-table "local_pair" :ref-column "c" :ref-schema ,children
               :constraint "fk_d_local_pair")
              ("q" :ref-table "local_pair" :ref-column "d" :ref-schema ,children
               :constraint "fk_d_local_pair")))
           (cleanup
            (list (format "DROP SCHEMA IF EXISTS %s CASCADE" children)
                  (format "DROP SCHEMA IF EXISTS %s CASCADE" parents)
                  (format "DROP ROLE IF EXISTS %s" reader))))
      (unwind-protect
          (progn
            (dolist (sql cleanup) (clutch-db-query conn sql))
            (dolist (sql
                     (list
                      (format "CREATE SCHEMA %s" parents)
                      (format "CREATE SCHEMA %s" children)
                      (format "CREATE TABLE %s.pair (a INT, b INT, PRIMARY KEY (a, b))" parents)
                      (format "CREATE TABLE %s.other (id INT PRIMARY KEY)" parents)
                      (format "CREATE TABLE %s.local (id INT PRIMARY KEY)" children)
                      (format "CREATE TABLE %s.local_pair (c INT, d INT, PRIMARY KEY (c, d))" children)
                      ;; Constraint names sort in the order EXPECTED lists them.
                      (format "CREATE TABLE %s.child (x INT, y INT, o INT, l INT, p INT, q INT,
 CONSTRAINT fk_a_local FOREIGN KEY (l) REFERENCES %s.local (id),
 CONSTRAINT fk_b_other FOREIGN KEY (o) REFERENCES %s.other (id),
 CONSTRAINT fk_c_pair FOREIGN KEY (x, y) REFERENCES %s.pair (a, b),
 CONSTRAINT fk_d_local_pair FOREIGN KEY (p, q) REFERENCES %s.local_pair (c, d))"
                              children children parents parents children)
                      ;; A constraint of the same name on another table.
                      (format "CREATE TABLE %s.sibling (z INT,
 CONSTRAINT fk_a_local FOREIGN KEY (z) REFERENCES %s.local (id))"
                              children children)
                      (format "CREATE ROLE %s LOGIN PASSWORD 'test'" reader)
                      (format "GRANT USAGE ON SCHEMA %s, %s TO %s"
                              parents children reader)
                      (format "GRANT SELECT ON %s.child TO %s" children reader)))
              (clutch-db-query conn sql))
            (should (equal (clutch-db-foreign-keys conn "child" children)
                           expected))
            (should (equal (clutch-db-referencing-keys conn "pair" parents)
                           `((:table "child" :schema ,children :column "x"
                              :ref-column "a" :constraint "fk_c_pair")
                             (:table "child" :schema ,children :column "y"
                              :ref-column "b" :constraint "fk_c_pair"))))
            (should (equal (clutch-db-referencing-keys conn "local" children)
                           `((:table "child" :schema ,children :column "l"
                              :ref-column "id" :constraint "fk_a_local")
                             (:table "sibling" :schema ,children :column "z"
                              :ref-column "id" :constraint "fk_a_local"))))
            (let ((reader-conn
                   (clutch-db-connect
                    'pg (plist-put (plist-put (clutch-db-test--pg-live-params)
                                              :user reader)
                                   :password "test"))))
              (unwind-protect
                  (should (equal (clutch-db-foreign-keys
                                  reader-conn "child" children)
                                 expected))
                (clutch-db-disconnect reader-conn))))
        (dolist (sql cleanup)
          (ignore-errors (clutch-db-query conn sql)))))))

(ert-deftest clutch-db-test-pg-live-stored-generated-columns-are-generated ()
  "A stored generated column should be generated, as an identity column is.
PostgreSQL refuses a value for either."
  :tags '(:db-live :pg-live)
  (clutch-db-test--with-pg conn
    (let* ((table (clutch-db-test--live-name "clutch_generated"))
           (drop-sql (format "DROP TABLE IF EXISTS %s" table)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query
             conn
             (format "CREATE TABLE %s (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
price int, doubled int GENERATED ALWAYS AS (price * 2) STORED)"
                     table))
            (cl-flet* ((detail-of (name)
                         (cl-find name (clutch-db-column-details conn table)
                                  :key (lambda (detail) (plist-get detail :name))
                                  :test #'equal))
                       (generated-p (name) (plist-get (detail-of name) :generated))
                       (read-only-p (name) (plist-get (detail-of name) :read-only)))
              (should (generated-p "id"))
              (should-not (generated-p "price"))
              (should (generated-p "doubled"))
              (should (read-only-p "id"))
              (should-not (read-only-p "price"))
              (should (read-only-p "doubled"))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-pg-live-row-identity-uses-ctid ()
  "PostgreSQL should use CTID when no logical key exists."
  :tags '(:db-live :pg-live)
  (clutch-db-test--with-pg conn
    (let* ((table (format "clutch_rowid_ctid_%d" (emacs-pid)))
           (drop-sql (format "DROP TABLE IF EXISTS %s" table)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query conn
                             (format "CREATE TABLE %s (name TEXT)" table))
            (let ((candidate (car (clutch-db-row-identity-candidates
                                   conn table))))
              (should (equal (plist-get candidate :kind) 'row-locator))
              (should (equal (plist-get candidate :name) "ctid"))
              (should (equal (plist-get candidate :select-expressions)
                             '("ctid::text")))
              (should (equal (plist-get candidate :where-sql)
                             "ctid = ?::tid"))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

;;;; Live integration tests — MongoDB

(defun clutch-db-test--mongodb-live-collection (suffix)
  "Return an isolated MongoDB live collection name using SUFFIX."
  (format "clutch_%s_%d" suffix (emacs-pid)))

(defun clutch-db-test--mongodb-live-drop-collection (conn collection)
  "Drop MongoDB COLLECTION through CONN, ignoring absence errors."
  (ignore-errors
    (mongodb-drop-collection
     (clutch-mongodb-conn-client conn)
     (clutch-mongodb-conn-database conn)
     collection)))

(defun clutch-db-test--mongodb-live-drop-database (conn database)
  "Drop MongoDB DATABASE through CONN, ignoring absence errors."
  (ignore-errors
    (mongodb-drop-database (clutch-mongodb-conn-client conn) database)))

(defun clutch-db-test--mongodb-live-set-find-failpoint (conn mode &optional data)
  "Set MongoDB find-command failpoint MODE with optional DATA through CONN."
  (mongodb-command
   (clutch-mongodb-conn-client conn)
   "admin"
   (mongodb-document
    `(("configureFailPoint" . "failCommand")
      ("mode" . ,mode)
      ,@(when data
          `(("data" . ,(mongodb-document data))))))))

(defun clutch-db-test--mongodb-live-wait-for (predicate)
  "Wait until MongoDB live PREDICATE returns non-nil."
  (with-timeout
      (5 (ert-fail "MongoDB live metadata callback did not finish"))
    (while (not (funcall predicate))
      (sit-for 0.05))))

(defun clutch-db-test--visible-result-column-indexes (result)
  "Return non-hidden column indexes for RESULT."
  (cl-loop for column in (clutch-db-result-columns result)
           for index from 0
           unless (plist-get column :hidden)
           collect index))

(defun clutch-db-test--visible-result-column-names (result)
  "Return non-hidden column names for RESULT."
  (let ((columns (clutch-db-result-columns result)))
    (mapcar (lambda (index) (plist-get (nth index columns) :name))
            (clutch-db-test--visible-result-column-indexes result))))

(defun clutch-db-test--visible-result-rows (result)
  "Return non-hidden row values for RESULT."
  (let ((indexes (clutch-db-test--visible-result-column-indexes result)))
    (mapcar (lambda (row)
              (mapcar (lambda (index) (nth index row)) indexes))
            (clutch-db-result-rows result))))

(ert-deftest clutch-db-test-mongodb-live-connect ()
  "Native MongoDB connection should return a live conn."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (should (clutch-db-live-p conn))
    (should (equal (clutch-db-display-name conn) "MongoDB"))
    (should-not (clutch-db-manual-commit-supported-p conn))
    (should-not (clutch-db-manual-commit-p conn))))

(ert-deftest clutch-db-test-mongodb-live-authinfo-profile-connect ()
  "Native MongoDB should connect through an authinfo `:profile-entry'."
  :tags '(:db-live :mongodb-live)
  (if (not (and clutch-db-test-mongodb-live-enabled
                clutch-db-test-mongodb-host
                clutch-db-test-mongodb-port
                clutch-db-test-mongodb-database))
      (ert-skip "Set MongoDB host, port, and database to enable profile live tests")
    (clutch-db-test--with-authinfo-profile-conn
        conn "mongodb-"
        (append
         (list "backend" "mongodb"
               "db-host" clutch-db-test-mongodb-host
               "port" clutch-db-test-mongodb-port
               "database" clutch-db-test-mongodb-database)
         (when clutch-db-test-mongodb-user
           (list "login" clutch-db-test-mongodb-user))
         (when clutch-db-test-mongodb-password
           (list "password" clutch-db-test-mongodb-password))
         (when clutch-db-test-mongodb-auth-database
           (list "auth-database" clutch-db-test-mongodb-auth-database)))
        nil
      (should (clutch-db-live-p conn))
      (should (eq (clutch-db-backend-key conn) 'mongodb))
      (should (equal (clutch-db-display-name conn) "MongoDB"))
      (let* ((result (clutch-db-query
                      conn "db.runCommand({ping: 1})"))
             (columns (clutch-db-result-column-names
                       (clutch-db-result-columns result)))
             (ok-pos (cl-position "ok" columns :test #'equal)))
        (should ok-pos)
        (should (= (nth ok-pos (car (clutch-db-result-rows result)))
                   1.0))))))

(ert-deftest clutch-db-test-mongodb-live-query ()
  "Native MongoDB should evaluate MQL helper commands and return document grids."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (let ((collection (clutch-db-test--mongodb-live-collection "query")))
      (unwind-protect
          (progn
            (clutch-db-test--mongodb-live-drop-collection conn collection)
            (let* ((result (clutch-db-query conn "db.runCommand({ping: 1})"))
                   (columns (clutch-db-result-column-names
                             (clutch-db-result-columns result)))
                   (ok-pos (cl-position "ok" columns :test #'equal)))
              (should ok-pos)
              (should (= (nth ok-pos (car (clutch-db-result-rows result)))
                         1.0)))
            (clutch-db-query
             conn
             (format
              (concat
               "db.getCollection(%S).insertMany(["
               "{_id: 'a', n: +1, s: 'hell\\u006f', code: 'a);b]/c', "
               "createdAt: ISODate('2024-01-02T03:04:05.678Z')},"
               "{_id: 'b', n: 2, nested: {ok: true}}"
               "])")
              collection))
            (should (member collection (clutch-db-list-tables conn)))
            (let* ((code (format
                          (concat
                           "db.getCollection(%S).find({n: {$gte: .5}}, "
                           "{_id: 1, n: 1, s: 1, nested: 1})")
                          collection))
                   (result (clutch-db-query conn code))
                   (rows (seq-sort-by #'car #'string<
                                      (clutch-db-result-rows result))))
              (should (clutch-db-result-p result))
              (should (equal (mapcar (lambda (column)
                                       (plist-get column :name))
                                     (clutch-db-result-columns result))
                             '("_id" "n" "s" "nested"
                               "clutch__document")))
              (should (plist-get (car (last (clutch-db-result-columns result)))
                                 :hidden))
              (should (plist-get (car (last (clutch-db-result-columns result)))
                                 :document-source))
              (should (= (length rows) 2))
              (should (equal (seq-take (car rows) 3) '("a" 1 "hello")))
              (should (equal (seq-take (cadr rows) 2) '("b" 2)))
              (should (equal (nth 3 (cadr rows)) "{\"ok\":true}")))
            (let* ((code (format
                          (concat
                           "db.getCollection(%S).aggregate(["
                           "{$match: {_id: {$in: ['a', 'b']}}}, "
                           "{$group: {_id: null, total: {$sum: \"$n\"}}}"
                           "], {allowDiskUse: true})"
                           ".maxTimeMS(1000)")
                          collection))
                   (result (clutch-db-query conn code))
                   (columns (mapcar (lambda (column)
                                      (plist-get column :name))
                                    (clutch-db-result-columns result)))
                   (total-pos (cl-position "total" columns :test #'equal)))
              (should total-pos)
              (should (equal (mapcar (lambda (row)
                                        (nth total-pos row))
                                      (clutch-db-result-rows result))
                             '(3))))
            (let* ((code (format
                          (concat
                           "db.getCollection(%S).find({_id: 'a'})"
                           ".explain('executionStats')")
                          collection))
                   (result (clutch-db-query conn code))
                   (columns (mapcar (lambda (column)
                                      (plist-get column :name))
                                    (clutch-db-result-columns result))))
              (should (member "queryPlanner" columns))
              (should (member "executionStats" columns)))
            (let* ((code (format
                          (concat
                           "db.getCollection(%S).find("
                           "{_id: {$gte: 'a'}}, {_id: 1, n: 1})"
                           ".sort({_id: -1})"
                           ".maxTimeMS(1000)"
                           ".allowDiskUse(true)"
                           ".skip(0)"
                           ".limit(1)")
                          collection))
                   (result (clutch-db-query conn code)))
              (should (equal (clutch-db-test--visible-result-column-names
                              result)
                             '("_id" "n")))
              (should (equal (clutch-db-test--visible-result-rows result)
                             '(("b" 2)))))
            (clutch-db-query
             conn
             (format
              (concat
               "db.getCollection(%S).updateOne("
               "{_id: 'c'}, {$set: {n: 3, group: 'upd'}}, "
               "{upsert: true});"
               "db.getCollection(%S).insertOne({_id: 'd', group: 'upd', n: 0});"
               "db.getCollection(%S).replaceOne("
               "{_id: 'd'}, {_id: 'd', group: 'replaced', n: 9});"
               "db.getCollection(%S).insertOne({_id: 'e', n: 5});"
               "db.getCollection(%S).deleteOne({_id: 'e'})")
              collection collection collection collection collection))
            (let* ((code (format
                          (concat
                           "db.getCollection(%S).find("
                           "{_id: {$in: ['c', 'd', 'e']}}, "
                           "{_id: 1, n: 1, group: 1})"
                           ".sort({_id: 1})")
                          collection))
                   (result (clutch-db-query conn code))
                   (columns (mapcar (lambda (column)
                                      (plist-get column :name))
                                    (clutch-db-result-columns result)))
                   (rows (clutch-db-result-rows result)))
              (dolist (name '("_id" "n" "group"))
                (should (member name columns)))
              (cl-labels ((cell (row name)
                            (nth (cl-position name columns :test #'equal)
                                 row)))
                (should (equal
                         (mapcar (lambda (row)
                                   (list (cell row "_id")
                                         (cell row "n")
                                         (cell row "group")))
                                        rows)
                         '(("c" 3 "upd")
                           ("d" 9 "replaced"))))))
            (let* ((code (format
                          (concat
                           "db.getCollection(%S).find("
                           "{createdAt: ISODate('2024-01-02T03:04:05.678Z')}, "
                           "{_id: 1, createdAt: 1})")
                          collection))
                   (result (clutch-db-query conn code)))
              (should (equal (clutch-db-test--visible-result-column-names
                              result)
                             '("_id" "createdAt")))
              (should (equal (clutch-db-test--visible-result-rows result)
                             '(("a" "{\"$date\":1704164645678}"))))))
        (clutch-db-test--mongodb-live-drop-collection conn collection)))))

(ert-deftest clutch-db-test-mongodb-live-update-versus-replacement ()
  "Reject replacement-shaped updates without losing existing fields."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (let* ((collection (clutch-db-test--mongodb-live-collection "update_shape"))
           (helper (format "db.getCollection(%S)" collection)))
      (unwind-protect
          (progn
            (clutch-db-query conn (concat helper ".insertOne({_id: 1, n: 1, keep: 7})"))
            (should-error
             (clutch-db-query conn (concat helper ".updateOne({_id: 1}, {n: 2})"))
             :type 'clutch-db-error)
            (should-error
             (clutch-db-query conn (concat helper ".replaceOne({_id: 1}, {$set: {n: 2}})"))
             :type 'clutch-db-error)
            (should (equal
                     (clutch-db-test--visible-result-rows
                      (clutch-db-query conn (concat helper ".findOne({_id: 1})")))
                     '((1 1 7))))
            (clutch-db-query conn (concat helper ".updateOne({_id: 1}, {$set: {n: 2}})"))
            (should (equal
                     (clutch-db-test--visible-result-rows
                      (clutch-db-query conn (concat helper ".findOne({_id: 1})")))
                     '((1 2 7))))
            (clutch-db-query conn (concat helper ".replaceOne({_id: 1}, {n: 3})"))
            (should (equal
                     (clutch-db-test--visible-result-rows
                      (clutch-db-query conn (concat helper ".findOne({_id: 1})")))
                     '((1 3))))
            (clutch-db-query conn (concat helper ".replaceOne({_id: 1}, {})"))
            (should (equal
                     (clutch-db-test--visible-result-rows
                      (clutch-db-query conn (concat helper ".findOne({_id: 1})")))
                     '((1)))))
        (clutch-db-test--mongodb-live-drop-collection conn collection)))))

(ert-deftest clutch-db-test-mongodb-live-schema ()
  "Native MongoDB metadata should expose databases, collections, and sampled keys."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (let* ((collection (clutch-db-test--mongodb-live-collection "schema"))
           (validation-collection (concat collection "_validation")))
      (unwind-protect
          (progn
            (clutch-db-test--mongodb-live-drop-collection conn collection)
            (clutch-db-test--mongodb-live-drop-collection
             conn validation-collection)
            (clutch-db-query
             conn
             (format
              (concat
               "db.getCollection(%S).insertOne({_id: 'sample-a', field: 1});"
               "db.getCollection(%S).insertOne({_id: 'sample-b', extra: true})")
              collection collection))
            (mongodb-create-index
             (clutch-mongodb-conn-client conn)
             (clutch-mongodb-conn-database conn)
             collection
             (mongodb-document '(("field" . 1)))
             (mongodb-document '(("name" . "field_idx"))))
            (clutch-db-query
             conn
             (format
              (concat
               "db.runCommand({create: %S, "
               "validator: {$jsonSchema: {bsonType: 'object', "
               "required: ['status'], "
               "properties: {status: {bsonType: 'string'}}}}, "
               "validationAction: 'error', validationLevel: 'strict'})")
              validation-collection))
            (should (member (clutch-db-current-schema conn)
                            (clutch-db-list-schemas conn)))
            (should (member collection (clutch-db-list-tables conn)))
            (let ((entries (clutch-db-list-table-entries conn)))
              (should
               (seq-some
                (lambda (entry)
                  (and (equal (plist-get entry :name) collection)
                       (equal (plist-get entry :type) "COLLECTION")))
                entries)))
            (let ((columns (clutch-db-list-columns conn collection)))
              (should (member "_id" columns))
              (should (member "field" columns))
              (should (member "extra" columns)))
            (dolist (request
                     (list (list #'clutch-db-list-tables #'clutch-db-refresh-schema-async nil)
                           (list #'clutch-db-list-columns #'clutch-db-list-columns-async (list collection))
                           (list #'clutch-db-column-details #'clutch-db-column-details-async (list collection))
                           (list #'clutch-db-list-objects #'clutch-db-list-objects-async '(indexes))))
              (pcase-let* ((`(,sync ,async ,args) request)
                           (expected (apply sync conn args))
                           (done nil) (actual nil) (failure nil))
                (should (apply async conn
                               (append args (list (lambda (value) (setq actual value done t))
                                                  (lambda (error) (setq failure error done t))))))
                (should-not done)
                (clutch-db-test--mongodb-live-wait-for (lambda () done))
                (should-not failure)
                (should (equal actual expected))))
            (let* ((indexes (clutch-db-list-objects conn 'indexes))
                   (index (seq-find
                           (lambda (entry)
                             (and (equal (plist-get entry :name) "field_idx")
                                  (equal (plist-get entry :target-table)
                                         collection)))
                           indexes)))
              (should index)
              (should (equal (clutch-db-object-details conn index)
                             '((:name "field" :position 1 :descend "ASC"))))
              (should (string-match-p
                       "\"name\":\"field_idx\""
                       (clutch-db-object-definition conn index))))
            (should (string-match-p
                     collection
                     (clutch-db-object-definition
                      conn (list :name collection :type "COLLECTION"))))
            (let ((stats (clutch-db-object-action-metadata
                          conn
                          (list :name collection :type "COLLECTION")
                          'show-stats)))
              (should (string-match-p (format "\"collection\":\"%s\""
                                              collection)
                                      stats))
              (should (string-match-p "\"count\":2" stats))
              (should (string-match-p "\"storageSize\":" stats))
              (should (string-match-p "\"totalIndexSize\":" stats))
              (should (string-match-p "\"indexSizes\"" stats)))
            (let ((validation
                   (clutch-db-object-action-metadata
                    conn
                    (list :name validation-collection :type "COLLECTION")
                    'show-validation)))
              (should (string-match-p "\"configured\":true" validation))
              (should (string-match-p "\"validationAction\":\"error\""
                                      validation))
              (should (string-match-p "\"validationLevel\":\"strict\""
                                      validation))
              (should (string-match-p "\"\\$jsonSchema\"" validation))))
        (clutch-db-test--mongodb-live-drop-collection conn collection)
        (clutch-db-test--mongodb-live-drop-collection
         conn validation-collection)))))

(ert-deftest clutch-db-test-mongodb-live-background-metadata-serializes-and-yields ()
  "Metadata serializes on one client and yields to foreground commands."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (let ((first (clutch-db-test--mongodb-live-collection "metadata_first"))
          (second (clutch-db-test--mongodb-live-collection "metadata_second"))
          results
          errors)
      (unwind-protect
          (progn
            (clutch-db-query
             conn
             (format
              (concat "db.getCollection(%S).insertOne({_id: 1, first: true});"
                      "db.getCollection(%S).insertOne({_id: 1, second: true})")
              first second))
            (clutch-db-test--mongodb-live-set-find-failpoint
             conn
             (mongodb-document '(("times" . 1)))
             '(("failCommands" . ["find"])
               ("blockConnection" . t)
               ("blockTimeMS" . 500)))
            (cl-letf (((symbol-function 'mongodb-find)
                       (lambda (&rest _) (ert-fail "Synchronous field sampling")))
                      ((symbol-function 'run-with-idle-timer)
                       (lambda (secs _repeat fn &rest args)
                         (apply #'run-at-time secs nil fn args))))
              (clutch-db-list-columns-async
               conn first
               (lambda (columns) (push (cons first columns) results))
               (lambda (message) (push message errors)))
              (clutch-db-list-columns-async
               conn second
               (lambda (columns) (push (cons second columns) results))
               (lambda (message) (push message errors)))
              (clutch-db-test--mongodb-live-wait-for
               (lambda () (= (+ (length results) (length errors)) 2))))
            (should-not errors)
            (should (= (length results) 2))
            (clutch-db-test--mongodb-live-set-find-failpoint
             conn (mongodb-document '(("times" . 2)))
             '(("failCommands" . ["listIndexes"]) ("blockConnection" . t) ("blockTimeMS" . 100)))
            (let ((fetch (symbol-function 'mongodb-list-indexes-async))
                  (sent 0) done failure)
              (cl-letf (((symbol-function 'mongodb-list-indexes-async)
                         (lambda (&rest args) (cl-incf sent) (apply fetch args))))
                (clutch-db-list-objects-async conn 'indexes (lambda (_) (setq done t))
                                              (lambda (error) (setq failure error done t)))
                (clutch-db-test--mongodb-live-wait-for (lambda () (> sent 0)))
                (clutch--run-db-query conn "db.runCommand({ping: 1})")
                ;; The remaining metadata requests yield at this boundary.
                (should (= sent 1))
                (should-not done)
                (clutch-db-test--mongodb-live-wait-for (lambda () done))
                (should-not failure))))
        (ignore-errors
          (clutch-db-test--mongodb-live-set-find-failpoint conn "off"))
        (clutch-db-test--mongodb-live-drop-collection conn first)
        (clutch-db-test--mongodb-live-drop-collection conn second)))))

(ert-deftest clutch-db-test-mongodb-live-failed-column-load-waits-for-refresh ()
  "Failed deferred column metadata should not retry before schema refresh."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (let ((collection (clutch-db-test--mongodb-live-collection "metadata_retry")))
      (unwind-protect
          (progn
            (clutch-db-query
             conn
             (format "db.getCollection(%S).insertOne({_id: 1, value: 2})"
                     collection))
            (let ((clutch--schema-cache (make-hash-table :test 'eq))
                  (clutch--table-metadata-cache (make-hash-table :test 'eq))
                  (clutch--metadata-ticket-counter 0)
                  (clutch--metadata-state-changed-hook nil)
                  (schema (make-hash-table :test 'equal)))
                (puthash collection nil schema)
                (puthash conn schema clutch--schema-cache)
                (clutch-db-test--mongodb-live-set-find-failpoint
                 conn
                 (mongodb-document '(("times" . 2)))
                 '(("failCommands" . ["find"])
                   ("errorCode" . 13)))
                (cl-letf (((symbol-function 'run-with-idle-timer)
                           (lambda (secs _repeat fn &rest args)
                             (apply #'run-at-time secs nil fn args))))
                  (should (clutch--ensure-columns-async conn schema collection))
                  (clutch-db-test--mongodb-live-wait-for
                   (lambda ()
                     (eq (plist-get
                          (clutch--metadata-status
                           conn collection :columns-status)
                          :state)
                         'failed)))
                  (should-not
                   (clutch--ensure-columns-async conn schema collection)))))
        (ignore-errors
          (clutch-db-test--mongodb-live-set-find-failpoint conn "off"))
        (clutch-db-test--mongodb-live-drop-collection conn collection)))))

(ert-deftest clutch-db-test-mongodb-live-set-current-schema ()
  "Native MongoDB schema switching should change the target database."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (let ((original (clutch-db-current-schema conn))
          (schema (format "%s_switch_%d"
                          clutch-db-test-mongodb-database
                          (emacs-pid)))
          (collection "clutch_switch"))
      (unwind-protect
          (progn
            (clutch-db-set-current-schema conn schema)
            (should (equal (clutch-db-current-schema conn) schema))
            (clutch-db-query
             conn
             (format "db.getCollection(%S).insertOne({_id: 'ok'})" collection))
            (should (member collection (clutch-db-list-tables conn))))
        (clutch-db-test--mongodb-live-drop-database conn schema)
        (clutch-db-set-current-schema conn original)))))

(ert-deftest clutch-db-test-mongodb-live-switched-params-lead-back-there ()
  "A MongoDB connection with the switched parameters should work in that database.
A :url naming a database won over the :database the switch wrote, so the
automatic reconnect worked in the URL's database again."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (let ((other (format "%s_restore_%d" clutch-db-test-mongodb-database (emacs-pid))))
      (unwind-protect
          (progn
            (clutch-db-set-current-schema conn other)
            (let ((reopened (clutch-db-connect
                             'mongodb
                             (clutch-db-update-namespace-params
                              conn (clutch-db-test--mongodb-live-params)))))
              (unwind-protect
                  (progn
                    (should (equal (clutch-db-current-schema reopened) other))
                    (clutch-db-query
                     reopened "db.getCollection(\"restored\").insertOne({_id: 1})")
                    (should (member "restored" (clutch-db-list-tables conn))))
                (clutch-db-disconnect reopened))))
        (clutch-db-test--mongodb-live-drop-database conn other)))))

(ert-deftest clutch-db-test-mongodb-live-error ()
  "Native MongoDB query errors should signal `clutch-db-error'."
  :tags '(:db-live :mongodb-live)
  (clutch-db-test--with-mongodb conn
    (should-error (clutch-db-query conn "db.getCollection(")
                  :type 'clutch-db-error)
    (let ((collection (clutch-db-test--mongodb-live-collection "error")))
      (unwind-protect
          (progn
            (clutch-db-test--mongodb-live-drop-collection conn collection)
            (clutch-db-query
             conn
             (format
              "db.getCollection(%S).insertOne({_id: 'dup'})"
              collection))
            (let ((err (should-error
                        (clutch-db-query
                         conn
                         (format
                          "db.getCollection(%S).insertOne({_id: 'dup'})"
                          collection))
                        :type 'clutch-db-error)))
              (should (string-match-p
                       "\\(DuplicateKey\\|duplicate key\\|E11000\\)"
                       (error-message-string err)))))
        (clutch-db-test--mongodb-live-drop-collection conn collection)))))

(ert-deftest clutch-db-test-redis-live-connect ()
  "Redis connection should return a live key/value conn."
  :tags '(:db-live :redis-live)
  (clutch-db-test--with-redis conn
    (should (clutch-db-live-p conn))
    (should (eq (clutch-db-backend-key conn) 'redis))
    (should (equal (clutch-db-display-name conn) "Redis"))
    (should (equal (clutch-db-current-schema conn)
                   (format "%s" clutch-db-test-redis-database)))))

(ert-deftest clutch-db-test-redis-live-authinfo-profile-connect ()
  "Redis should connect through an authinfo `:profile-entry'."
  :tags '(:db-live :redis-live)
  (if (not (clutch-db-test--redis-live-configured-p))
      (ert-skip "Set Redis host and port to enable profile live tests")
    (clutch-db-test--with-authinfo-profile-conn
        conn "redis-"
        (append
         (list "backend" "redis"
               "db-host" clutch-db-test-redis-host
               "port" clutch-db-test-redis-port
               "database" clutch-db-test-redis-database)
         (when clutch-db-test-redis-user
           (list "login" clutch-db-test-redis-user))
         (when clutch-db-test-redis-password
           (list "password" clutch-db-test-redis-password)))
        nil
      (should (clutch-db-live-p conn))
      (should (eq (clutch-db-backend-key conn) 'redis))
      (should (equal (clutch-db-current-schema conn)
                     (format "%s" clutch-db-test-redis-database))))))

(ert-deftest clutch-db-test-redis-live-query ()
  "Redis commands should render through Clutch result grids."
  :tags '(:db-live :redis-live)
  (clutch-db-test--with-redis conn
    (let ((string-key (clutch-db-test--redis-live-key "string"))
          (hash-key (clutch-db-test--redis-live-key "hash"))
          (list-key (clutch-db-test--redis-live-key "list"))
          (stream (clutch-db-test--redis-live-key "orders")))
      (unwind-protect
          (progn
            (should (equal
                     (clutch-db-result-rows
                      (clutch-db-query conn (format "SET %S hello" string-key)))
                     '(("OK"))))
            (should (equal
                     (clutch-db-result-rows
                      (clutch-db-query conn (format "GET %S" string-key)))
                     '(("hello"))))
            (clutch-db-query conn (format "HSET %S name Ada tier pro" hash-key))
            (let ((result (clutch-db-query conn (format "HGETALL %S" hash-key))))
              (should (equal (clutch-db-result-column-names
                              (clutch-db-result-columns result))
                             '("field" "value")))
              (should (member '("name" "Ada") (clutch-db-result-rows result)))
              (should (member '("tier" "pro") (clutch-db-result-rows result))))
            (clutch-db-query conn (format "RPUSH %S a b" list-key))
            (should (equal
                     (clutch-db-result-rows
                      (clutch-db-query conn (format "LRANGE %S 0 -1" list-key)))
                     '((0 "a") (1 "b"))))
            (clutch-db-query conn (format "XADD %S 1-0 order_id 42 status paid" stream))
            (let* ((query (clutch-db-object-browse-query conn (list :name stream)))
                   (rows (clutch-db-result-rows (clutch-db-query conn query))))
              (should (equal (json-parse-string (cadar rows))
                             ["1-0" ["order_id" "42" "status" "paid"]]))))
        (ignore-errors
          (clutch-db-query conn (format "DEL %S %S %S %S"
                                        string-key hash-key list-key stream)))))))

(ert-deftest clutch-db-test-redis-live-select-switches-the-database ()
  "A Redis SELECT should move the connection and its parameters to its database.
The connection went on reporting the database it was opened with, and its
parameters reopened that database."
  :tags '(:db-live :redis-live)
  (clutch-db-test--with-redis conn
    (let ((key (clutch-db-test--redis-live-key "select")))
      (unwind-protect
          (progn
            (clutch-db-query conn "SELECT 1")
            (clutch-db-query conn (format "SET %S one" key))
            (should (equal (clutch-db-current-schema conn) "1"))
            (let ((reopened (clutch-db-connect
                             'redis
                             (clutch-db-update-namespace-params
                              conn (clutch-db-test--redis-live-params)))))
              (unwind-protect
                  (should (equal (clutch-db-result-rows
                                  (clutch-db-query reopened (format "GET %S" key)))
                                 '(("one"))))
                (clutch-db-disconnect reopened))))
        (ignore-errors (clutch-db-query conn (format "DEL %S" key)))))))

(ert-deftest clutch-db-test-redis-live-schema ()
  "Redis metadata should expose keys as KEY objects."
  :tags '(:db-live :redis-live)
  (clutch-db-test--with-redis conn
    (let ((hash-key (clutch-db-test--redis-live-key "schema")))
      (unwind-protect
          (progn
            (clutch-db-query conn (format "HSET %S field value" hash-key))
            (should (member hash-key (clutch-db-list-tables conn)))
            (let ((entry (seq-find
                          (lambda (candidate)
                            (equal (plist-get candidate :name) hash-key))
                          (clutch-db-list-table-entries conn))))
              (should entry)
              (should (equal (plist-get entry :type) "KEY"))
              (should-not (plist-get entry :value-type))
              (should (equal
                       (plist-get
                        (clutch-db-object-entry-metadata conn entry)
                        :value-type)
                       "HASH"))
              (let ((clutch-redis-browse-limit 1))
                (should (equal (clutch-db-object-browse-query conn entry)
                               (format "HRANDFIELD %S 1 WITHVALUES" hash-key)))
                (should (= (length
                            (clutch-db-result-rows
                             (clutch-db-query
                              conn (clutch-db-object-browse-query conn entry))))
                           1)))
              (let ((details (clutch-db-object-details conn entry)))
                (should (member '("Type" . "hash") details))
                (should (member '("Exists" . "yes") details)))))
        (ignore-errors
          (clutch-db-query conn (format "DEL %S" hash-key)))))))

(ert-deftest clutch-db-test-redis-live-error ()
  "Redis command errors should signal `clutch-db-error'."
  :tags '(:db-live :redis-live)
  (clutch-db-test--with-redis conn
    (let ((string-key (clutch-db-test--redis-live-key "error")))
      (unwind-protect
          (progn
            (clutch-db-query conn (format "SET %S hello" string-key))
            (should-error
             (clutch-db-query conn (format "LRANGE %S 0 -1" string-key))
             :type 'clutch-db-error))
        (ignore-errors
          (clutch-db-query conn (format "DEL %S" string-key)))))))

;;;; Live integration tests — JDBC / Oracle
;;
;; Oracle is the primary JDBC target for clutch.  These tests verify:
;;   • agent start-up and basic query round-trip
;;   • manual-commit mode (Oracle default, matches DataGrip behaviour)
;;   • explicit COMMIT and ROLLBACK RPCs
;;   • schema introspection via DatabaseMetaData
;;
;; To enable: set `clutch-db-test-jdbc-oracle-password' and point
;; `clutch-jdbc-agent-dir' at a directory that contains the jar and a
;; drivers/ subdirectory with ojdbc11.jar (or equivalent).
;;
;; Quick local setup (OrbStack):
;;   docker run -d --name clutch-oracle -e ORACLE_PASSWORD=test \
;;     -p 1521:1521 gvenzl/oracle-free:slim-faststart

(defvar clutch-db-test-jdbc-oracle-host "127.0.0.1"
  "Host for Oracle JDBC live tests.")
(defvar clutch-db-test-jdbc-oracle-port 1521
  "Port for Oracle JDBC live tests.")
(defvar clutch-db-test-jdbc-oracle-user "system"
  "User for Oracle JDBC live tests.")
(defvar clutch-db-test-jdbc-oracle-password nil
  "Password for Oracle JDBC live tests.  Non-nil enables the :jdbc-live suite.")
(defvar clutch-db-test-jdbc-oracle-service "freepdb1"
  "Service name for Oracle JDBC live tests (gvenzl/oracle-free default).")

(defvar clutch-db-test-jdbc-mssql-host "127.0.0.1"
  "Host for SQL Server JDBC live tests.")
(defvar clutch-db-test-jdbc-mssql-port 1433
  "Port for SQL Server JDBC live tests.")
(defvar clutch-db-test-jdbc-mssql-user "sa"
  "User for SQL Server JDBC live tests.")
(defvar clutch-db-test-jdbc-mssql-password nil
  "Password for SQL Server JDBC live tests.  Non-nil enables the :mssql-live suite.")
(defvar clutch-db-test-jdbc-mssql-database "master"
  "Database name for SQL Server JDBC live tests.")

(defvar clutch-db-test-jdbc-clickhouse-host "127.0.0.1"
  "Host for ClickHouse JDBC live tests.")
(defvar clutch-db-test-jdbc-clickhouse-port 8123
  "Port for ClickHouse JDBC live tests.")
(defvar clutch-db-test-jdbc-clickhouse-user "default"
  "User for ClickHouse JDBC live tests.")
(defvar clutch-db-test-jdbc-clickhouse-password nil
  "Password for ClickHouse JDBC live tests.
Non-nil enables the :clickhouse-live suite.")
(defvar clutch-db-test-jdbc-clickhouse-database "default"
  "Database name for ClickHouse JDBC live tests.")

(defvar clutch-db-test-sql-interface-mongodb-url nil
  "JDBC URL for MongoDB SQL Interface live tests.")
(defvar clutch-db-test-sql-interface-mongodb-host nil
  "Host for MongoDB SQL Interface live tests.")
(defvar clutch-db-test-sql-interface-mongodb-port 27017
  "Port for MongoDB SQL Interface live tests.")
(defvar clutch-db-test-sql-interface-mongodb-user nil
  "User for MongoDB SQL Interface live tests.")
(defvar clutch-db-test-sql-interface-mongodb-password nil
  "Password for MongoDB SQL Interface live tests.")
(defvar clutch-db-test-sql-interface-mongodb-database nil
  "Query database for MongoDB SQL Interface live tests.
Non-nil, together with URL or host, enables the :sql-interface-mongodb-live suite.")
(defvar clutch-db-test-sql-interface-mongodb-auth-database nil
  "Optional auth database for structured MongoDB SQL Interface live test URLs.")
(defvar clutch-db-test-sql-interface-mongodb-props nil
  "Additional JDBC properties for MongoDB SQL Interface live tests.")

(defun clutch-db-test--sql-interface-mongodb-live-configured-p ()
  "Return non-nil when MongoDB SQL Interface live connection data is configured."
  (and clutch-db-test-sql-interface-mongodb-database
       (or clutch-db-test-sql-interface-mongodb-url
           clutch-db-test-sql-interface-mongodb-host)))

(defun clutch-db-test--sql-interface-mongodb-live-params ()
  "Return connection params for MongoDB SQL Interface live tests."
  (let ((params (if clutch-db-test-sql-interface-mongodb-url
                    (list :url clutch-db-test-sql-interface-mongodb-url)
                  (list :host clutch-db-test-sql-interface-mongodb-host
                        :port clutch-db-test-sql-interface-mongodb-port))))
    (setq params
          (plist-put params :database clutch-db-test-sql-interface-mongodb-database))
    (when clutch-db-test-sql-interface-mongodb-auth-database
      (setq params
            (plist-put params :auth-database
                       clutch-db-test-sql-interface-mongodb-auth-database)))
    (when clutch-db-test-sql-interface-mongodb-user
      (setq params (plist-put params :user clutch-db-test-sql-interface-mongodb-user)))
    (when clutch-db-test-sql-interface-mongodb-password
      (setq params
            (plist-put params :password
                       clutch-db-test-sql-interface-mongodb-password)))
    (when clutch-db-test-sql-interface-mongodb-props
      (setq params (plist-put params :props clutch-db-test-sql-interface-mongodb-props)))
    (setq params (plist-put params :surface 'sql-interface))
    params))

(defmacro clutch-db-test--with-oracle (var &rest body)
  "Execute BODY with VAR bound to a live Oracle JDBC connection.
Skips if `clutch-db-test-jdbc-oracle-password' is nil."
  (declare (indent 1))
  `(if (null clutch-db-test-jdbc-oracle-password)
       (ert-skip "Set clutch-db-test-jdbc-oracle-password to enable Oracle live tests")
     (require 'clutch-db-jdbc)
     (let ((,var (clutch-db-connect
                  'oracle
                  (list :host clutch-db-test-jdbc-oracle-host
                        :port clutch-db-test-jdbc-oracle-port
                        :user clutch-db-test-jdbc-oracle-user
                        :password clutch-db-test-jdbc-oracle-password
                        :database clutch-db-test-jdbc-oracle-service))))
       (unwind-protect
           (progn ,@body)
         (clutch-db-disconnect ,var)))))

(defmacro clutch-db-test--with-mssql (var &rest body)
  "Execute BODY with VAR bound to a live SQL Server JDBC connection.
Skips if `clutch-db-test-jdbc-mssql-password' is nil."
  (declare (indent 1))
  `(if (null clutch-db-test-jdbc-mssql-password)
       (ert-skip "Set clutch-db-test-jdbc-mssql-password to enable SQL Server live tests")
     (require 'clutch-db-jdbc)
     (let ((,var (clutch-db-connect
                  'sqlserver
                  (list :host clutch-db-test-jdbc-mssql-host
                        :port clutch-db-test-jdbc-mssql-port
                        :user clutch-db-test-jdbc-mssql-user
                        :password clutch-db-test-jdbc-mssql-password
                        :database clutch-db-test-jdbc-mssql-database
                        :props '(("trustServerCertificate" . "true"))))))
       (unwind-protect
           (progn ,@body)
         (clutch-db-disconnect ,var)))))

(defmacro clutch-db-test--with-clickhouse (var &rest body)
  "Execute BODY with VAR bound to a live ClickHouse JDBC connection.
Skips if `clutch-db-test-jdbc-clickhouse-password' is nil."
  (declare (indent 1))
  `(if (null clutch-db-test-jdbc-clickhouse-password)
       (ert-skip "Set clutch-db-test-jdbc-clickhouse-password to enable ClickHouse live tests")
     (require 'clutch-db-jdbc)
     (let ((,var (clutch-db-connect
                  'clickhouse
                  (list :host clutch-db-test-jdbc-clickhouse-host
                        :port clutch-db-test-jdbc-clickhouse-port
                        :user clutch-db-test-jdbc-clickhouse-user
                        :password clutch-db-test-jdbc-clickhouse-password
                        :database clutch-db-test-jdbc-clickhouse-database))))
       (unwind-protect
           (progn ,@body)
         (clutch-db-disconnect ,var)))))

(defmacro clutch-db-test--with-sql-interface-mongodb (var &rest body)
  "Execute BODY with VAR bound to a live MongoDB SQL Interface JDBC connection.
Skips unless `clutch-db-test-sql-interface-mongodb-database' and either
`clutch-db-test-sql-interface-mongodb-url' or
`clutch-db-test-sql-interface-mongodb-host' are set."
  (declare (indent 1))
  `(if (not (clutch-db-test--sql-interface-mongodb-live-configured-p))
       (ert-skip "Set clutch-db-test-sql-interface-mongodb-url/host and database to enable MongoDB SQL Interface live tests")
     (require 'clutch-db-jdbc)
     (let ((,var (clutch-db-connect
                  'mongodb
                  (clutch-db-test--sql-interface-mongodb-live-params))))
       (unwind-protect
           (progn ,@body)
         (clutch-db-disconnect ,var)))))

(ert-deftest clutch-db-test-jdbc-oracle-live-connect ()
  "Oracle JDBC connection should start the agent and return a live conn."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (should (clutch-db-live-p conn))
    (should (clutch-db-manual-commit-p conn))))

(ert-deftest clutch-db-test-jdbc-oracle-live-query ()
  "Oracle JDBC query should return correct columns and rows."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (let ((result (clutch-db-query conn "SELECT 1 AS n FROM DUAL")))
      (should (clutch-db-result-p result))
      (should (= (length (clutch-db-result-rows result)) 1)))))

(ert-deftest clutch-db-test-jdbc-oracle-live-manual-commit ()
  "Oracle JDBC commit RPC should persist DML."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (let* ((tbl (clutch-db-test--live-name "CC_TEST"))
           (drop-sql (format "DROP TABLE %s" tbl)))
      (unwind-protect
          (progn
            (ignore-errors (clutch-db-query conn drop-sql))
            (should (clutch-db-manual-commit-p conn))
            (clutch-db-query conn (format "CREATE TABLE %s (id NUMBER)" tbl))
            ;; DDL auto-commits in Oracle; subsequent DML starts a new tx.
            (clutch-db-query conn (format "INSERT INTO %s VALUES (1)" tbl))
            (clutch-db-commit conn)
            (let ((result (clutch-db-query
                           conn (format "SELECT COUNT(*) FROM %s" tbl))))
              (should (equal (caar (clutch-db-result-rows result)) "1"))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-rollback ()
  "Oracle JDBC rollback RPC should discard uncommitted DML."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (let* ((tbl (clutch-db-test--live-name "CC_RB"))
           (drop-sql (format "DROP TABLE %s" tbl)))
      (unwind-protect
          (progn
            (ignore-errors (clutch-db-query conn drop-sql))
            (clutch-db-query conn (format "CREATE TABLE %s (id NUMBER)" tbl))
            (clutch-db-query conn (format "INSERT INTO %s VALUES (1)" tbl))
            (clutch-db-rollback conn)
            (let ((result (clutch-db-query
                           conn (format "SELECT COUNT(*) FROM %s" tbl))))
              (should (equal (caar (clutch-db-result-rows result)) "0"))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-rollback-invalidates-later-savepoints ()
  "Rolling back an Oracle savepoint should invalidate later local handles."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (let* ((conn-id (clutch-jdbc-conn-conn-id conn))
           (timeout (clutch-jdbc--conn-rpc-timeout conn))
           (outer (plist-get
                   (clutch-jdbc--rpc
                    conn "create-savepoint" `((conn-id . ,conn-id)) timeout)
                   :savepoint-id))
           (inner (plist-get
                   (clutch-jdbc--rpc
                    conn "create-savepoint" `((conn-id . ,conn-id)) timeout)
                   :savepoint-id)))
      (clutch-jdbc--rpc
       conn "rollback-savepoint"
       `((conn-id . ,conn-id) (savepoint-id . ,outer))
       timeout)
      (let ((err
             (should-error
              (clutch-jdbc--rpc
               conn "release-savepoint"
               `((conn-id . ,conn-id) (savepoint-id . ,inner))
               timeout)
              :type 'clutch-db-error)))
        (should (string-match-p "Unknown savepoint id" (cadr err)))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-toggle-auto-commit ()
  "Oracle JDBC set-auto-commit RPC should toggle between manual and auto modes."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    ;; Oracle starts in manual-commit mode
    (should (clutch-db-manual-commit-p conn))
    ;; Toggle to auto-commit
    (clutch-db-set-auto-commit conn t)
    (should-not (clutch-db-manual-commit-p conn))
    ;; Toggle back to manual-commit
    (clutch-db-set-auto-commit conn nil)
    (should (clutch-db-manual-commit-p conn))))

(ert-deftest clutch-db-test-jdbc-oracle-live-schema ()
  "Oracle JDBC schema introspection should list tables and columns."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (let* ((tbl (clutch-db-test--live-name "CC_SCHEMA"))
           (drop-sql (format "DROP TABLE %s" tbl)))
      (unwind-protect
          (progn
            (ignore-errors (clutch-db-query conn drop-sql))
            (clutch-db-query conn
             (format "CREATE TABLE %s (id NUMBER PRIMARY KEY, name VARCHAR2(64))" tbl))
            (let ((tables (clutch-db-list-tables conn)))
              (should (member tbl tables)))
            (let ((cols (clutch-db-list-columns conn tbl)))
              (should (member "ID" cols))
              (should (member "NAME" cols))))
        (ignore-errors
          (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-row-identity-uses-unique-not-null ()
  "Oracle JDBC should use a non-null unique key when no primary key exists."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (let* ((tbl (clutch-db-test--live-name "CC_UID"))
           (idx (clutch-db-test--live-name "CC_UID_UQ"))
           (drop-sql (format "DROP TABLE %s" tbl)))
      (unwind-protect
          (progn
            (ignore-errors (clutch-db-query conn drop-sql))
            (clutch-db-query
             conn
             (format "CREATE TABLE %s (code VARCHAR2(32) NOT NULL, name VARCHAR2(64), CONSTRAINT %s UNIQUE (code))"
                     tbl idx))
            (let ((candidate (car (clutch-db-row-identity-candidates
                                   conn tbl))))
              (should (equal (plist-get candidate :kind) 'unique-key))
              (should (equal (plist-get candidate :name) idx))
              (should (equal (plist-get candidate :columns) '("CODE")))))
        (ignore-errors
          (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-row-identity-falls-back-to-rowid ()
  "Oracle JDBC should use ROWID to update a table without a logical key."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (let* ((tbl (clutch-db-test--live-name "CC_ROWID"))
           (drop-sql (format "DROP TABLE %s" tbl)))
      (unwind-protect
          (progn
            (ignore-errors (clutch-db-query conn drop-sql))
            (clutch-db-query conn
                             (format "CREATE TABLE %s (name VARCHAR2(64))"
                                     tbl))
            (clutch-db-query conn
                             (format "INSERT INTO %s (name) VALUES ('before')"
                                     tbl))
            (let ((candidate (car (clutch-db-row-identity-candidates
                                   conn tbl))))
              (should (equal (plist-get candidate :kind) 'row-locator))
              (should (equal (plist-get candidate :name) "ROWID"))
              (should (equal (plist-get candidate :select-expressions)
                             '("ROWID")))
              (should (equal (plist-get candidate :where-sql) "ROWID = ?")))
            (let* ((rows (clutch-db-result-rows
                          (clutch-db-query
                           conn
                           (format "SELECT ROWID, name FROM %s" tbl))))
                   (rowid (caar rows))
                   (update-result
                    (clutch-db-execute-params
                     conn
                     (format "UPDATE %s SET name = ? WHERE ROWID = ?" tbl)
                     (list "after" rowid))))
              (should (equal (cadar rows) "before"))
              (should (equal (clutch-db-result-affected-rows update-result)
                             1))
              (should (equal (clutch-db-result-rows
                              (clutch-db-query
                               conn
                               (format "SELECT name FROM %s WHERE ROWID = '%s'"
                                       tbl rowid)))
                             '(("after"))))))
        (ignore-errors
          (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-cancel-keeps-connection-usable ()
  "Oracle JDBC cancel should interrupt the query and keep the session usable."
  :tags '(:db-live :jdbc-live :oracle-live)
  (clutch-db-test--with-oracle conn
    (clutch-db-test--with-oracle observer
      (let* ((rows "SELECT LEVEL n FROM DUAL CONNECT BY LEVEL <= 5000")
             (sql (format "SELECT /* %s */ SUM(MOD(a.n*b.n, 97)) FROM (%s) a CROSS JOIN (%s) b"
                          (clutch-db-test--live-name "clutch_cancel") rows rows))
             (running-sql
              (concat "SELECT 1 FROM v$session s JOIN v$sql q ON q.sql_id = s.sql_id"
                      " WHERE s.status = 'ACTIVE' AND s.sql_exec_start IS NOT NULL"
                      " AND q.sql_text = '" sql "'"))
             outcome)
        (should (clutch-db-query-async
                 conn sql (lambda (result error) (setq outcome (list result error)))))
        ;; Let Oracle enter the statement before testing the driver's cancel.
        (with-timeout (5 (ert-fail "Oracle did not start the query"))
          (while (not (clutch-db-result-rows (clutch-db-query observer running-sql)))
            (should-not outcome)
            (sleep-for 0.05)))
        (should (clutch-db-interrupt-query conn))
        (with-timeout (15 (ert-fail "Oracle did not return a query outcome"))
          (while (not outcome)
            (accept-process-output nil 0.05)))
        (should-not (car outcome))
        (should (eq (car (cadr outcome)) 'clutch-db-error))
        (let ((diag (plist-get (clutch-db-error-details conn) :diag)))
          (should (equal (plist-get diag :category) "cancel"))
          (should (equal (plist-get diag :vendor-code) 1013)))
        (let ((result (clutch-db-query conn "SELECT 42 AS answer FROM DUAL")))
          (should (equal (caar (clutch-db-result-rows result)) "42")))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-wire-error-diagnostics ()
  "Oracle wire errors carry request identity, diagnostics and opt-in debug data."
  :tags '(:db-live :jdbc-live :oracle-live)
  (pcase-dolist (`(,op ,debug-mode)
                 '(("execute" nil) ("execute" t) ("set-current-schema" nil)))
    (ert-info ((format "%s debug=%s" op debug-mode))
      (let ((clutch-debug-mode debug-mode))
        (clutch-db-test--with-oracle conn
          (let* ((schema-p (equal op "set-current-schema"))
                 (token (clutch-db-test--live-name
                         (if schema-p "MISSING_SCHEMA" "definitely_missing")))
                 (request-id
                  (clutch-jdbc--send
                   op `((conn-id . ,(clutch-jdbc-conn-conn-id conn))
                        ,@(if schema-p
                              `((schema . ,token))
                            `((sql . ,(format "SELECT %s FROM DUAL" token))
                              (fetch-size . ,clutch-jdbc-fetch-size))))))
                 (response (clutch-jdbc--recv-response
                            request-id (clutch-jdbc--conn-rpc-timeout conn) op))
                 (diag (plist-get response :diag)))
            (should-not (eq t (plist-get response :ok)))
            (should (equal (plist-get diag :op) op))
            (should (= (plist-get diag :request-id) request-id))
            (should (= (plist-get diag :conn-id) (clutch-jdbc-conn-conn-id conn)))
            (should (equal (plist-get diag :category)
                           (if schema-p "metadata" "query")))
            (if schema-p
                (let* ((context (plist-get diag :context))
                       (generated-sql (plist-get context :generated-sql)))
                  (should (equal (plist-get context :schema) token))
                  (should (string-match-p "ALTER SESSION SET CURRENT_SCHEMA" generated-sql))
                  (should (string-match-p token generated-sql)))
              (should (string-match-p
                       (upcase token) (upcase (plist-get diag :raw-message)))))
            (when debug-mode
              (let ((debug (plist-get response :debug)))
                (should (stringp (plist-get debug :stack-trace)))
                (should (string-match-p "java\\.sql\\." (plist-get debug :stack-trace)))
                (should (= (plist-get (plist-get debug :request-context) :fetch-size)
                           clutch-jdbc-fetch-size))))
            (should (equal (clutch-db-result-rows
                            (clutch-db-query conn "SELECT 42 AS answer FROM DUAL"))
                           '(("42"))))))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-error-details ()
  "Oracle query and schema errors stay on their connection, which remains usable."
  :tags '(:db-live :jdbc-live :oracle-live)
  (pcase-dolist (`(,op ,debug-mode)
                 '(("execute" nil) ("execute" t) ("set-current-schema" nil)))
    (ert-info ((format "%s debug=%s" op debug-mode))
      (let ((clutch-debug-mode debug-mode)
            (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq)))
        (clutch-db-test--with-oracle conn
          (let* ((schema-p (equal op "set-current-schema"))
                 (token (clutch-db-test--live-name
                         (if schema-p "MISSING_SCHEMA" "definitely_missing")))
                 (err (should-error
                       (if schema-p
                           (clutch-db-set-current-schema conn token)
                         (clutch-db-query conn (format "SELECT %s FROM DUAL" token)))
                       :type 'clutch-db-error))
                 (details (clutch-db-error-details conn))
                 (diag (plist-get details :diag)))
            (should (stringp (cadr err)))
            (should (equal (plist-get diag :op) op))
            (should (= (plist-get diag :conn-id) (clutch-jdbc-conn-conn-id conn)))
            (should (equal (plist-get diag :category)
                           (if schema-p "metadata" "query")))
            (if schema-p
                (let* ((context (plist-get diag :context))
                       (generated-sql (plist-get context :generated-sql)))
                  (should (equal (plist-get context :schema) token))
                  (should (string-match-p "ALTER SESSION SET CURRENT_SCHEMA" generated-sql))
                  (should (string-match-p token generated-sql)))
              (should (string-match-p
                       (upcase token) (upcase (plist-get diag :raw-message)))))
            (when debug-mode
              (let ((debug (plist-get details :debug)))
                (should (stringp (plist-get debug :stack-trace)))
                (should (string-match-p "java\\.sql\\." (plist-get debug :stack-trace)))))
            (should (equal (clutch-db-result-rows
                            (clutch-db-query conn "SELECT 43 AS answer FROM DUAL"))
                           '(("43"))))))))))

(ert-deftest clutch-db-test-jdbc-oracle-live-low-priv-completion ()
  "Oracle JDBC low-privilege users should still get table completion and discovery."
  :tags '(:db-live :jdbc-live :oracle-live)
  (if (null clutch-db-test-jdbc-oracle-password)
      (ert-skip "Set clutch-db-test-jdbc-oracle-password to enable Oracle live tests")
    (require 'clutch-db-jdbc)
    (let* ((admin (clutch-db-connect
                   'oracle
                   (list :host clutch-db-test-jdbc-oracle-host
                         :port clutch-db-test-jdbc-oracle-port
                         :user clutch-db-test-jdbc-oracle-user
                         :password clutch-db-test-jdbc-oracle-password
                         :database clutch-db-test-jdbc-oracle-service)))
           (user (clutch-db-test--live-name "CCLP"))
           (password "CcLowpriv123")
           (table-name (clutch-db-test--live-name "CC_LOWPRIV_TABLE")))
      (unwind-protect
          (progn
            (clutch-db-query
             admin
             (format "CREATE USER %s IDENTIFIED BY %s" user password))
            (clutch-db-query
             admin
             (format "GRANT CREATE SESSION, CREATE TABLE, UNLIMITED TABLESPACE TO %s"
                     user))
            (let ((conn (clutch-db-connect
                         'oracle
                         (list :host clutch-db-test-jdbc-oracle-host
                               :port clutch-db-test-jdbc-oracle-port
                               :user user
                               :password password
                               :database clutch-db-test-jdbc-oracle-service))))
              (unwind-protect
                  (progn
                    (clutch-db-query
                     conn
                     (format "CREATE TABLE %s (id NUMBER PRIMARY KEY)" table-name))
                    (let ((tables (clutch-db-complete-tables conn "CC_LOW")))
                      (should (member table-name tables)))
                    (let ((entries (clutch-db-search-table-entries conn "CC_LOW")))
                      (should
                       (seq-some
                        (lambda (entry)
                          (and (equal (plist-get entry :name) table-name)
                               (equal (plist-get entry :schema) user)))
                        entries))))
                (clutch-db-disconnect conn))))
        (ignore-errors
          (clutch-db-query admin (format "DROP USER %s CASCADE" user)))
        (clutch-db-disconnect admin)))))

(ert-deftest clutch-db-test-jdbc-mssql-live-connect ()
  "SQL Server JDBC connection should return a live conn."
  :tags '(:db-live :jdbc-live :mssql-live)
  (clutch-db-test--with-mssql conn
    (should (clutch-db-live-p conn))
    (should (equal (clutch-db-display-name conn) "SQL Server"))))

(ert-deftest clutch-db-test-jdbc-mssql-live-query ()
  "SQL Server should return rows and report a database switch even on error."
  :tags '(:db-live :jdbc-live :mssql-live)
  (clutch-db-test--with-mssql conn
    (let ((sql "SELECT 1 AS n, CAST('09:30:17.120000' AS TIME(6)) AS starts_at"))
      (should (equal (clutch-db-result-rows (clutch-db-query conn sql))
                     '((1 "09:30:17.12")))))
    (should-error (clutch-db-query conn "USE tempdb; THROW 50000, 'after USE', 1")
                  :type 'clutch-db-error)
    (should (equal (clutch-db-database conn) "tempdb"))
    (clutch-db-query conn "USE master; SET NOEXEC ON")
    (clutch-db-query conn "SET NOEXEC OFF")
    (should (equal (clutch-db-database conn) "master"))))

(ert-deftest clutch-db-test-jdbc-mssql-live-release-invalidates-later-savepoints ()
  "Releasing a SQL Server savepoint should invalidate later local handles."
  :tags '(:db-live :jdbc-live :mssql-live)
  (clutch-db-test--with-mssql conn
    (clutch-db-set-auto-commit conn nil)
    (let* ((conn-id (clutch-jdbc-conn-conn-id conn))
           (timeout (clutch-jdbc--conn-rpc-timeout conn))
           (outer (plist-get
                   (clutch-jdbc--rpc
                    conn "create-savepoint" `((conn-id . ,conn-id)) timeout)
                   :savepoint-id))
           (inner (plist-get
                   (clutch-jdbc--rpc
                    conn "create-savepoint" `((conn-id . ,conn-id)) timeout)
                   :savepoint-id)))
      (clutch-jdbc--rpc
       conn "release-savepoint"
       `((conn-id . ,conn-id) (savepoint-id . ,outer))
       timeout)
      (let ((err
             (should-error
              (clutch-jdbc--rpc
               conn "release-savepoint"
               `((conn-id . ,conn-id) (savepoint-id . ,inner))
               timeout)
              :type 'clutch-db-error)))
        (should (string-match-p "Unknown savepoint id" (cadr err)))))))

(ert-deftest clutch-db-test-jdbc-mssql-live-primary-key-and-parameterized-update ()
  "Read a SQL Server primary key and update a row with bound parameters."
  :tags '(:db-live :jdbc-live :mssql-live)
  (clutch-db-test--with-mssql conn
    (let* ((tbl (clutch-db-test--live-name "cc_mssql_flow"))
           (drop-sql (format "DROP TABLE IF EXISTS %s" tbl)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query
             conn
             (format "CREATE TABLE %s (id INT NOT NULL PRIMARY KEY, name NVARCHAR(32))"
                     tbl))
            (clutch-db-query
             conn
             (format "INSERT INTO %s (id, name) VALUES (3, 'before')"
                     tbl))
            (should (equal (clutch-db-primary-key-columns conn tbl) '("id")))
            (let ((update-result
                   (clutch-db-execute-params
                    conn
                    (format "UPDATE %s SET name = ? WHERE id = ?" tbl)
                    '("after" 3))))
              (should (= (clutch-db-result-affected-rows update-result) 1))
              (should (equal (clutch-db-result-rows
                              (clutch-db-query
                               conn
                               (format "SELECT name FROM %s WHERE id = 3" tbl)))
                             '(("after"))))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-jdbc-mssql-live-schema ()
  "SQL Server JDBC schema introspection should return table entries."
  :tags '(:db-live :jdbc-live :mssql-live)
  (clutch-db-test--with-mssql conn
    (let ((entries (clutch-db-list-table-entries conn)))
      (should (listp entries))
      (should (> (length entries) 0)))))

(ert-deftest clutch-db-test-jdbc-mssql-live-metadata-of-a-table-in-another-schema ()
  "SQL Server JDBC metadata should describe the table that its schema names.
The columns of every table of the same name answered for it, and a foreign
key into another schema lost that schema."
  :tags '(:db-live :jdbc-live :mssql-live)
  (clutch-db-test--with-mssql conn
    (let* ((schema (clutch-db-test--live-name "cc_alt"))
           (table (clutch-db-test--live-name "cc_people"))
           (parents (clutch-db-test--live-name "cc_parents"))
           (key (clutch-db-test--live-name "cc_fk"))
           (drops (list (format "DROP TABLE IF EXISTS %s.%s" schema table)
                        (format "DROP TABLE IF EXISTS %s.%s" schema parents)
                        (format "DROP TABLE IF EXISTS dbo.%s" table)
                        (format "DROP SCHEMA IF EXISTS %s" schema))))
      (unwind-protect
          (progn
            (clutch-db-query conn (format "CREATE SCHEMA %s" schema))
            (clutch-db-query
             conn (format "CREATE TABLE dbo.%s (id INT PRIMARY KEY, name NVARCHAR(32))"
                          table))
            (clutch-db-query
             conn (format "CREATE TABLE %s.%s (id INT PRIMARY KEY)" schema parents))
            (clutch-db-query
             conn (format "CREATE TABLE %s.%s (id INT PRIMARY KEY, parent_id INT, CONSTRAINT %s FOREIGN KEY(parent_id) REFERENCES %s.%s (id))"
                          schema table key schema parents))
            (should (equal (mapcar (lambda (column) (plist-get column :name))
                                   (clutch-db-column-details conn table schema))
                           '("id" "parent_id")))
            (let* ((synonym (concat schema ".people_syn"))
                   (case-insensitive (equal 1 (caar (clutch-db-result-rows
                                              (clutch-db-query conn "SELECT CASE WHEN N'É' = N'é' THEN 1 ELSE 0 END"))))))
              (push (concat "DROP SYNONYM IF EXISTS " synonym) drops)
              (clutch-db-query conn (format "CREATE SYNONYM %s FOR %s.%s" synonym schema table))
              (clutch-db-query conn (format "ALTER TABLE %s.%s ADD %s" schema table
                                            (if case-insensitive "[État] INT" "[État] INT, [état] INT")))
              (should (equal (clutch-db-resolve-column-names conn '("État" "état") synonym)
                             (list (cons "État" "État") (cons "état" (if case-insensitive "État" "état")))))
              (should-error (clutch-db-resolve-column-names conn '("no_such_column") synonym)
                            :type 'clutch-db-error)
              (let (async-outcome)
                (should (clutch-db-resolve-column-names-async
                         conn '("no_such_column") synonym
                         (lambda (pairs &optional err)
                           (setq async-outcome (list pairs err)))))
                (with-timeout (30 (error "No async resolve outcome"))
                  (while (not async-outcome)
                    (accept-process-output nil 0.05)))
                (should-not (car async-outcome))
                (should (stringp (cadr async-outcome)))))
            (should (equal (clutch-db-foreign-keys conn table schema)
                           `(("parent_id" :ref-table ,parents :ref-column "id"
                              :ref-schema ,schema :constraint ,key)))))
        (dolist (sql drops)
          (ignore-errors (clutch-db-query conn sql)))))))

(defun clutch-db-test--query-async-outcome (conn sql)
  "Run SQL on CONN without blocking and return its (RESULT ERROR) outcome."
  (let (outcome)
    (should (clutch-db-query-async conn sql
                                   (lambda (result error)
                                     (setq outcome (list result error)))))
    (with-timeout (30 (error "No outcome for %s" sql))
      (while (not outcome)
        (accept-process-output nil 0.05)))
    outcome))

(ert-deftest clutch-db-test-jdbc-mssql-live-statement-limits ()
  "Only the RPC budget or a configured limit should stop a long statement.
A request Emacs waits for times out inside the RPC budget, while a
statement nothing waits for keeps its own limit."
  :tags '(:db-live :jdbc-live :mssql-live)
  (let ((clutch-jdbc-rpc-timeout-seconds 6)
        (clutch-query-timeout-seconds 30))
    (clutch-db-test--with-mssql conn
      ;; The budget is the RPC timeout less five seconds.
      (should-error (clutch-db-query conn "WAITFOR DELAY '00:00:03'")
                    :type 'clutch-db-error)
      (should-not (cadr (clutch-db-test--query-async-outcome
                         conn "WAITFOR DELAY '00:00:03'")))))
  (let ((clutch-query-timeout-seconds 1))
    (clutch-db-test--with-mssql conn
      (should (cadr (clutch-db-test--query-async-outcome
                     conn "WAITFOR DELAY '00:00:03'"))))))

(ert-deftest clutch-db-test-jdbc-mssql-live-disconnect-while-running ()
  "Disconnecting during a statement should return at once and report it."
  :tags '(:db-live :jdbc-live :mssql-live)
  (clutch-db-test--with-mssql conn
    (let ((start (float-time))
          outcome)
      (should (clutch-db-query-async conn "WAITFOR DELAY '00:00:30'"
                                     (lambda (result error)
                                       (setq outcome (list result error)))))
      (sleep-for 0.5)
      (clutch-db-disconnect conn)
      (with-timeout (5 (error "No outcome after the disconnect"))
        (while (not outcome)
          (accept-process-output nil 0.05)))
      (should (< (- (float-time) start) 3))
      (should (string-match-p "outcome is unknown"
                              (error-message-string (cadr outcome)))))))

(ert-deftest clutch-db-test-sql-interface-mongodb-live-connect ()
  "MongoDB SQL Interface JDBC connection should return a live conn."
  :tags '(:db-live :jdbc-live :sql-interface-mongodb-live)
  (clutch-db-test--with-sql-interface-mongodb conn
    (should (clutch-db-live-p conn))
    (should (equal (clutch-db-display-name conn) "MongoDB"))
    (should (eq (clutch-db-backend-key conn) 'mongodb))
    (should-not (clutch-db-manual-commit-supported-p conn))
    (should-not (clutch-db-manual-commit-p conn))))

(ert-deftest clutch-db-test-sql-interface-mongodb-live-query ()
  "MongoDB SQL Interface should execute a read-only SQL Interface query."
  :tags '(:db-live :jdbc-live :sql-interface-mongodb-live)
  (clutch-db-test--with-sql-interface-mongodb conn
    (let* ((sql "SELECT * FROM [{'n': 1}]")
           (result (clutch-db-query conn sql))
           (rows (clutch-db-result-rows result)))
      (should (clutch-db-result-p result))
      (should (= (length rows) 1))
      (should (equal (format "%s" (caar rows)) "1"))
      (should (equal (clutch-db-build-paged-sql conn sql 1 1)
                     "SELECT * FROM [{'n': 1}] LIMIT 1 OFFSET 1")))))

(ert-deftest clutch-db-test-sql-interface-mongodb-live-schema ()
  "MongoDB SQL Interface metadata calls should return list-shaped results."
  :tags '(:db-live :jdbc-live :sql-interface-mongodb-live)
  (clutch-db-test--with-sql-interface-mongodb conn
    (should (listp (clutch-db-list-table-entries conn)))
    (should (listp (clutch-db-list-schemas conn)))))

(ert-deftest clutch-db-test-jdbc-clickhouse-live-connect ()
  "ClickHouse JDBC connection should return a live conn."
  :tags '(:db-live :jdbc-live :clickhouse-live)
  (clutch-db-test--with-clickhouse conn
    (should (clutch-db-live-p conn))
    (should (equal (clutch-db-display-name conn) "ClickHouse"))))

(ert-deftest clutch-db-test-jdbc-clickhouse-live-columns ()
  "Read column metadata for a ClickHouse table through JDBC."
  :tags '(:db-live :jdbc-live :clickhouse-live)
  (clutch-db-test--with-clickhouse conn
    (let* ((tbl (clutch-db-test--live-name "cc_ch_flow"))
           (drop-sql (format "DROP TABLE IF EXISTS %s" tbl)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query
             conn
             (format "CREATE TABLE %s (id Int32, name String, score Int32) ENGINE = Memory"
                     tbl))
            (let ((columns (clutch-db-list-columns conn tbl)))
              (should (member "id" columns))
              (should (member "name" columns))
              (should (member "score" columns))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

(ert-deftest clutch-db-test-jdbc-clickhouse-live-schema ()
  "ClickHouse JDBC schema introspection should return user table entries."
  :tags '(:db-live :jdbc-live :clickhouse-live)
  (clutch-db-test--with-clickhouse conn
    (let* ((tbl (clutch-db-test--live-name "cc_ch_schema"))
           (drop-sql (format "DROP TABLE IF EXISTS %s" tbl)))
      (unwind-protect
          (progn
            (clutch-db-query conn drop-sql)
            (clutch-db-query
             conn
             (format "CREATE TABLE %s (id Int32, name String) ENGINE = Memory"
                     tbl))
            (let ((entries (clutch-db-list-table-entries conn)))
              (should (listp entries))
              (should (cl-find tbl entries
                               :key (lambda (entry) (plist-get entry :name))
                               :test #'string=))))
        (ignore-errors (clutch-db-query conn drop-sql))))))

;;;; Cross-backend consistency tests

(ert-deftest clutch-db-test-cross-type-categories ()
  "Test that both backends use consistent type categories."
  :tags '(:db-live :mysql-live :pg-live)
  (clutch-db-test--require-cross-sql-live-backends)
  ;; Test numeric
  (clutch-db-test--with-local-mysql-tls
    (let ((mysql-conn (clutch-db-connect
                       'mysql
                       (clutch-db-test--mysql-live-params)))
          (pg-conn (clutch-db-connect
                    'pg
                    (clutch-db-test--pg-live-params))))
      (unwind-protect
          (progn
            ;; Both should return numeric type-category for integers
            (let* ((result (clutch-db-query mysql-conn "SELECT 42 AS n"))
                   (cols (clutch-db-result-columns result)))
              (should (eq (plist-get (car cols) :type-category) 'numeric)))
            (let* ((result (clutch-db-query pg-conn "SELECT 42 AS n"))
                   (cols (clutch-db-result-columns result)))
              (should (eq (plist-get (car cols) :type-category) 'numeric))))
        (when mysql-conn (clutch-db-disconnect mysql-conn))
        (when pg-conn (clutch-db-disconnect pg-conn))))))

(ert-deftest clutch-db-test-cross-null-handling ()
  "Test that both backends handle NULL values consistently."
  :tags '(:db-live :mysql-live :pg-live)
  (clutch-db-test--require-cross-sql-live-backends)
  (clutch-db-test--with-local-mysql-tls
    (dolist (backend-spec (list (cons 'mysql
                                      (clutch-db-test--mysql-live-params))
                                (cons 'pg
                                      (clutch-db-test--pg-live-params))))
      (let ((conn (clutch-db-connect (car backend-spec) (cdr backend-spec))))
        (unwind-protect
            (let* ((result (clutch-db-query conn "SELECT NULL AS n"))
                   (row (car (clutch-db-result-rows result))))
              (should (null (car row))))
          (clutch-db-disconnect conn))))))

;;;; Unit tests — clutch-db-live-p (JDBC identity check)

(ert-deftest clutch-db-test-jdbc-live-p-variants ()
  "JDBC liveness should depend on current-agent identity and process state."
  (dolist (case '(("matching-live-process" fake-proc fake-proc t t t)
                  ("disconnected-logical-connection" fake-proc fake-proc t nil nil)
                  ("dead-process" dead-proc dead-proc nil t nil)
                  ("nil-agent-process" old-proc nil t t nil)
                  ("mismatched-process" old-proc new-proc t t nil)))
    (pcase-let ((`(,label ,conn-proc ,agent-proc ,livep ,registered ,expected)
                 case))
      (ert-info ((format "live-p case: %s" label))
        (cl-letf (((symbol-function 'process-live-p) (lambda (_p) livep)))
          (let* ((clutch-jdbc--agent-process agent-proc)
                 (clutch-jdbc--connections-by-id
                  (make-hash-table :test 'eql))
                 (conn (make-clutch-jdbc-conn :process conn-proc :conn-id 1
                                              :params nil :busy nil)))
            (when registered
              (puthash 1 conn clutch-jdbc--connections-by-id))
            (if expected
                (should (clutch-db-live-p conn))
              (should-not (clutch-db-live-p conn)))))))))

;;;; Unit tests — clutch-jdbc--start-agent / clutch-jdbc--stop-agent buffer lifecycle

(ert-deftest clutch-db-test-jdbc-agent-restart-does-not-leak-process-buffers ()
  "Restarting the JDBC agent should not leak retired process buffers.
That holds whether the old agent was stopped or exited on its own."
  (dolist (exits-on-its-own '(nil t))
    (ert-info ((format "agent exits on its own: %s" exits-on-its-own))
      (let ((clutch-jdbc--agent-process nil)
            (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
            (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
            (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
            (ready '(:ok t))
            (before (buffer-list))
            (real-make-process (symbol-function 'make-process)))
        (cl-flet ((new-agent-buffers ()
                    (seq-filter
                     (lambda (buf)
                       (and (not (memq buf before))
                            (string-match-p "\\` ?\\*clutch-jdbc-agent"
                                            (buffer-name buf))))
                     (buffer-list))))
          (unwind-protect
              (progn
                (cl-letf (((symbol-function 'clutch-jdbc--validate-agent-jar) #'ignore)
                          ((symbol-function 'executable-find) (lambda (_cmd) "java"))
                          ((symbol-function 'clutch-jdbc--recv-response)
                           (lambda (&rest _args) ready))
                          ((symbol-function 'make-process)
                           (lambda (&rest args)
                             (if exits-on-its-own
                                 (funcall real-make-process
                                          :name (plist-get args :name)
                                          :buffer (plist-get args :buffer)
                                          :command '("true")
                                          :noquery t)
                               (make-pipe-process :name (plist-get args :name)
                                                  :buffer (plist-get args :buffer)
                                                  :noquery t)))))
                  (setq ready '(:ok :json-false :error "unable to start"))
                  (should-error (clutch-jdbc--ensure-agent))
                  (should-not clutch-jdbc--agent-process)
                  (setq ready '(:ok t))
                  ;; Two restart cycles, then a third start left running.
                  (dotimes (_ 2)
                    (clutch-jdbc--ensure-agent)
                    (if exits-on-its-own
                        (while (process-live-p clutch-jdbc--agent-process)
                          (accept-process-output nil 0.01))
                      (clutch-jdbc--stop-agent)))
                  (clutch-jdbc--ensure-agent))
                (should (equal (seq-filter
                                (lambda (buf)
                                  (string-prefix-p " *clutch-jdbc-agent*" (buffer-name buf)))
                                (new-agent-buffers))
                               (list (process-buffer clutch-jdbc--agent-process)))))
            (clutch-jdbc--stop-agent)
            (mapc #'kill-buffer (new-agent-buffers))))))))

;;;; Unit tests — clutch-jdbc--recv-response timeout behaviour

(defmacro clutch-db-test--with-jdbc-agent-output (lines &rest body)
  "Run BODY while the agent prints LINES the first time anything waits on it.
The lines reach requests through `clutch-jdbc--agent-filter'."
  (declare (indent 1) (debug (form body)))
  (let ((buffer (make-symbol "buffer"))
        (pending (make-symbol "pending")))
    `(let ((,buffer (generate-new-buffer " *clutch-jdbc-test-agent*"))
           (,pending ,lines))
       (unwind-protect
           (cl-letf (((symbol-function 'process-buffer) (lambda (_proc) ,buffer))
                     ((symbol-function 'accept-process-output)
                      (lambda (&rest _)
                        (when ,pending
                          (clutch-jdbc--agent-filter
                           clutch-jdbc--agent-process
                           (mapconcat (lambda (line) (concat line "\n"))
                                      (prog1 ,pending (setq ,pending nil))
                                      ""))
                          t))))
             ,@body)
         (kill-buffer ,buffer)))))

(ert-deftest clutch-db-test-jdbc-recv-response-returns-matching ()
  "recv-response should return its own reply and leave the agent running."
  (let ((clutch-jdbc--agent-process 'live-proc)
        (clutch-jdbc--async-callbacks (make-hash-table :test 'eql)))
    (cl-letf (((symbol-function 'process-live-p) (lambda (_p) t)))
      (clutch-db-test--with-jdbc-agent-output
          '("{\"id\":41,\"ok\":true}"
            "{\"id\":42,\"ok\":true,\"result\":{\"conn-id\":1}}")
        (let ((result (clutch-jdbc--recv-response 42 10.0)))
          (should (eq clutch-jdbc--agent-process 'live-proc))
          (should (equal (plist-get result :id) 42))
          (should-not (gethash 42 clutch-jdbc--async-callbacks)))))))

(ert-deftest clutch-db-test-jdbc-recv-response-quit-forgets-the-request ()
  "An abandoned query drops its reply but keeps its own id for cancellation."
  (dolist (reports-catalog '(nil t))
    (let* ((clutch-jdbc--agent-process 'fake-proc)
           (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
           (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
           (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
           (conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7
                                        :params (list :driver 'sqlserver :catalog "a" :rpc-timeout 10)
                                        :reports-catalog reports-catalog))
           (id 0))
      (puthash 7 conn clutch-jdbc--connections-by-id)
      (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
                ((symbol-function 'clutch-jdbc--send) (lambda (&rest _) (cl-incf id)))
                ((symbol-function 'accept-process-output) (lambda (&rest _) (signal 'quit nil))))
        (should (eq 'quit (condition-case nil (clutch-db-query conn "USE b")
                            (quit 'quit))))
        (should (eql (gethash conn clutch-jdbc--busy-request-ids) 1))
        (should-not (gethash 1 clutch-jdbc--async-callbacks))
        (should (eq (clutch-db-resolution-context conn) 'unknown))))))

(ert-deftest clutch-db-test-jdbc-recv-response-timeout-cleans-state ()
  "When RPC timeout fires, agent and pending callback state are reset."
  (let (deleted-proc)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_p) t))
              ((symbol-function 'delete-process)  (lambda (p) (setq deleted-proc p)))
              ((symbol-function 'process-buffer) (lambda (_p) nil))
              ((symbol-function 'accept-process-output) (lambda (_p _s) nil)))
      (let ((clutch-jdbc--agent-process 'fake-proc)
            (clutch-jdbc--async-callbacks (make-hash-table :test 'eql)))
        ;; Timeout of 0.0 expires immediately.
        (should-error (clutch-jdbc--recv-response 9999 0.0) :type 'clutch-db-error)
        (should (eq deleted-proc 'fake-proc))
        (should (null clutch-jdbc--agent-process))
        (should-not (gethash 9999 clutch-jdbc--async-callbacks)))))
  (let ((clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
        (cancelled nil))
    (puthash 77 (list :callback #'ignore :errback #'ignore :timer 'fake-timer)
             clutch-jdbc--async-callbacks)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_p) t))
              ((symbol-function 'delete-process) #'ignore)
              ((symbol-function 'process-buffer) (lambda (_p) nil))
              ((symbol-function 'accept-process-output) (lambda (_p _s) nil))
              ((symbol-function 'cancel-timer)
               (lambda (timer)
                 (push timer cancelled))))
      (let ((clutch-jdbc--agent-process 'fake-proc))
        (should-error (clutch-jdbc--recv-response 9999 0.0) :type 'clutch-db-error)
        (should-not (gethash 77 clutch-jdbc--async-callbacks))
        (should (equal cancelled '(fake-timer)))))))

(ert-deftest clutch-db-test-jdbc-recv-response-timeout-error-messages ()
  "Timeout errors should distinguish dead agents, lost sessions, and connects."
  (dolist (case
           '((:label "dead agent"
              :live nil
              :process dead-proc
              :must-match ("exited before replying")
              :deleted dead-proc)
             (:label "lost session"
              :live t
              :process fake-proc
              :must-match ("Connection lost")
              :deleted fake-proc)
             (:label "connect timeout"
              :live t
              :process fake-proc
              :op "connect"
              :must-match ("Connection attempt timed out")
              :must-not-match ("reconnect with C-c C-e")
              :deleted fake-proc)))
    (ert-info ((format "recv-response timeout: %s" (plist-get case :label)))
      (let (deleted-proc)
        (cl-letf (((symbol-function 'process-live-p)
                   (lambda (_p) (plist-get case :live)))
                  ((symbol-function 'delete-process)
                   (lambda (p) (setq deleted-proc p)))
                  ((symbol-function 'process-buffer) (lambda (_p) nil))
                  ((symbol-function 'accept-process-output)
                   (lambda (_p _s) nil)))
          (let ((clutch-jdbc--agent-process (plist-get case :process)))
            (condition-case err
                (progn
                  (if-let* ((op (plist-get case :op)))
                      (clutch-jdbc--recv-response 9999 0.0 op)
                    (clutch-jdbc--recv-response 9999 0.0))
                  (should nil))
              (clutch-db-error
               (dolist (pattern (plist-get case :must-match))
                 (should (string-match-p pattern (cadr err))))
               (dolist (pattern (plist-get case :must-not-match))
                 (should-not (string-match-p pattern (cadr err))))))
            (should (null clutch-jdbc--agent-process)))
          (should (eq deleted-proc (plist-get case :deleted)))
          )))))

(ert-deftest clutch-db-test-jdbc-recv-response-agent-exit-reports-java-version-mismatch ()
  "An early agent exit with UnsupportedClassVersionError should report Java mismatch."
  (let ((stderr (get-buffer-create "*clutch-jdbc-agent-stderr*")))
    (unwind-protect
        (progn
          (with-current-buffer stderr
            (erase-buffer)
            (insert "Exception in thread \"main\" java.lang.UnsupportedClassVersionError: clutch/jdbc/Agent has been compiled by a more recent version of the Java Runtime\n"))
          (cl-letf (((symbol-function 'process-live-p) (lambda (_p) nil))
                    ((symbol-function 'delete-process) #'ignore)
                    ((symbol-function 'process-buffer) (lambda (_p) nil))
                    ((symbol-function 'accept-process-output) (lambda (_p _s) nil)))
            (let ((clutch-jdbc--agent-process 'dead-proc)
                  (clutch-jdbc-agent-java-executable "java"))
              (condition-case err
                  (progn (clutch-jdbc--recv-response 9999 0.0) (should nil))
                (clutch-db-error
                 (should (string-match-p "requires a newer Java runtime" (cadr err)))
                 (should (string-match-p "`java'" (cadr err))))))))
      (kill-buffer stderr))))

(ert-deftest clutch-db-test-jdbc-rpc-connect-error-debug-guidance ()
  "Connect errors should adapt their debug guidance to debug-mode state."
  (dolist (case '((:label "debug capture off"
                   :debug-mode nil
                   :mentions-enable t)
                  (:label "debug capture on"
                   :debug-mode t
                   :mentions-enable nil)))
    (ert-info ((format "connect error guidance: %s" (plist-get case :label)))
      (let ((clutch-debug-mode (plist-get case :debug-mode)))
        (cl-letf (((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
                  ((symbol-function 'clutch-jdbc--send) (lambda (&rest _args) 7))
                  ((symbol-function 'clutch-jdbc--recv-response)
                   (lambda (&rest _args)
                     '(:ok nil
                       :error "diag-token-2038"
                       :diag (:category "connect")))))
          (condition-case err
              (progn
                (clutch-jdbc--rpc
                 nil "connect" '((url . "jdbc:clickhouse://127.0.0.1:8123/testdb")))
                (should nil))
            (clutch-db-error
             (should (string-match-p "diag-token-2038" (cadr err)))
             (if (plist-get case :mentions-enable)
                 (should (string-match-p "clutch-debug-mode" (cadr err)))
               (should-not (string-match-p "clutch-debug-mode" (cadr err))))
             (should (string-match-p (regexp-quote clutch-debug-buffer-name)
                                     (cadr err))))))))))

(ert-deftest clutch-db-test-jdbc-rpc-uses-connection-timeout-by-default ()
  "Connection-scoped JDBC RPCs should inherit the connection RPC timeout."
  (let* ((conn (make-clutch-jdbc-conn :process 'proc :conn-id 7
                                      :params '(:driver jdbc :rpc-timeout 0.25)))
         (clutch-jdbc--agent-process 'proc)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
         (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
         captured-timeout)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send) (lambda (&rest _args) 71))
              ((symbol-function 'clutch-jdbc--recv-response)
               (lambda (_id timeout &optional _op _conn)
                 (setq captured-timeout timeout)
                 '(:ok t :result (:columns nil))))
              ((symbol-function 'run-at-time)
               (lambda (secs _repeat _fn)
                 (setq captured-timeout secs)
                 'fake-timer)))
      (dolist (call
               (list
                (lambda (&optional timeout)
                  (clutch-jdbc--rpc conn "get-columns"
                                    '((conn-id . 7) (table . "items"))
                                    timeout))
                (lambda (&optional timeout)
                  (clutch-jdbc--rpc-on-conn conn "execute"
                                            '((conn-id . 7) (sql . "SELECT 1"))
                                            timeout))
                (lambda (&optional timeout)
                  (clutch-jdbc--rpc-async "get-columns"
                                          '((conn-id . 7) (table . "items"))
                                          #'ignore nil timeout conn))))
        (funcall call)
        (should (= captured-timeout 0.25))
        (funcall call 0.1)
        (should (= captured-timeout 0.1))))))

(ert-deftest clutch-db-test-jdbc-send-encodes-debug-and-boolean-values ()
  "JDBC requests should encode debug and false as JSON booleans."
  (let ((clutch-jdbc--next-request-id 0)
        (clutch-debug-mode t)
        sent)
    (cl-letf (((symbol-function 'process-send-string)
               (lambda (_proc msg)
                 (setq sent msg))))
      (let ((clutch-jdbc--agent-process 'fake-proc))
        (clutch-jdbc--send "connect" '((url . "jdbc:clickhouse://127.0.0.1:8123/testdb"))))
      (should (string-match-p "\"debug\":true" sent))
      (let ((clutch-debug-mode nil)
            (clutch-jdbc--agent-process 'fake-proc))
        (clutch-jdbc--send
         "set-auto-commit"
         `((conn-id . 9) (auto-commit . ,clutch-jdbc--json-false))))
      (should (string-match-p "\"auto-commit\":false" sent))
      (should-not (string-match-p "clutch-jdbc-json-false" sent)))))

(ert-deftest clutch-db-test-jdbc-rpc-connect-error-details-contract ()
  "Connect errors should carry structured diagnostics and debug payloads."
  (let ((diag '(:category "connect"
                :op "connect"
                :request-id 71
                :exception-class "java.sql.SQLNonTransientConnectionException"
                :sql-state "08071"
                :context (:redacted-url "jdbc:clickhouse://127.0.0.1:8123/testdb?password=<redacted>"
                          :generated-sql "ALTER SESSION SET CURRENT_SCHEMA = \"REPORTING\""
                          :property-keys ("http_header_COOKIE" "socket_timeout"))
                 :cause-chain ((:exception-class "java.sql.SQLNonTransientConnectionException"
                               :message "reason-71")
                              (:exception-class "java.net.ConnectException"
                               :message "root-71"))))
        (debug '(:thread "clutch-jdbc-request"
                 :request-context (:redacted-url "jdbc:clickhouse://127.0.0.1:8123/testdb?password=<redacted>")
                 :stack-trace "java.sql.SQLNonTransientConnectionException: boom")))
    (cl-letf (((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
              ((symbol-function 'clutch-jdbc--send) (lambda (&rest _args) 71))
              ((symbol-function 'clutch-jdbc--recv-response)
               (lambda (&rest _args)
                 `(:ok nil
                   :error "summary-71"
                   :diag ,diag
                   :debug ,debug))))
      (condition-case err
          (progn
            (clutch-jdbc--rpc nil "connect" '((url . "jdbc:clickhouse://127.0.0.1:8123/testdb")))
            (should nil))
        (clutch-db-error
         (should (string-match-p "summary-71" (cadr err)))
         (let* ((details (nth 2 err))
                (diag (plist-get details :diag))
                (context (plist-get diag :context)))
           (should (equal (plist-get details :backend) 'jdbc))
           (should (equal (plist-get details :summary) "summary-71"))
           (should (equal (plist-get diag :category) "connect"))
           (should (= (plist-get diag :request-id) 71))
           (should (string-match-p "ALTER SESSION SET CURRENT_SCHEMA"
                                   (plist-get context :generated-sql)))
           (should (equal (plist-get context :property-keys)
                          '("http_header_COOKIE" "socket_timeout")))
           (should (string-match-p "<redacted>"
                                   (plist-get context :redacted-url)))
           (should (equal (plist-get (plist-get details :debug) :thread)
                          "clutch-jdbc-request"))
           (should (string-match-p
                    "SQLNonTransientConnectionException"
                    (plist-get (plist-get details :debug) :stack-trace)))))))))

(ert-deftest clutch-db-test-jdbc-rpc-on-conn-stores-structured-diagnostics-on-connection ()
  "Connection-scoped JDBC errors should stay on that connection."
  (let ((clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
        (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
        (clutch-jdbc--agent-process 'proc)
        (conn (make-clutch-jdbc-conn :process 'proc :conn-id 11 :params '(:driver oracle)))
        (diag '(:category "query"
                          :op "execute"
                          :request-id 88
                          :conn-id 11
                          :raw-message "reason-88"
                          :context (:generated-sql "SELECT * FROM hidden_table"))))
    (puthash 11 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send) (lambda (&rest _args) 88))
              ((symbol-function 'clutch-jdbc--recv-response)
               (lambda (&rest _args)
                 `(:ok nil
                   :error "summary-88"
                   :diag ,diag))))
      (condition-case err
          (progn
            (clutch-jdbc--rpc-on-conn conn "execute" '((conn-id . 11) (sql . "SELECT 1")))
            (should nil))
        (clutch-db-error
         (should (string-match-p "summary-88" (cadr err)))
         (let* ((details (clutch-db-error-details conn))
                (stored-diag (plist-get details :diag))
                (context (plist-get stored-diag :context)))
           (should (equal (plist-get details :summary) "summary-88"))
           (should (equal (plist-get stored-diag :op) "execute"))
           (should (= (plist-get stored-diag :conn-id) 11))
           (should (string-match-p "hidden_table"
                                   (plist-get context :generated-sql)))))))))

(ert-deftest clutch-db-test-jdbc-invalidated-error-retires-only-target-handle ()
  "An authoritative invalidation marker should retire only its JDBC handle."
  (let* ((conn (make-clutch-jdbc-conn
                :process 'fake-proc :conn-id 7 :params '(:driver oracle)))
         (other (make-clutch-jdbc-conn
                 :process 'fake-proc :conn-id 8 :params '(:driver oracle)))
         (clutch-jdbc--agent-process 'fake-proc)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
         (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
         (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
         (diag '(:category "query"
                 :op "execute"
                 :request-id 88
                 :conn-id 7
                 :connection-invalidated t
                 :exception-class "java.sql.SQLRecoverableException"
                 :sql-state "08000"
                 :vendor-code 17410
                 :raw-message "No more data to read from socket"))
         cancelled)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (puthash 8 other clutch-jdbc--connections-by-id)
    (puthash conn 88 clutch-jdbc--busy-request-ids)
    (puthash other 89 clutch-jdbc--busy-request-ids)
    (puthash 90 (list :conn conn :timer 'target-timer)
             clutch-jdbc--async-callbacks)
    (puthash 91 (list :conn other :timer 'other-timer)
             clutch-jdbc--async-callbacks)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_proc) t))
              ((symbol-function 'cancel-timer)
               (lambda (timer) (push timer cancelled)))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (&rest _args)
                 (ert-fail "Invalidated connection must not send disconnect"))))
      (let ((err
             (should-error
              (clutch-jdbc--response-result-or-signal
               conn "execute"
               `(:ok ,clutch-jdbc--json-false
                 :error "No more data to read from socket"
                 :diag ,diag))
              :type 'clutch-db-error)))
        (should (string-match-p "No more data" (cadr err))))
      (should-not (clutch-db-live-p conn))
      (should (clutch-db-live-p other))
      (should-not (gethash 7 clutch-jdbc--connections-by-id))
      (should (eq (gethash 8 clutch-jdbc--connections-by-id) other))
      (should-not (gethash conn clutch-jdbc--busy-request-ids))
      (should (= (gethash other clutch-jdbc--busy-request-ids) 89))
      (should-not (gethash 90 clutch-jdbc--async-callbacks))
      (should (gethash 91 clutch-jdbc--async-callbacks))
      (should (equal cancelled '(target-timer)))
      (let* ((details (clutch-db-error-details conn))
             (stored-diag (plist-get details :diag)))
        (should (equal (plist-get stored-diag :raw-message)
                       "No more data to read from socket"))
        (should (eq (plist-get stored-diag :connection-invalidated) t)))
      (should (eq clutch-jdbc--agent-process 'fake-proc)))))

(ert-deftest clutch-db-test-jdbc-safe-retry-condition-requires-exact-protocol-facts ()
  "Only a pre-execution query invalidation should signal the retry condition."
  (dolist (case '(("execute" "execute" "query" 7 t t clutch-db-execution-not-started)
                  ("execute-params" "execute-params" "query" 7 t t clutch-db-execution-not-started)
                  ("execute" "execute" "query" 8 t t clutch-db-error)
                  ("execute" "execute" "query" 7 t nil clutch-db-error)
                  ("execute" "fetch" "query" 7 t t clutch-db-error)
                  ("execute" "execute" "metadata" 7 t t clutch-db-error)
                  ("fetch" "fetch" "fetch" 7 t t clutch-db-error)
                  ("execute" "execute" "query" 7 nil t clutch-db-error)))
    (pcase-let ((`(,op ,diag-op ,category ,diag-conn-id
                        ,invalidated ,not-started ,expected)
                 case))
      (let* ((conn (make-clutch-jdbc-conn
                    :process 'fake-proc :conn-id 7 :params '(:driver oracle)))
             (clutch-jdbc--agent-process 'fake-proc)
             (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
             (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
             (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
             (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
             (diag `(:category ,category
                     :op ,diag-op
                     :conn-id ,diag-conn-id
                     :connection-invalidated ,invalidated
                     :execution-not-started ,not-started)))
        (puthash 7 conn clutch-jdbc--connections-by-id)
        (cl-letf (((symbol-function 'process-live-p) (lambda (_proc) t)))
          (let ((err
                 (should-error
                  (clutch-jdbc--response-result-or-signal
                   conn op
                   `(:ok ,clutch-jdbc--json-false
                     :error "idle validation failed"
                     :diag ,diag))
                  :type 'clutch-db-error)))
            (ert-info ((format "case: %S" case))
              (should (eq (car err) expected)))))))))

(ert-deftest clutch-db-test-jdbc-does-not-infer-invalidation-from-exception ()
  "Clutch should require the protocol marker instead of classifying errors."
  (let* ((conn (make-clutch-jdbc-conn
                :process 'fake-proc :conn-id 7 :params '(:driver oracle)))
         (clutch-jdbc--agent-process 'fake-proc)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq)))
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_proc) t)))
      (should-error
       (clutch-jdbc--response-result-or-signal
        conn "execute"
        `(:ok ,clutch-jdbc--json-false
          :error "No more data to read from socket"
          :diag (:category "query"
                 :op "execute"
                 :conn-id 7
                 :exception-class "java.sql.SQLRecoverableException"
                 :sql-state "08000"
                 :vendor-code 17410)))
       :type 'clutch-db-error)
      (should (clutch-db-live-p conn))
      (should (eq (gethash 7 clutch-jdbc--connections-by-id) conn)))))

(ert-deftest clutch-db-test-jdbc-interrupt-query-contract ()
  "JDBC interrupt should cancel only busy requests and preserve agent ownership."
  (let ((conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7
                                     :params '(:driver jdbc :rpc-timeout 12)))
        (clutch-jdbc--agent-process 'fake-proc)
        (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
        (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
        captured-op captured-params)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (puthash conn 41 clutch-jdbc--busy-request-ids)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (op params)
                 (setq captured-op op
                       captured-params params)
                 99)))
      (clutch-db-test--with-jdbc-agent-output
          '("{\"id\":99,\"ok\":true,\"result\":{\"cancelled\":true,\"request-id\":41}}")
        (should (clutch-db-interrupt-query conn)))
      (should (equal captured-op "cancel"))
      (should (= (alist-get 'conn-id captured-params) 7))
      (should (= (alist-get 'request-id captured-params) 41))
      (should-not (gethash conn clutch-jdbc--busy-request-ids))))
  (let ((conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7
                                     :params '(:driver jdbc :rpc-timeout 12)))
        (clutch-jdbc-cancel-timeout-seconds 0.1)
        (clutch-jdbc--agent-process 'fake-proc)
        (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
        (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
        deleted-proc
        send-called)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (puthash conn 41 clutch-jdbc--busy-request-ids)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (_op _params)
                 (setq send-called t)
                 99))
              ((symbol-function 'accept-process-output)
               (lambda (_proc _secs) nil))
              ((symbol-function 'delete-process)
               (lambda (proc)
                 (setq deleted-proc proc))))
      (should-not (clutch-db-interrupt-query conn))
      (should send-called)
      (should (eq clutch-jdbc--agent-process 'fake-proc))
      (should-not deleted-proc)))
  (let ((conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7
                                     :params '(:driver jdbc :rpc-timeout 12)))
        (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
        (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
        send-called)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (&rest _args)
                 (setq send-called t)
                 (error "Cancel should not be sent"))))
      (should-not (clutch-db-interrupt-query conn))
      (should-not send-called))))

(ert-deftest clutch-db-test-jdbc-foreground-fetches-rows-asynchronously ()
  "Keep the foreground reservation until the result is complete or abandoned."
  (dolist (case '(complete cancel-after-reply cancel-in-flight timeout))
    (ert-info ((symbol-name case))
      (let ((conn (make-clutch-jdbc-conn
                   :process 'fake-proc :conn-id 7
                   :params (list :driver 'jdbc :rpc-timeout (if (eq case 'timeout) 0.1 12))))
            (clutch-jdbc--agent-process 'fake-proc)
            (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
            (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
            (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
            (id 40)
            ops outcomes)
        (puthash 7 conn clutch-jdbc--connections-by-id)
        (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
                  ((symbol-function 'clutch-jdbc--send)
                   (lambda (op _params) (push op ops) (cl-incf id)))
                  ((symbol-function 'clutch-jdbc--rpc-on-conn)
                   (lambda (&rest _) (error "Foreground waited synchronously for rows"))))
          (should (clutch-db-query-async
                   conn "SELECT n FROM t"
                   (lambda (result error) (push (list result error) outcomes))))
          (clutch-jdbc--dispatch-async-response
           (copy-tree '(:id 41 :ok t :result (:type "query" :columns ("n") :col-types ("INT")
                                              :messages ("notice") :rows ((1)) :cursor-id 5))))
          (accept-process-output nil 0.01)
          (should (equal ops '("fetch" "execute")))
          (should-not outcomes)
          (should (clutch-db-busy-p conn))
          (should (eql (gethash conn clutch-jdbc--busy-request-ids) 42))
          (pcase case
            ('complete
             (clutch-jdbc--dispatch-async-response
              '(:id 42 :ok t :result (:done t :rows ((2) (3))))))
            ((or 'cancel-in-flight 'cancel-after-reply)
             (when (eq case 'cancel-after-reply)
               (clutch-jdbc--dispatch-async-response
                '(:id 42 :ok t :result (:cursor-id 5 :rows ((2))))))
             (should (clutch-db-interrupt-query conn))))
          (accept-process-output nil (if (eq case 'timeout) 0.2 0.02))
          (should (= (length outcomes) 1))
          (if (eq case 'complete)
              (progn
                (should-not (cadar outcomes))
                (should (equal (clutch-db-result-rows (caar outcomes)) '((1) (2) (3))))
                (should (equal (clutch-db-result-messages (caar outcomes)) '("notice")))
                (should (clutch-db-live-p conn)))
            (should-not (caar outcomes))
            (should
             (string-prefix-p (if (eq case 'timeout) "Connection lost" "Query interrupted")
                              (clutch-db--error-message (cadar outcomes))))
            (if (eq case 'cancel-after-reply)
                (progn
                  (should (equal ops '("close-cursor" "fetch" "execute")))
                  (should (clutch-db-live-p conn)))
              (should (equal ops '("force-disconnect" "fetch" "execute")))
              (should-not (clutch-db-live-p conn)))
            (should-not (clutch-jdbc--dispatch-async-response
                         '(:id 42 :ok t :result (:done t :rows ((3)))))))
          (should-not (clutch-db-busy-p conn))
          (should-not (gethash conn clutch-jdbc--busy-request-ids)))))))

(ert-deftest clutch-db-test-jdbc-foreground-request-always-finishes ()
  "A foreground JDBC request should finish once, with or without a reply."
  (let ((conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7
                                     :params '(:driver jdbc :rpc-timeout 12)))
        (clutch-jdbc--agent-process 'fake-proc)
        (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
        (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
        (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
        (next-id 40)
        metadata-errors outcomes)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (&rest _args) (cl-incf next-id))))
      (cl-flet ((start (sql)
                  (clutch-db-query-async
                   conn sql
                   (lambda (result error) (push (list result error) outcomes))))
                (run-timers () (accept-process-output nil 0.01)))
        ;; The reply arrives after the connection was retired.
        (should (start "UPDATE t SET n = 1"))
        (should (clutch-jdbc-conn-busy conn))
        (remhash 7 clutch-jdbc--connections-by-id)
        (should (clutch-jdbc--dispatch-async-response
                 '(:id 41 :ok t :result (:type "dml" :affected-rows 3))))
        ;; Clearing callbacks before the reply's timer runs finishes nothing twice.
        (clutch-jdbc--clear-async-callbacks)
        (run-timers)
        (should (= (length outcomes) 1))
        (should (= (clutch-db-result-affected-rows (caar outcomes)) 3))
        (should-not (clutch-jdbc-conn-busy conn))
        (should-not (gethash conn clutch-jdbc--busy-request-ids))
        ;; Cancelling keeps waiting for the request's own verdict.
        (puthash 7 conn clutch-jdbc--connections-by-id)
        (start "SELECT pg_sleep(30)")
        (clutch-db-test--with-jdbc-agent-output
            '("{\"id\":43,\"ok\":true,\"result\":{\"cancelled\":true,\"request-id\":42}}")
          (should (clutch-db-interrupt-query conn)))
        (should (eql (gethash conn clutch-jdbc--busy-request-ids) 42))
        ;; The old sentinel leaves both requests to their owner.
        (puthash 99 (list :errback (lambda (reason) (push reason metadata-errors))
                          :conn conn :op "get-tables")
                 clutch-jdbc--async-callbacks)
        (setq outcomes nil)
        (cl-letf (((symbol-function 'process-live-p) #'ignore)
                  ((symbol-function 'clutch-jdbc--agent-exit-error-message)
                   (lambda () "clutch-jdbc-agent exited")))
          (clutch-jdbc--agent-sentinel 'retired "finished\n")
          (should (gethash 42 clutch-jdbc--async-callbacks))
          (clutch-jdbc--agent-sentinel 'fake-proc "exited abnormally\n")
          (run-timers)
          (should-not (gethash 99 clutch-jdbc--async-callbacks))
          (clutch-jdbc--clear-async-callbacks conn)
          (run-timers))
        (should (equal metadata-errors '("JDBC connection closed")))
        (should (equal outcomes
                       '((nil (clutch-db-error "clutch-jdbc-agent exited")))))
        (should-not (gethash 42 clutch-jdbc--async-callbacks))
        ;; SET NOEXEC ON can give an exported SELECT no result set.
        ;; Completing it clears only its own request's busy marker.
        (clutch-db-delimited-export-async
         conn "SELECT 1" ?, t "" #'ignore
         (lambda (result error) (push (list result error) outcomes)))
        (let ((id (gethash conn clutch-jdbc--busy-request-ids)))
          (puthash conn 'later-request clutch-jdbc--busy-request-ids)
          (clutch-jdbc--dispatch-async-response
           `(:id ,id :ok t :result (:type "dml" :affected-rows -1)))
          (run-timers))
        (should (= (clutch-db-result-affected-rows (caar outcomes)) -1))
        (should (eq (gethash conn clutch-jdbc--busy-request-ids)
                    'later-request))))))

(ert-deftest clutch-db-test-jdbc-interrupt-requires-confirmed-request ()
  "JDBC interrupt should reject unconfirmed or mismatched cancellation results."
  (dolist (result '("{\"cancelled\":false,\"request-id\":41}"
                    "{\"cancelled\":true,\"request-id\":42}"
                    "null"))
    (let ((conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7 :params '(:driver jdbc)))
          (clutch-jdbc--agent-process 'fake-proc)
          (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
          (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq)))
      (puthash 7 conn clutch-jdbc--connections-by-id)
      (puthash conn 41 clutch-jdbc--busy-request-ids)
      (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
                ((symbol-function 'clutch-jdbc--send)
                 (lambda (_op _params) 99)))
        (clutch-db-test--with-jdbc-agent-output
            (list (format "{\"id\":99,\"ok\":true,\"result\":%s}" result))
          (should-not (clutch-db-interrupt-query conn)))))))

(ert-deftest clutch-db-test-jdbc-disconnect-cleans-state-contract ()
  "JDBC disconnect should clean local state without unsafe agent ownership changes."
  (dolist (case '((:label "slow live agent"
                   :agent-process fake-proc
                   :expect-send t
                   :expect-agent-process fake-proc)
                  (:label "dead agent"
                   :agent-process nil
                   :expect-send nil
                   :expect-agent-process nil)))
    (ert-info ((format "case: %s" (plist-get case :label)))
      (let* ((conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7
                                          :params '(:driver jdbc :rpc-timeout 12)))
             (other-conn (make-clutch-jdbc-conn :conn-id 8
                                                :params '(:driver jdbc)))
             (clutch-jdbc-disconnect-timeout-seconds 0.1)
             (clutch-jdbc--agent-process (plist-get case :agent-process))
             (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
             (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
             (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
             (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
             deleted-proc
             send-called
             cancelled-timer)
        (puthash conn 41 clutch-jdbc--busy-request-ids)
        (puthash 43 (list :conn conn :timer 'metadata-timer)
                 clutch-jdbc--async-callbacks)
        (puthash 44 (list :conn other-conn :timer 'other-timer)
                 clutch-jdbc--async-callbacks)
        (puthash conn '(:summary "old error") clutch-jdbc--error-details-by-conn)
        (puthash 7 conn clutch-jdbc--connections-by-id)
        (cl-letf (((symbol-function 'clutch-jdbc--send)
                   (lambda (&rest _args)
                     (setq send-called t)
                     99))
                  ((symbol-function 'process-live-p)
                   (lambda (_proc) t))
                  ((symbol-function 'accept-process-output)
                   (lambda (_proc _secs) nil))
                  ((symbol-function 'delete-process)
                   (lambda (proc)
                     (setq deleted-proc proc)))
                  ((symbol-function 'cancel-timer)
                   (lambda (timer)
                     (setq cancelled-timer timer))))
          (clutch-db-disconnect conn)
          (if (plist-get case :expect-send)
              (should send-called)
            (should-not send-called))
          (should (eq clutch-jdbc--agent-process
                      (plist-get case :expect-agent-process)))
          (should-not deleted-proc)
          (should-not (gethash conn clutch-jdbc--busy-request-ids))
          (should-not (gethash 43 clutch-jdbc--async-callbacks))
          (should (gethash 44 clutch-jdbc--async-callbacks))
          (should (eq cancelled-timer 'metadata-timer))
          (should-not (gethash conn clutch-jdbc--error-details-by-conn))
          (should-not (gethash 7 clutch-jdbc--connections-by-id)))))))

(ert-deftest clutch-db-test-jdbc-disconnect-while-running-forces-release ()
  "Disconnecting during a statement should force-disconnect without waiting.
The statement should report that its outcome is unknown, and late replies
should be ignored."
  (let* ((conn (make-clutch-jdbc-conn :process 'fake-proc :conn-id 7
                                      :params '(:driver jdbc :rpc-timeout 12)))
         (clutch-jdbc--agent-process 'fake-proc)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
         (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
         (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
         (next-id 40)
         sent outcome)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_proc) t))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (op _params)
                 (push op sent)
                 (cl-incf next-id)))
              ((symbol-function 'clutch-jdbc--recv-response-nonfatal)
               (lambda (&rest _args)
                 (error "Disconnect waited behind the running statement"))))
      (clutch-db-query-async conn "WAITFOR DELAY '00:00:30'"
                             (lambda (result error)
                               (setq outcome (list result error))))
      (clutch-db-disconnect conn)
      (should (equal sent '("force-disconnect" "execute")))
      (accept-process-output nil 0.01)
      (should-not (car outcome))
      (should (string-match-p "outcome is unknown"
                              (error-message-string (cadr outcome))))
      (should-not (clutch-db-busy-p conn)))))

(ert-deftest clutch-db-test-jdbc-clear-error-details-forgets-conn-cache ()
  "Clearing JDBC diagnostics should remove the connection-scoped cache entry."
  (let* ((conn (make-clutch-jdbc-conn :conn-id 7
                                      :params '(:driver jdbc :rpc-timeout 12)))
         (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq)))
    (puthash conn '(:summary "old error") clutch-jdbc--error-details-by-conn)
    (clutch-db-clear-error-details conn)
    (should-not (gethash conn clutch-jdbc--error-details-by-conn))))

(ert-deftest clutch-db-test-jdbc-error-details-do-not-own-connections ()
  "Diagnostics caching must not keep retired JDBC connections alive."
  (should (eq (hash-table-weakness clutch-jdbc--error-details-by-conn)
              'key)))

(ert-deftest clutch-db-test-jdbc-agent-filter-surfaces-invalid-json-lines ()
  "Malformed agent output should stop the agent and explain why to waiters.
Synchronous waiters report the parse error, and foreground requests are
told that no reply will arrive."
  (let ((buf (generate-new-buffer " *clutch-jdbc-filter-test*"))
        (clutch-jdbc--agent-process 'fake-proc)
        (clutch-jdbc--protocol-error nil)
        (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
        (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
        (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
        (reply (list nil))
        notified)
    (puthash 1 (list :reply reply) clutch-jdbc--async-callbacks)
    (puthash 2 (list :handler (lambda (response) (push response notified)))
             clutch-jdbc--async-callbacks)
    (unwind-protect
        (cl-letf (((symbol-function 'process-buffer) (lambda (_proc) buf))
                  ((symbol-function 'delete-process) #'ignore))
          (clutch-jdbc--agent-filter 'retired "{\"id\":1,\"ok\":true}\nnot-json\n")
          (should-not (car reply))
          (should (eq clutch-jdbc--agent-process 'fake-proc))
          (clutch-jdbc--agent-filter 'fake-proc
                                     "{\"id\":1,\"ok\":true}\nnot-json\n")
          (accept-process-output nil 0.01)
          (should (equal (car reply) '(:id 1 :ok t)))
          (should-not clutch-jdbc--agent-process)
          (should (equal notified '(nil)))
          (should (string-prefix-p "clutch-jdbc-agent emitted invalid JSON"
                                   clutch-jdbc--protocol-error))
          (should (equal (clutch-jdbc--agent-exit-error-message)
                         clutch-jdbc--protocol-error))
          (should (equal (should-error (clutch-jdbc--recv-response 3 10.0)
                                       :type 'clutch-db-error)
                         (list 'clutch-db-error clutch-jdbc--protocol-error))))
      (when (buffer-live-p buf)
        (kill-buffer buf)))))

(ert-deftest clutch-db-test-jdbc-agent-filter-scans-fragments-incrementally ()
  "JDBC response fragments should not rescan bytes seen by earlier filter calls."
  (let ((clutch-jdbc--agent-process 'fake-proc)
        (buf (generate-new-buffer " *clutch-jdbc-filter-test*"))
        (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
        (fragments '("{\"id\":" "17,\"ok\":" "true}" "\n"))
        (replies (mapcar (lambda (id) (list id nil)) '(17 18 19)))
        scan-starts expected-starts record-scans)
    (dolist (reply replies)
      (puthash (car reply) (list :reply (cdr reply)) clutch-jdbc--async-callbacks))
    (unwind-protect
        (let ((original-search-forward (symbol-function 'search-forward)))
          (cl-letf (((symbol-function 'process-buffer) (lambda (_proc) buf))
                    ((symbol-function 'search-forward)
                     (lambda (string &rest args)
                       (when (and record-scans
                                  (eq (current-buffer) buf)
                                  (equal string "\n"))
                         (push (point) scan-starts))
                       (apply original-search-forward string args))))
            (let ((next-start 1))
              (setq record-scans t)
              (dolist (fragment fragments)
                (push next-start expected-starts)
                (clutch-jdbc--agent-filter 'fake-proc fragment)
                (setq next-start (+ next-start (length fragment))))
              (push 1 expected-starts)
              (setq record-scans nil))
            (should (equal (nreverse scan-starts)
                           (nreverse expected-starts)))
            (clutch-jdbc--agent-filter
             'fake-proc "{\"id\":18,\"ok\":true}\n{\"id\":")
            (clutch-jdbc--agent-filter 'fake-proc "19,\"ok\":true}\n")
            (should (equal (mapcar #'cadr replies)
                           '((:id 17 :ok t) (:id 18 :ok t) (:id 19 :ok t))))
            (with-current-buffer buf
              (should (= (buffer-size) 0)))))
      (when (buffer-live-p buf)
        (kill-buffer buf)))))

(ert-deftest clutch-db-test-jdbc-agent-filter-drops-unregistered-replies ()
  "A reply that no request waits for should be dropped and others delivered."
  (let ((clutch-jdbc--agent-process 'fake-proc)
        (buf (generate-new-buffer " *clutch-jdbc-filter-test*"))
        (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
        (reply (list nil)))
    (puthash 42 (list :reply reply) clutch-jdbc--async-callbacks)
    (unwind-protect
        (cl-letf (((symbol-function 'process-buffer) (lambda (_proc) buf)))
          (clutch-jdbc--agent-filter 'fake-proc
                                     "{\"id\":41,\"ok\":false,\"error\":\"Query cancelled\"}\n{\"id\":42,\"ok\":true}\n")
          (should (equal (car reply) '(:id 42 :ok t))))
      (when (buffer-live-p buf)
        (kill-buffer buf)))))

;;;; Regression tests restored after the main/refactor merge

(ert-deftest clutch-db-test-jdbc-atomic-batch-keeps-user-mode ()
  "A JDBC Auto batch should not expose its internal transaction as Manual mode."
  (let* ((params '(:driver sqlserver :rpc-timeout 12))
         (conn (make-clutch-jdbc-conn :conn-id 19
                                      :params (copy-sequence params)))
         events)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op rpc-params &optional _timeout)
                 (push
                  (pcase op
                    ("set-auto-commit"
                     (if (eq (alist-get 'auto-commit rpc-params) t)
                         'auto
                       'internal-manual))
                    ("commit" 'commit)
                    ("rollback" 'rollback))
                  events))))
      (should
       (eq (clutch-db-call-with-atomic-batch
            conn
            (lambda ()
              (should-not (clutch-db-manual-commit-p conn))
              (push 'body events)
              'done))
           'done))
      (should (equal (nreverse events)
                     '(internal-manual body commit auto)))
      (should (equal (clutch-jdbc-conn-params conn) params))
      (setq events nil)
      (should-error
       (clutch-db-call-with-atomic-batch
        conn
        (lambda ()
          (push 'body events)
          (signal 'clutch-db-error '("statement failed"))))
       :type 'clutch-db-error)
      (should (equal (nreverse events)
                     '(internal-manual body rollback auto)))
      (should (equal (clutch-jdbc-conn-params conn) params)))))

(ert-deftest clutch-db-test-jdbc-atomic-batch-keeps-commit-error-uncertain ()
  "A JDBC COMMIT error should not trigger rollback or restore Auto mode."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 19
               :params '(:driver sqlserver :rpc-timeout 12)))
        events)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout)
                 (push
                  (pcase op
                    ("set-auto-commit"
                     (if (eq (alist-get 'auto-commit params) t)
                         'auto
                       'internal-manual))
                    ("commit" 'commit)
                    ("rollback" 'rollback))
                  events)
                 (when (equal op "commit")
                   (signal 'clutch-db-error '("commit response lost"))))))
      (let ((err
             (should-error
              (clutch-db-call-with-atomic-batch
               conn
               (lambda ()
                 (push 'body events)
                 'done))
              :type 'clutch-db-batch-outcome-uncertain)))
        (should (eq (plist-get (cddr err) :phase) 'commit)))
      (should (equal (nreverse events)
                     '(internal-manual body commit)))
      (should (clutch-db-manual-commit-p conn)))))

(ert-deftest clutch-db-test-jdbc-atomic-batch-reports-restore-outcome ()
  "JDBC restore errors should report whether the batch committed or rolled back."
  (dolist (case '((nil committed
                       (internal-manual body commit auto))
                  (t rolled-back
                     (internal-manual body rollback auto))))
    (pcase-let ((`(,body-error ,expected-outcome ,expected-events) case))
      (let ((conn (make-clutch-jdbc-conn
                   :conn-id 19
                   :params (copy-sequence
                            '(:driver sqlserver :rpc-timeout 12))))
            events)
        (cl-letf (((symbol-function 'clutch-jdbc--rpc)
                   (lambda (_conn op params &optional _timeout)
                     (push
                      (pcase op
                        ("set-auto-commit"
                         (if (eq (alist-get 'auto-commit params) t)
                             'auto
                           'internal-manual))
                        ("commit" 'commit)
                        ("rollback" 'rollback))
                      events)
                     (when (and (equal op "set-auto-commit")
                                (eq (alist-get 'auto-commit params) t))
                       (signal 'clutch-db-error '("restore failed"))))))
          (let ((err
                 (should-error
                  (clutch-db-call-with-atomic-batch
                   conn
                   (lambda ()
                     (push 'body events)
                     (when body-error
                       (signal 'clutch-db-error '("statement failed")))))
                  :type 'clutch-db-session-restore-error)))
            (should (eq (plist-get (cddr err) :outcome)
                        expected-outcome)))
          (should (equal (nreverse events) expected-events))
          (should (clutch-db-manual-commit-p conn)))))))

(ert-deftest clutch-db-test-jdbc-manual-atomic-batch-uses-savepoint ()
  "A JDBC Manual batch should use a savepoint without ending the transaction."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 23
               :params '(:driver sqlserver :manual-commit t)))
        events)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout)
                 (push (cons op params) events)
                 (when (equal op "create-savepoint")
                   '(:savepoint-id 71)))))
      (should
       (eq (clutch-db-call-with-atomic-batch
            conn
            (lambda ()
              (push '(body) events)
              'done))
           'done))
      (should
       (equal (nreverse events)
              '(("create-savepoint" (conn-id . 23))
                (body)
                ("release-savepoint" (conn-id . 23) (savepoint-id . 71)))))
      (setq events nil)
      (should-error
       (clutch-db-call-with-atomic-batch
        conn
        (lambda ()
          (push '(body) events)
          (signal 'clutch-db-error '("statement failed"))))
       :type 'clutch-db-error)
      (should
       (equal (nreverse events)
              '(("create-savepoint" (conn-id . 23))
                (body)
                ("rollback-savepoint" (conn-id . 23) (savepoint-id . 71)))))
      (should (clutch-db-manual-commit-p conn)))))

(ert-deftest clutch-db-test-sqlite-rewrites-survive-a-trailing-comment ()
  "Paging, sorting, counting and filtering must not be commented out.
A statement whose last line ends in a comment had the clause a rewrite
appends, or the parenthesis that closes its derived table, commented out:
paging fetched the whole table and every page started at the first row."
  (skip-unless (sqlite-available-p))
  (let ((conn (clutch-db-sqlite-connect '(:database ":memory:")))
        (sql "SELECT id FROM t -- note"))
    (unwind-protect
        (cl-flet ((fetch (query) (clutch-db-result-rows (clutch-db-query conn query)))
                  (by-id (a b) (< (car a) (car b))))
          (clutch-db-query conn "CREATE TABLE t (id INTEGER PRIMARY KEY)")
          (clutch-db-query
           conn (concat "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL"
                        " SELECT i + 1 FROM n WHERE i < 30)"
                        " INSERT INTO t SELECT i FROM n"))
          (should (equal (fetch (clutch-db-build-paged-sql
                               conn (concat sql "\nORDER BY id") 0 3
                               '("id" . "DESC")))
                         '((30) (29) (28))))
          (pcase-dolist (`(,body ,tail)
                         '(("SELECT id FROM t" " -- note")
                           ("SELECT id, 'a; -- b' AS note FROM /* stock */ t ORDER BY id" "; -- end")
                           ("WITH stock AS (SELECT id FROM t) SELECT id, id * 2 AS quantity FROM stock ORDER BY id DESC" "; /* end */")
                           ("SELECT id FROM t WHERE id < 5 UNION ALL SELECT id FROM t WHERE id >= 5 ORDER BY 1" "")))
            (dolist (limit '("" " LIMIT 4" " LIMIT 4 OFFSET 1"))
              (let* ((query (concat body limit tail))
                     (rows (fetch query)))
                (ert-info (query)
                  (when (string-empty-p limit)
                    (should (equal rows (cl-loop for page below 4 append
                                                 (fetch (clutch-db-build-paged-sql conn query page 8))))))
                  (should (equal (fetch (clutch-db-build-count-sql conn query)) (list (list (length rows)))))
                  (should (equal (sort (fetch (clutch-db-apply-where conn query "id > 2")) #'by-id)
                                 (sort (seq-filter (lambda (row) (> (car row) 2)) rows) #'by-id))))))))
      (clutch-db-disconnect conn))))

(ert-deftest clutch-db-test-sqlite-rewrites-keep-a-semicolon-inside-a-string ()
  "Paging, counting and filtering must not edit a string literal.
A semicolon inside a literal and followed by -- text was once taken for
the statement's terminator and removed, changing the value returned."
  (skip-unless (sqlite-available-p))
  (let ((conn (clutch-db-sqlite-connect '(:database ":memory:")))
        (sql "SELECT 'x; -- y' AS value"))
    (unwind-protect
        (cl-flet ((first-value (query)
                    (caar (clutch-db-result-rows (clutch-db-query conn query)))))
          (should (equal (first-value (clutch-db-build-paged-sql conn sql 0 10))
                         "x; -- y"))
          (should (equal (first-value (clutch-db-build-count-sql conn sql)) 1))
          (should (equal (first-value
                          (clutch-db-apply-where conn sql "value = 'x; -- y'"))
                         "x; -- y")))
      (clutch-db-disconnect conn))))

(ert-deftest clutch-db-test-sqlite-mutation-batch-is-atomic ()
  "SQLite should commit or roll back a staged multi-row batch as a unit."
  (skip-unless (sqlite-available-p))
  (let ((conn (clutch-db-sqlite-connect '(:database ":memory:"))))
    (unwind-protect
        (progn
          (clutch-db-init-connection conn)
          (clutch-db-query
           conn "CREATE TABLE demo (id INTEGER PRIMARY KEY, name TEXT)")
          (clutch-db-call-with-atomic-batch
           conn
           (lambda ()
             (clutch-db-execute-params
              conn "INSERT INTO demo (id, name) VALUES (?, ?)" '(1 "a"))
             (clutch-db-execute-params
              conn "INSERT INTO demo (id, name) VALUES (?, ?)" '(2 "b"))))
          (should
           (equal (clutch-db-result-rows
                   (clutch-db-query conn "SELECT id, name FROM demo ORDER BY id"))
                  '((1 "a") (2 "b"))))
          (should-error
           (clutch-db-call-with-atomic-batch
            conn
            (lambda ()
              (clutch-db-execute-params
               conn "INSERT INTO demo (id, name) VALUES (?, ?)" '(3 "c"))
              (clutch-db-execute-params
               conn "INSERT INTO demo (id, name) VALUES (?, ?)"
               '(1 "duplicate")))))
          (should
           (equal (clutch-db-result-rows
                   (clutch-db-query conn "SELECT id, name FROM demo ORDER BY id"))
                  '((1 "a") (2 "b")))))
      (clutch-db-disconnect conn))))

(ert-deftest clutch-db-test-mongodb-id-filter-preserves-object-id ()
  "An _id filter should preserve the document's public ObjectId value."
  (require 'mongodb)
  (dolist (hex '("65f1a2b3c4d5e6f708090a0b"
                 "000000000000000000000001"))
    (let* ((object-id (mongodb-object-id hex))
           (document (list (cons "_id" object-id)
                           (cons "name" "Ann")))
           (filter (clutch-mongodb--document-id-filter document "update"))
           (filtered-id (cdr (assoc "_id" filter))))
      (should (mongodb-object-id-p filtered-id))
      (should (eq filtered-id object-id))
      (should (equal (mongodb-object-id-hex filtered-id) hex)))))

(ert-deftest clutch-db-test-mongodb-display-renders-decoded-scalars ()
  "Decoded wrapper structs should render as Extended JSON display text."
  (require 'mongodb)
  (let* ((decoded (list (cons "_id" (mongodb-object-id
                                     "65f1a2b3c4d5e6f708090a0b"))
                        (cons "n" (/ 0.0 0.0))
                        (cons "d" (mongodb-decimal128 "1.23"))
                        (cons "w" (mongodb-datetime 1700000000000))
                        (cons "small" (mongodb-int64 7))
                        (cons "arr" (vector (mongodb-min-key)))
                        (cons "empty" (mongodb-document nil))
                        (cons "none" nil)
                        (cons "gaps" (vector 1 nil))
                        (cons "tags" (vector))))
         (text (clutch-mongodb--json-encode-text decoded)))
    (should (string-match-p "\"none\":null" text))
    (should (string-match-p "\"gaps\":\\[1,null\\]" text))
    (should (string-match-p "\"tags\":\\[\\]" text))
    (should (string-match-p "\"\\$oid\":\"65f1a2b3c4d5e6f708090a0b\"" text))
    (should (string-match-p "\"\\$numberDouble\":\"NaN\"" text))
    (should (string-match-p "\"\\$numberDecimal\":\"1.23\"" text))
    (should (string-match-p "\"\\$date\":1700000000000" text))
    (should (string-match-p "\"\\$minKey\":1" text))
    (should (string-match-p "\"empty\":{}" text))
    (should (string-match-p "\"small\":7" text))
    (should (equal (clutch-mongodb--display-value
                    (cdr (assoc "small" decoded)))
                   7))
    (should (eq (clutch-mongodb--column-category
                 (cdr (assoc "small" decoded)))
                'numeric))))

(ert-deftest clutch-db-test-jdbc-normalize-row-retains-blob-encoding ()
  "JDBC text BLOB normalization should retain its byte encoding."
  (let* ((row (clutch-jdbc--normalize-row
               '((:__type "blob" :length 18
                  :text "{\"message\":\"中文\"}" :encoding "GB18030"))))
         (value (car row)))
    (should (equal value "{\"message\":\"中文\"}"))
    (should (equal (get-text-property 0 'clutch-jdbc-blob-encoding value)
                   "GB18030"))))

(ert-deftest clutch-db-test-jdbc-binary-param-types-fail-closed ()
  "Only explicitly supported JDBC binary type names should use the envelope."
  (dolist (type '("BLOB" "RAW" "VARBINARY" "BINARY LARGE OBJECT"))
    (should
     (clutch-jdbc--binary-param-p
      (clutch-db-typed-param "value" type))))
  (dolist (type '("BLOBSTER" "DRAWING" "NONBINARY" "VARCHAR2"))
    (should-not
     (clutch-jdbc--binary-param-p
      (clutch-db-typed-param "value" type)))))

(ert-deftest clutch-db-test-jdbc-columns-retain-backend-types ()
  "JDBC result columns should retain exact types for prepared mutations."
  (should
   (equal (clutch-jdbc--make-columns '("PAYLOAD" "ID") '("BLOB" "NUMBER"))
          '((:name "PAYLOAD" :backend-type "BLOB" :type-category blob)
            (:name "ID" :backend-type "NUMBER" :type-category numeric)))))

(ert-deftest clutch-db-test-jdbc-normalizes-column-detail-backend-types ()
  "JDBC column details should expose exact types through the generic contract."
  (should
   (equal
    (clutch-jdbc--normalize-column-details
     '((:name "CONTENT" :type "BLOB" :nullable t)
       (:name "STATUS" :type "NUMBER" :nullable nil)))
    '((:name "CONTENT" :type "BLOB" :nullable t :backend-type "BLOB")
      (:name "STATUS" :type "NUMBER" :nullable nil :backend-type "NUMBER")))))

(ert-deftest clutch-db-test-jdbc-column-detail-methods-retain-backend-types ()
  "Both JDBC metadata paths should expose exact backend types."
  (let ((conn (make-clutch-jdbc-conn :params '(:driver oracle)))
        async-details)
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (_conn _table &optional _schema _catalog) nil))
              ((symbol-function 'clutch-db-foreign-keys)
               (lambda (_conn _table &optional _schema _catalog) nil))
              ((symbol-function 'clutch-jdbc--rpc)
               (lambda (&rest _)
                 '(:columns ((:name "CONTENT" :type "BLOB"
                              :nullable t)))))
              ((symbol-function 'clutch-jdbc--rpc-async)
               (lambda (_op _params callback &rest _)
                 (funcall callback
                          '(:columns ((:name "CONTENT" :type "BLOB"
                                      :nullable t))))
                 17)))
      (should
       (equal (plist-get
               (car (clutch-db-column-details conn "DOCUMENTS"))
               :backend-type)
              "BLOB"))
      (should (clutch-db-column-details-async
               conn "DOCUMENTS"
               (lambda (details) (setq async-details details))))
      (should (equal (plist-get (car async-details) :backend-type)
                     "BLOB")))))

(ert-deftest clutch-db-test-jdbc-duckdb-resolution-context-includes-its-search-path ()
  "DuckDB's resolution context should name its catalog, schema and search path.
A `SET search_path' changes what an unqualified name resolves to while
the current schema can stay the same."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 8 :params '(:driver jdbc :url "jdbc:duckdb:/tmp/a.duckdb")))
        asked)
    (cl-letf (((symbol-function 'clutch-db-query)
               (lambda (_conn sql)
                 (setq asked sql)
                 (make-clutch-db-result :rows '(("a" "main" "s1,main"))))))
      (should (equal (clutch-db-resolution-context conn) '("a" "main" "s1,main")))
      (should (string-match-p "current_setting('search_path')" asked)))))

(ert-deftest clutch-db-test-jdbc-duckdb-names-a-namespace-a-reconnect-cannot-reach ()
  "DuckDB should name an attached or in-memory database a reconnect cannot reach.
A new connection opens the URL's database file, so the automatic
reconnect after the session was lost there ran the next statement in
that file, or in a new, empty in-memory database, without a word."
  (let ((home (make-temp-file "clutch-home-" nil ".duckdb"))
        (att (make-temp-file "clutch-att-" nil ".duckdb")))
    (unwind-protect
        (pcase-dolist (`(,params ,expected)
                       `(((:driver jdbc :url ,(concat "jdbc:duckdb:" home)) nil)
                         ((:driver jdbc :url ,(concat "jdbc:duckdb:" home)
                           :catalog "home" :schema "s1" :catalog-path ,home)
                          nil)
                         ((:driver jdbc :url ,(concat "jdbc:duckdb:" home)
                           :catalog "att" :schema "main" :catalog-path ,att)
                          "att.main")
                         ((:driver jdbc :url "jdbc:duckdb:"
                           :catalog "memory" :schema "main" :catalog-path nil)
                          "memory.main")
                         ((:driver jdbc :url "jdbc:duckdb::memory:"
                           :catalog "memory" :schema "main" :catalog-path nil)
                          "memory.main")
                         ;; An in-memory URL opens no file.
                         ((:driver jdbc :url "jdbc:duckdb:"
                           :catalog "att" :schema "main" :catalog-path ,att)
                          "att.main")
                         ((:driver jdbc :url "jdbc:duckdb::memory:"
                           :catalog "att" :schema "main" :catalog-path ,att)
                          "att.main")
                         ;; A relative file is the agent's to resolve.
                         ((:driver jdbc :url "jdbc:duckdb:data/home.duckdb"
                           :catalog "home" :schema "main"
                           :catalog-path "/elsewhere/data/home.duckdb")
                          nil)
                         ((:driver oracle :schema "APP") nil)))
          (ert-info ((format "%S" params))
            (should (equal (clutch-db-unreachable-namespace
                            (make-clutch-jdbc-conn :conn-id 8 :params params))
                           expected))))
      (delete-file home)
      (delete-file att))))

(ert-deftest clutch-db-test-jdbc-duckdb-switches-current-catalog-schema ()
  "DuckDB JDBC should switch a schema within the current catalog."
  (let ((conn (make-clutch-jdbc-conn
               :conn-id 8
               :params '(:driver jdbc
                         :url "jdbc:duckdb:/tmp/analytics.duckdb"
                         :rpc-timeout 9)))
        queries)
    (cl-letf (((symbol-function 'clutch-db-query)
               (lambda (_conn sql)
                 (push sql queries)
                 (cond
                  ((string-match-p "duckdb_schemas" sql)
                   (make-clutch-db-result
                    :rows '(("main") ("sales") ("odd.schema"))))
                  ((string-match-p "current_catalog" sql)
                   (make-clutch-db-result
                    :rows '(("analytics" "main" "/tmp/analytics.duckdb"))))
                  ((string-prefix-p "USE " sql)
                   (make-clutch-db-result :rows nil))
                  (t (ert-fail (format "Unexpected SQL: %s" sql)))))))
      (should
       (equal (clutch-db-list-schemas conn)
              '("main" "sales" "odd.schema")))
      (should (equal (clutch-db-current-schema conn) "main"))
      (should
       (equal (clutch-db-set-current-schema
               conn "odd.schema")
              "odd.schema"))
      (should (member "USE \"analytics\".\"odd.schema\"" queries))
      (should (equal (plist-get (clutch-jdbc-conn-params conn) :catalog)
                     "analytics"))
      (should (equal (plist-get (clutch-jdbc-conn-params conn) :schema)
                     "odd.schema"))
      (should (equal (clutch-db-update-namespace-params
                      conn '(:url "jdbc:duckdb:/tmp/analytics.duckdb"))
                     '(:url "jdbc:duckdb:/tmp/analytics.duckdb"
                       :catalog "analytics" :schema "odd.schema")))
      (should-not
       (clutch-db-list-schemas
        (make-clutch-jdbc-conn
         :params '(:driver jdbc :url "jdbc:duckdb:")))))))

(ert-deftest clutch-db-test-mysql-timeout-recovery-matrix ()
  "MySQL query, prepared execution and ER metadata timeouts recover or close."
  (require 'clutch-db-mysql)
  (require 'mysql)
  (dolist (case '((query   t   "restored MySQL connection")
                  (query   nil "timeout recovery failed")
                  (execute t   "restored MySQL connection")
                  (execute nil "timeout recovery failed")
                  (foreign-keys t "restored MySQL connection")
                  (foreign-keys nil "timeout recovery failed")
                  (referencing-keys t "restored MySQL connection")
                  (referencing-keys nil "timeout recovery failed")
                  (column-details t "restored MySQL connection")
                  (column-details nil "timeout recovery failed")))
    (pcase-let ((`(,entry ,recovers ,expected-message) case))
      (ert-info ((format "entry: %s recovers: %s" entry recovers))
        (let ((conn (make-mysql-conn :host "127.0.0.1" :port 3306
                                     :user "root" :database "test"))
              interrupted closed disconnected message)
          (cl-letf (((symbol-function 'mysql-query)
                     (lambda (_conn _sql)
                       (signal 'mysql-timeout
                               '("Timed out waiting for 4 bytes"))))
                    ((symbol-function 'mysql-prepare)
                     (lambda (_conn _sql) 'fake-stmt))
                    ((symbol-function 'mysql-execute)
                     (lambda (&rest _)
                       (signal 'mysql-timeout
                               '("Timed out waiting for 4 bytes"))))
                    ((symbol-function 'mysql-stmt-close)
                     (lambda (_stmt) (setq closed t)))
                    ((symbol-function 'clutch-db-interrupt-query)
                     (lambda (mysql-conn)
                       (should (eq mysql-conn conn))
                       (should-not closed)
                       (setq interrupted t)
                       recovers))
                    ((symbol-function 'mysql-disconnect)
                     (lambda (mysql-conn)
                       (should (eq mysql-conn conn))
                       (setq disconnected t))))
            (condition-case err
                (pcase entry
                  ('query (clutch-db-query conn "SELECT SLEEP(60)"))
                  ('execute (clutch-db-execute-params
                             conn "UPDATE t SET a = ?" '("v")))
                  ('foreign-keys (clutch-db-foreign-keys conn "t"))
                  ('referencing-keys (clutch-db-referencing-keys conn "t"))
                  ('column-details (clutch-db-column-details conn "t")))
              (clutch-db-error
               (setq message (error-message-string err)))))
          (should interrupted)
          (should (eq disconnected (not recovers)))
          (should (string-match-p expected-message message)))))))

(ert-deftest clutch-db-test-jdbc-recv-response-timeout-spares-other-connections ()
  "A silent JDBC request should retire only its own logical connection."
  (let (deleted sent)
    (cl-letf (((symbol-function 'process-live-p)
               (lambda (p) (eq p 'fake-proc)))
              ((symbol-function 'delete-process)
               (lambda (p) (setq deleted p)))
              ((symbol-function 'accept-process-output) (lambda (_p _s) nil))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (op params) (setq sent (cons op params)) 99)))
      (let* ((clutch-jdbc--agent-process 'fake-proc)
             (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
             (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
             (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
             (stuck (make-clutch-jdbc-conn :process 'fake-proc :conn-id 1))
             (bystander (make-clutch-jdbc-conn :process 'fake-proc :conn-id 2)))
        (puthash 1 stuck clutch-jdbc--connections-by-id)
        (puthash 2 bystander clutch-jdbc--connections-by-id)
        (should-error (clutch-jdbc--recv-response 41 0.0 "execute" stuck)
                      :type 'clutch-db-error)
        (should-not deleted)
        (should (eq clutch-jdbc--agent-process 'fake-proc))
        (should-not (gethash 1 clutch-jdbc--connections-by-id))
        (should (eq (gethash 2 clutch-jdbc--connections-by-id) bystander))
        (should (equal (car sent) "force-disconnect"))
        (should (eql (alist-get 'conn-id (cdr sent)) 1))))))

(ert-deftest clutch-db-test-jdbc-escape-literal-follows-backend-dialect ()
  "JDBC literal escaping should follow each backend's backslash rules."
  (require 'clutch-db-jdbc)
  (dolist (case '((clickhouse "a\\'; DROP TABLE t --" "'a\\\\''; DROP TABLE t --'")
                  (snowflake "a\\" "'a\\\\'")
                  (redshift "a\\" "'a\\\\'")
                  (oracle "a\\" "'a\\'")
                  (oracle "it's" "'it''s'")))
    (pcase-let ((`(,driver ,value ,expected) case))
      (ert-info ((format "driver: %s value: %S" driver value))
        (let ((conn (make-clutch-jdbc-conn :driver driver)))
          (should (equal (clutch-db-escape-literal conn value) expected)))))))

(ert-deftest clutch-db-test-jdbc-driver-dialects-follow-engine-lexing ()
  "JDBC statement parsing should use the target engine's lexical rules."
  (require 'clutch-db-jdbc)
  (dolist (driver '(clickhouse redshift snowflake))
    (ert-info ((format "driver: %s" driver))
      (let ((conn (make-clutch-jdbc-conn :driver driver)))
        (should (equal (clutch-db-connection-sql-dialect conn)
                       '(:backslash-escapes t :dollar-quotes t))))))
  (should (equal (clutch-db-connection-sql-dialect (make-clutch-jdbc-conn :driver 'oracle))
                 (clutch-db-sql-dialect 'oracle)))
  (should (equal (clutch-db-connection-sql-dialect
                  (make-clutch-jdbc-conn :params '(:url "jdbc:mysql://localhost:3306/app")))
                 '(:backslash-escapes t :backslash-escapes-optional t :hash-comments t)))
  (require 'clutch-db-mysql)
  (let ((mysql-default (make-mysql-conn :status-flags #x0002))
        (mysql-nbe (make-mysql-conn :status-flags #x0202))
        (hash-limit-sql "SELECT id FROM page_probe # LIMIT is intentionally absent\nORDER BY id"))
    (should (equal (clutch-db-connection-sql-dialect mysql-default)
                   '(:backslash-escapes t :hash-comments t)))
    (should (equal (clutch-db-connection-sql-dialect mysql-nbe)
                   '(:hash-comments t)))
    (should (equal (clutch-db-build-paged-sql mysql-default hash-limit-sql 0 3)
                   (concat hash-limit-sql " LIMIT 3 OFFSET 0")))
    (should (equal (clutch-db-build-paged-sql mysql-default hash-limit-sql 1 3 nil 2)
                   (concat hash-limit-sql " LIMIT 3 OFFSET 2")))
    (should (equal (clutch-db-build-paged-sql mysql-default hash-limit-sql 0 3 '("id" . "DESC"))
                   "SELECT id FROM page_probe # LIMIT is intentionally absent\n ORDER BY `id` DESC LIMIT 3 OFFSET 0"))
    (should (equal (clutch-db-build-count-sql mysql-default hash-limit-sql)
                   "SELECT COUNT(*) FROM (SELECT id FROM page_probe # LIMIT is intentionally absent\n) AS _clutch_count"))
    (should (equal (clutch-db-apply-where mysql-default hash-limit-sql "id > 2")
                   "SELECT * FROM (SELECT id FROM page_probe # LIMIT is intentionally absent\n) AS _clutch_filter WHERE id > 2"))
    (should (clutch-db-result-query-p
             mysql-default "# leading comment\nSELECT id FROM page_probe"))
    (should (equal (clutch-db-build-count-sql
                    mysql-default "# leading comment\nSELECT id FROM page_probe")
                   "SELECT COUNT(*) FROM (SELECT id FROM page_probe) AS _clutch_count"))
    (should (equal (clutch-db-build-paged-sql
                    mysql-nbe "SELECT id FROM page_probe WHERE note = 'abc\\' LIMIT 1" 0 3)
                   "SELECT id FROM page_probe WHERE note = 'abc\\' LIMIT 1"))
    (should (equal (clutch-db-build-count-sql
                    mysql-nbe "SELECT id FROM page_probe WHERE note = 'abc\\' AND label = 'ORDER BY fake' ORDER BY id")
                   "SELECT COUNT(*) FROM (SELECT id FROM page_probe WHERE note = 'abc\\' AND label = 'ORDER BY fake') AS _clutch_count"))))

(ert-deftest clutch-db-test-sqlite-select-routing-tolerates-comments-and-syntax ()
  "SQLite row-yielding detection should tolerate comments and SQL syntax."
  (require 'clutch-db-sqlite)
  (dolist (sql '("SELECT 1"
                 "-- note\nSELECT 1"
                 "/* note */ SELECT 1"
                 "\nSELECT 1"
                 "  \n  SELECT 1"
                 "VALUES (1)"
                 "INSERT INTO t VALUES (1) RETURNING id"))
    (ert-info ((format "sql: %S" sql))
      (with-temp-buffer
        (sql-mode)
        (should (clutch-db-sqlite--select-p sql)))))
  (dolist (sql '("INSERT INTO t VALUES (1)"
                 "-- note\nUPDATE t SET a = 1"))
    (ert-info ((format "sql: %S" sql))
      (should-not (clutch-db-sqlite--select-p sql)))))

(ert-deftest clutch-db-test-connect-closes-connection-when-init-fails ()
  "A connection should close when initialization exits before returning it."
  (dolist (case '((error (lambda (_conn)
                           (signal 'clutch-db-error '("boom"))))
                  (quit (lambda (_conn) (signal 'quit nil)))))
    (pcase-let ((`(,label ,init-fn) case))
      (ert-info ((format "case: %s" label))
        (let (disconnected)
          (cl-letf (((symbol-function 'clutch-backend-feature)
                     (lambda (_backend)
                       (list :require 'subr-x
                             :connect-fn (lambda (_params) 'fresh-conn))))
                    ((symbol-function 'clutch-db-init-connection) init-fn)
                    ((symbol-function 'clutch-db-disconnect)
                     (lambda (conn) (setq disconnected conn))))
            (let ((raised (condition-case _exit
                              (progn
                                (clutch-db-connect 'fake '(:host "h"))
                                nil)
                            (quit 'quit)
                            (error 'error))))
              (should (eq raised label)))
            (should (eq disconnected 'fresh-conn)))))))
  (let (disconnected)
    (cl-letf (((symbol-function 'clutch-backend-feature)
               (lambda (_backend)
                 (list :require 'subr-x
                       :connect-fn (lambda (_params) 'fresh-conn))))
              ((symbol-function 'clutch-db-init-connection) #'ignore)
              ((symbol-function 'clutch-db-disconnect)
               (lambda (conn) (setq disconnected conn))))
      (should (eq (clutch-db-connect 'fake '(:host "h")) 'fresh-conn))
      (should-not disconnected))))
(ert-deftest clutch-db-test-sqlite-result-keeps-adapter-connection ()
  "Every SQLite execution result keeps the opaque adapter connection."
  (require 'clutch-db-sqlite)
  (let ((conn (clutch-db-connect 'sqlite '(:database ":memory:"))))
    (unwind-protect
        (progn
          (dolist (sql '("CREATE TABLE audit (id INTEGER)" "SELECT 1"))
            (should (eq (clutch-db-result-connection
                         (clutch-db-query conn sql)) conn)))
          (dolist (sql '("INSERT INTO audit VALUES (?)" "SELECT ?"))
            (should (eq (clutch-db-result-connection
                         (clutch-db-execute-params conn sql '(42))) conn))))
      (clutch-db-disconnect conn))))

(ert-deftest clutch-db-test-sql-row-limits-survive-rewrites ()
  "LIMIT, TOP, FETCH and OFFSET retain the user's bounded result set."
  (let ((conn (make-clutch-jdbc-conn :driver 'sqlserver)))
    (dolist (sql '("SELECT * FROM t LIMIT 10"
                   "select * from t limit 10"
                   "SELECT * FROM t WHERE x=1 LIMIT 5 OFFSET 10"
                   "(SELECT id FROM a) UNION ALL (SELECT id FROM b) LIMIT 20"
                   "SELECT TOP 1 id FROM audit ORDER BY id DESC"
                   "SELECT ALL TOP 2 id FROM audit"
                   "SELECT DISTINCT TOP (2) id FROM audit ORDER BY id DESC"
                   "SELECT /* pagination */ TOP (2) id FROM audit ORDER BY id DESC"
                   "SELECT DISTINCT /* count */ TOP/* count */(2) id FROM audit"
                   "SELECT id FROM audit ORDER BY id DESC FETCH FIRST 1 ROW ONLY"
                   "SELECT id FROM audit FETCH /* count */ NEXT 2 ROWS ONLY"
                   "SELECT id FROM audit FETCH FIRST ROW ONLY"
                   "SELECT id FROM audit FETCH\fFIRST 1 ROW ONLY"
                   "SELECT -- page\nTOP (2) id FROM audit"
                   "SELECT id FROM audit ORDER BY id OFFSET 2 ROWS FETCH NEXT 1 ROW ONLY"))
      (should (equal (clutch-db-sql-derived-table-body sql) sql))
      (should (equal (clutch-db-build-paged-sql conn sql 0 501) sql))
      (should (string-match-p (regexp-quote sql)
                              (clutch-db-build-count-sql conn sql))))
    (dolist (sql '("SELECT * FROM (SELECT * FROM t LIMIT 5) AS s"
                   "(SELECT id FROM a LIMIT 1) UNION ALL (SELECT id FROM b)"
                   "WITH x AS (SELECT * FROM t LIMIT 3) SELECT * FROM x"
                   "SELECT * FROM t"
                   "SELECT * FROM t WHERE limitation = 1"
                   "SELECT 'TOP LIMIT FETCH OFFSET' FROM audit"
                   "SELECT id, top, fetch FROM audit ORDER BY id"
                   "SELECT top FROM audit"
                   "SELECT id FROM top"
                   "SELECT id AS top FROM audit"
                   "SELECT id FROM audit AS top"
                   "SELECT fetch FROM audit"
                   "SELECT fetch FIRST FROM audit"
                   "SELECT /* first */ id, /* second */ top(2) FROM audit"
                   "SELECT id FROM audit /* TOP 1 */"
                   "SELECT id FROM (SELECT id FROM audit LIMIT 1) q"))
      (should-not (clutch-db-sql-has-top-level-row-limit-p sql)))))

(ert-deftest clutch-db-test-row-limit-identifiers-keep-pagination ()
  "Ordinary identifiers must retain paging and SQL rewrite capabilities."
  (require 'clutch-db-sqlite)
  (let ((conn (clutch-db-connect 'sqlite '(:database ":memory:"))))
    (unwind-protect
        (progn
          (clutch-db-query conn "CREATE TABLE top(id INTEGER, top TEXT, fetch TEXT)")
          (clutch-db-query conn "INSERT INTO top VALUES(1,'a','x'),(2,'b','y'),(3,'c','z')")
          (dolist (query '("SELECT id, top FROM top ORDER BY id"
                           "SELECT id AS top, fetch FROM top ORDER BY id"))
            (should (= (length (clutch-db-result-rows
                                (clutch-db-query conn
                                                 (clutch-db-build-paged-sql
                                                  conn query 0 2 nil)))) 2))))
      (clutch-db-disconnect conn))))

(ert-deftest clutch-db-test-jdbc-stale-handle-cannot-use-reused-id ()
  "Public JDBC operations must reject retired handles before any RPC."
  (let* ((old (make-clutch-jdbc-conn :process 'old-agent :conn-id 7
                                     :params '(:driver oracle :user "APP"
                                               :rpc-timeout 30)))
         (current (make-clutch-jdbc-conn :process 'current-agent :conn-id 7
                                         :params '(:driver oracle :user "APP"
                                                   :rpc-timeout 30)))
         (clutch-jdbc--agent-process 'current-agent)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
         (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
         (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
         sent)
    (puthash 7 current clutch-jdbc--connections-by-id)
    (puthash old 17 clutch-jdbc--busy-request-ids)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--ensure-agent) #'ignore)
              ((symbol-function 'clutch-jdbc--send)
               (lambda (op _params) (push op sent) 99))
              ((symbol-function 'clutch-jdbc--recv-response)
               (lambda (&rest _)
                 '(:ok t :result (:type "query" :columns ("marker")
                                        :col-types ("VARCHAR") :rows (("NEW")) :done t)))))
      (dolist (operation
               (list (lambda () (clutch-db-query old "SELECT marker FROM probe"))
                     (lambda () (clutch-db-execute-params old "SELECT ?" '(1)))
                     (lambda () (clutch-db-commit old))
                     (lambda () (clutch-db-rollback old))
                     (lambda () (clutch-db-set-auto-commit old t))
                     (lambda () (clutch-db-interrupt-query old))
                     (lambda () (clutch-db-list-table-entries old))
                     (lambda () (clutch-db-column-details old "users"))
                     (lambda () (clutch-db-list-columns-async old "users" #'ignore))))
        (should-error (funcall operation) :type 'clutch-db-error)
        (should-not sent))
      (should (= (gethash old clutch-jdbc--busy-request-ids) 17))
      (should (equal (clutch-db-result-rows
                      (clutch-db-query current "SELECT marker FROM probe"))
                     '(("NEW"))))
      (should (equal sent '("execute"))))))

(ert-deftest clutch-db-test-jdbc-scoped-metadata-retains-current-owner ()
  "Scoped metadata calls should keep the live connection as RPC owner without cloning."
  (let* ((conn (make-clutch-jdbc-conn :process 'agent :conn-id 7
                                      :params '(:driver oracle :schema "APP")))
         (clutch-jdbc--agent-process 'agent)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
         sent-params owner)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (_op params) (setq sent-params params) 99))
              ((symbol-function 'clutch-jdbc--recv-response)
               (lambda (_id _timeout _op request-owner)
                 (setq owner request-owner)
                 '(:ok t :result (:primary-keys ("ID"))))))
      (should (equal (clutch-db-primary-key-columns conn "USERS" "REPORTING") '("ID")))
      (should (eq owner conn))
      (should (equal (alist-get 'schema sent-params) "REPORTING"))
      (should (equal (clutch-jdbc--conn-schema conn) "APP")))))

(ert-deftest clutch-db-test-jdbc-stale-disconnect-preserves-current-owner ()
  "Disconnecting an old handle must leave a new owner of its id untouched."
  (let* ((old (make-clutch-jdbc-conn :process 'old-agent :conn-id 7))
         (current (make-clutch-jdbc-conn :process 'current-agent :conn-id 7))
         (clutch-jdbc--agent-process 'current-agent)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
         (clutch-jdbc--async-callbacks (make-hash-table :test 'eql))
         (clutch-jdbc--error-details-by-conn (make-hash-table :test 'eq))
         sent)
    (puthash 7 current clutch-jdbc--connections-by-id)
    (puthash current 21 clutch-jdbc--busy-request-ids)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (&rest _) (setq sent t) 99))
              ((symbol-function 'clutch-jdbc--recv-response-nonfatal) #'ignore))
      (clutch-db-disconnect old)
      (clutch-jdbc--release-stuck-connection old)
      (should-not sent)
      (should (clutch-db-live-p current))
      (should (= (gethash current clutch-jdbc--busy-request-ids) 21)))))

(ert-deftest clutch-db-test-jdbc-execute-params-encodes-false-and-empty-as-json-arrays ()
  "JDBC execute-params should serialize :false as JSON false and always send an array."
  (let* ((conn (make-clutch-jdbc-conn
                :process 'agent :conn-id 23
                :params '(:driver jdbc :url "jdbc:postgresql://localhost/app" :rpc-timeout 12)))
         (clutch-jdbc--agent-process 'agent)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         (clutch-jdbc--busy-request-ids (make-hash-table :test 'eq))
         sent-lines)
    (puthash 23 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'process-send-string)
               (lambda (_proc text) (push text sent-lines)))
              ((symbol-function 'clutch-jdbc--recv-response)
               (lambda (_id &rest _) '(:ok t :result (:type "dml" :affected-rows 1)))))
      (clutch-db-execute-params
       conn "UPDATE t SET active = ? WHERE id = ?"
       (list (clutch-db-typed-param :false "BOOLEAN")
             (clutch-db-typed-param 42 "INTEGER")))
      (clutch-db-execute-params
       conn "UPDATE t SET id = ?, active = ?"
       (list 1 :false))
      (clutch-db-execute-params conn "DELETE FROM t" nil))
    (let ((parsed (mapcar (lambda (line)
                            (json-parse-string line :object-type 'plist
                                               :array-type 'list
                                               :null-object nil
                                               :false-object :false))
                          (nreverse sent-lines))))
      (should (equal (plist-get (plist-get (nth 0 parsed) :params) :values)
                     '(:false 42)))
      (should (equal (plist-get (plist-get (nth 1 parsed) :params) :values)
                     '(1 :false)))
      (should (string-match-p "\"values\":\\[\\]" (car sent-lines))))))

(ert-deftest clutch-db-test-jdbc-download-agent-jar-removes-temp-on-checksum-mismatch ()
  "Failed SHA-256 verification must not leave a corrupted agent jar on disk."
  (let* ((dir (make-temp-file "clutch-agent-download-" t))
         (clutch-jdbc-agent-dir dir)
         (clutch-jdbc-agent-version "9.9.9")
         (clutch-jdbc-agent-sha256 (make-string 64 ?a))
         (jar (clutch-jdbc--agent-jar)))
    (unwind-protect
        (cl-letf (((symbol-function 'url-copy-file)
                   (lambda (_url dest &optional _ok)
                     (with-temp-file dest (insert "corrupted-jar-bytes")))))
          (should-error (clutch-jdbc--download-agent-jar))
          (should-not (file-exists-p jar))
          (should-not (directory-files dir nil "\\.jar\\.part\\'")))
      (delete-directory dir t))))

(ert-deftest clutch-db-test-jdbc-agent-filter-halts-dispatch-on-protocol-error ()
  "Invalid JSON in a chunk must stop dispatch of later lines and stop the agent."
  (let* ((buf (generate-new-buffer " *clutch-filter-test*"))
         (clutch-jdbc--agent-process 'fake-proc)
         (clutch-jdbc--protocol-error nil)
         dispatched stopped)
    (unwind-protect
        (cl-letf (((symbol-function 'process-buffer) (lambda (_) buf))
                  ((symbol-function 'clutch-jdbc--dispatch-async-response)
                   (lambda (resp) (push resp dispatched)))
                  ((symbol-function 'clutch-jdbc--stop-agent)
                   (lambda () (setq stopped t))))
          (clutch-jdbc--agent-filter
           'fake-proc
           "{\"id\":1,\"ok\":true}\nnot-json\n{\"id\":2,\"ok\":true}\n")
          (should stopped)
          (should clutch-jdbc--protocol-error)
          (should (= (length dispatched) 1))
          (should (= (plist-get (car dispatched) :id) 1)))
      (when (buffer-live-p buf) (kill-buffer buf)))))

(ert-deftest clutch-db-test-jdbc-fetch-all-closes-cursor-on-error ()
  "Aborted synchronous fetch-all should send close-cursor to avoid agent leaks."
  (let* ((conn (make-clutch-jdbc-conn :process 'agent :conn-id 7
                                      :params '(:driver oracle :rpc-timeout 10)))
         (clutch-jdbc--agent-process 'agent)
         (clutch-jdbc--connections-by-id (make-hash-table :test 'eql))
         closed-cursors)
    (puthash 7 conn clutch-jdbc--connections-by-id)
    (cl-letf (((symbol-function 'process-live-p) (lambda (_) t))
              ((symbol-function 'clutch-jdbc--rpc-on-conn)
               (lambda (&rest _) (signal 'clutch-db-error '("fetch failed"))))
              ((symbol-function 'clutch-jdbc--send)
               (lambda (op params)
                 (when (equal op "close-cursor")
                   (push (alist-get 'cursor-id params) closed-cursors))
                 99)))
      (should-error (clutch-jdbc--fetch-all conn 55) :type 'clutch-db-error)
      (should (equal closed-cursors '(55))))))

(ert-deftest clutch-db-test-jdbc-limit-offset-and-type-categories ()
  "Generic JDBC should use LIMIT/OFFSET with dialect quoting and classify types accurately."
  (dolist (url '("jdbc:mysql://db/app"
                 "jdbc:mariadb://db/app"))
    (let ((conn (make-clutch-jdbc-conn :params `(:driver jdbc :url ,url))))
      (should (string-match-p
               "ORDER BY `id` DESC LIMIT 10 OFFSET 20\\'"
               (clutch-db-build-paged-sql conn "SELECT * FROM items" 2 10 '("id" . "DESC"))))
      ;; Backslash-bearing literals on generic MySQL/MariaDB JDBC must decode
      ;; identically in default mode and under NO_BACKSLASH_ESCAPES; values
      ;; without backslashes stay readable single-quoted strings.
      (should (equal (clutch-db-escape-literal conn "C:\\folder\\file")
                     "CONVERT(X'433A5C666F6C6465725C66696C65' USING utf8mb4)"))
      (should (equal (clutch-db-escape-literal conn "file\\")
                     "CONVERT(X'66696C655C' USING utf8mb4)"))
      (should (equal (clutch-db-escape-literal conn "O'Brien")
                     "'O''Brien'"))
      (should (equal (clutch-db-escape-literal conn "a\\中")
                     "CONVERT(X'615CE4B8AD' USING utf8mb4)"))))
  (dolist (url '("jdbc:sqlite:/tmp/app.db"
                 "jdbc:postgresql://db/app"))
    (let ((conn (make-clutch-jdbc-conn :params `(:driver jdbc :url ,url))))
      (should (string-match-p
               "ORDER BY \"id\" DESC LIMIT 10 OFFSET 20\\'"
               (clutch-db-build-paged-sql conn "SELECT * FROM items" 2 10 '("id" . "DESC"))))
      (should (equal (clutch-db-escape-literal conn "C:\\folder\\file")
                     "'C:\\folder\\file'"))))
  (should (eq (clutch-jdbc--type-category "BYTEA") 'blob))
  (should (eq (clutch-jdbc--type-category "INTERVAL") 'text))
  (should (eq (clutch-jdbc--type-category "INTERVAL YEAR TO MONTH") 'text))
  (should (eq (clutch-jdbc--type-category "POINT") 'text))
  (should (eq (clutch-jdbc--type-category "TIMETZ") 'time))
  (should (eq (clutch-jdbc--type-category "TIME WITH TIME ZONE") 'time))
  (should (eq (clutch-jdbc--type-category "INT4") 'numeric))
  (should (eq (clutch-jdbc--type-category "HUGEINT") 'numeric))
  (should (eq (clutch-jdbc--type-category "UHUGEINT") 'numeric))
  (should (eq (clutch-jdbc--type-category "UTINYINT") 'numeric))
  (should (eq (clutch-jdbc--type-category "UBIGINT") 'numeric))
  (should (eq (clutch-jdbc--type-category "BINARY_DOUBLE") 'numeric)))

(ert-deftest clutch-db-test-jdbc-object-definition-and-details-honor-entry-schema ()
  "Cross-schema JDBC/Oracle views, indexes, and routines should use entry :schema."
  (let ((conn (make-clutch-jdbc-conn :conn-id 7 :params '(:driver oracle :user "app")))
        calls)
    (cl-letf (((symbol-function 'clutch-jdbc--rpc)
               (lambda (_conn op params &optional _timeout)
                 (push (cons op params) calls)
                 (pcase op
                   ("get-object-ddl" '(:ddl "CREATE VIEW v AS SELECT 1 FROM DUAL"))
                   ("get-object-source" '(:source "PROCEDURE p AS BEGIN NULL; END;"))
                   ("get-index-columns" '(:columns ((:name "ID" :position 1))))))))
      (should (equal (clutch-db-object-definition
                      conn '(:name "V_SALES" :type "VIEW" :schema "REPORTING"))
                     "CREATE VIEW v AS SELECT 1 FROM DUAL"))
      (should (equal (clutch-db-object-definition
                      conn '(:name "P_RUN" :type "PROCEDURE" :schema "BATCH"))
                     "PROCEDURE p AS BEGIN NULL; END;"))
      (should (equal (clutch-db-object-details
                      conn '(:name "IDX_SALES" :type "INDEX" :schema "REPORTING"
                             :target-table "SALES"))
                     '((:name "ID" :position 1))))
      (setq calls (nreverse calls))
      (should (equal (alist-get 'schema (cdr (nth 0 calls))) "REPORTING"))
      (should (equal (alist-get 'schema (cdr (nth 1 calls))) "BATCH"))
      (should (equal (alist-get 'schema (cdr (nth 2 calls))) "REPORTING")))))

(ert-deftest clutch-db-test-mysql-schema-tables-async-uses-metadata-gate ()
  "MySQL schema-tables-async must respect foreground/socket busy gating."
  (require 'mysql)
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "app"))
        direct-sent gated-sql)
    (cl-letf (((symbol-function 'mysql-query-async)
               (lambda (&rest _) (setq direct-sent t)))
              ((symbol-function 'clutch-db-mysql--send-metadata)
               (lambda (_conn sql outcome background)
                 (should background)
                 (setq gated-sql sql)
                 (funcall outcome '(("orders") ("users")) nil)
                 t))
              ((symbol-function 'clutch-db-live-p) (lambda (_) t)))
      (let (tables)
        (should (clutch-db-schema-tables-async
                 conn "reporting" (lambda (rows) (setq tables rows))))
        (should-not direct-sent)
        (should (equal gated-sql "SHOW TABLES FROM `reporting`"))
        (should (equal tables '("orders" "users")))))))

(ert-deftest clutch-db-test-mysql-execute-params-keeps-result-when-stmt-close-fails ()
  "A failing mysql-stmt-close must not discard an already succeeded DML result."
  (require 'mysql)
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "app")))
    (cl-letf (((symbol-function 'mysql-prepare) (lambda (_c _s) 'stmt))
              ((symbol-function 'mysql-execute)
               (lambda (&rest _) (make-mysql-result :affected-rows 1)))
              ((symbol-function 'mysql-stmt-close)
               (lambda (_s) (signal 'mysql-error '("Connection closed")))))
      (let ((res (clutch-db-execute-params conn "UPDATE t SET a = ?" '(1))))
        (should (= (clutch-db-result-affected-rows res) 1))))))

(ert-deftest clutch-db-test-mysql-cross-schema-identity-and-object-metadata ()
  "MySQL unique-key identity, object definition/details, and table comment should honor schema."
  (require 'mysql)
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "current"))
        queries)
    (cl-letf (((symbol-function 'clutch-db-primary-key-columns)
               (lambda (&rest _) nil))
              ((symbol-function 'mysql-query)
               (lambda (_conn sql)
                 (push sql queries)
                 (cond
                  ((string-match-p "SHOW KEYS" sql)
                   (make-mysql-result
                    :rows '(("demo" 0 "uq_code" 1 "code" nil nil nil nil "" nil))))
                  ((string-match-p "SHOW CREATE VIEW" sql)
                   (make-mysql-result :rows '(("v_sales" "CREATE VIEW v_sales AS SELECT 1"))))
                  ((string-match-p "INFORMATION_SCHEMA.STATISTICS" sql)
                   (make-mysql-result :rows '(("code" 1 "A"))))
                  ((string-match-p "INFORMATION_SCHEMA.TABLES" sql)
                   (make-mysql-result :rows '(("cross-db comment"))))))))
      (should (equal (clutch-db-row-identity-candidates conn "demo" "other")
                     '((:kind unique-key :name "uq_code" :columns ("code")))))
      (should (equal (clutch-db-object-definition
                      conn '(:name "v_sales" :type "VIEW" :schema "other"))
                     "CREATE VIEW v_sales AS SELECT 1"))
      (should (equal (clutch-db-object-definition
                      conn '(:name "idx_code" :type "INDEX" :schema "other"
                             :target-table "demo" :unique t))
                     "CREATE UNIQUE INDEX `idx_code` ON `other`.`demo` (`code` ASC);"))
      (should (equal (clutch-db-table-comment conn "demo" "other")
                     "cross-db comment"))
      (setq queries (nreverse queries))
      (should (string-prefix-p "SHOW KEYS FROM `other`.`demo`" (nth 0 queries)))
      (should (equal (nth 1 queries) "SHOW CREATE VIEW `other`.`v_sales`"))
      (should (string-match-p "TABLE_SCHEMA = 'other'" (nth 2 queries)))
      (should (string-match-p "TABLE_SCHEMA = 'other'" (nth 3 queries))))))

(ert-deftest clutch-db-test-pg-connect-disconnects-on-quit-during-session-setup ()
  "Pressing C-g during post-connect PG setup must close the opened client."
  (require 'pgsql)
  (require 'clutch-db-pg)
  (let (disconnected quit-caught)
    (cl-letf (((symbol-function 'clutch-db-pg--ensure-client-api) #'ignore)
              ((symbol-function 'pgsql-connect) (lambda (&rest _) 'fake-pg-client))
              ((symbol-function 'clutch-db-pg--exec)
               (lambda (&rest _) (signal 'quit nil)))
              ((symbol-function 'pgsql-disconnect)
               (lambda (client) (setq disconnected client))))
      (condition-case nil
          (clutch-db-pg-connect '(:host "127.0.0.1" :database "app" :schema "sales"))
        (quit (setq quit-caught t)))
      (should quit-caught)
      (should (eq disconnected 'fake-pg-client)))))

(ert-deftest clutch-db-test-pg-schema-tables-async-uses-metadata-gate ()
  "PostgreSQL schema-tables-async must route through clutch-db-pg--send-metadata."
  (require 'pgsql)
  (require 'clutch-db-pg)
  (let ((conn (clutch-db-test--make-pg-connection :database "app"))
        direct-sent gated-sql)
    (cl-letf (((symbol-function 'pgsql-exec-async)
               (lambda (&rest _) (setq direct-sent t)))
              ((symbol-function 'clutch-db-pg--send-metadata)
               (lambda (_conn sql outcome background)
                 (should background)
                 (setq gated-sql sql)
                 (funcall outcome '(("orders")) nil)
                 t))
              ((symbol-function 'clutch-db-live-p) (lambda (_) t)))
      (let (tables)
        (should (clutch-db-schema-tables-async
                 conn "reporting" (lambda (rows) (setq tables rows))))
        (should-not direct-sent)
        (should (string-match-p "table_schema = 'reporting'" gated-sql))
        (should (equal tables '("orders")))))))

(ert-deftest clutch-db-test-pg-triggers-join-schema-and-objects-honor-entry-schema ()
  "PG triggers query must join on n.nspname, and INDEX/VIEW/SEQUENCE must honor :schema."
  (require 'pgsql)
  (require 'clutch-db-pg)
  (should (string-match-p "n\\.nspname = t\\.event_object_schema"
                          (clutch-db-pg--object-sql 'triggers)))
  (let ((conn (clutch-db-test--make-pg-connection :database "app"))
        queries)
    (cl-letf (((symbol-function 'clutch-db-pg--metadata-rows) #'identity)
              ((symbol-function 'clutch-db-pg--exec)
               (lambda (_conn sql)
                 (push sql queries)
                 (cond
                  ((string-match-p "pg_get_indexdef" sql)
                   '(("CREATE INDEX idx ON other.t (id)")))
                  ((string-match-p "pg_views" sql)
                   '(("CREATE OR REPLACE VIEW v AS SELECT 1")))
                  ((string-match-p "pg_sequences" sql)
                   '(("CREATE SEQUENCE other.seq;")))
                  (t '(("id" 1 "ASC")))))))
      (clutch-db-object-details conn '(:name "idx_part" :type "INDEX" :schema "other"))
      (clutch-db-object-definition conn '(:name "idx_part" :type "INDEX" :schema "other"))
      (clutch-db-object-definition conn '(:name "v_sales" :type "VIEW" :schema "other"))
      (clutch-db-object-definition conn '(:name "seq_id" :type "SEQUENCE" :schema "other"))
      (setq queries (nreverse queries))
      (should (string-match-p "idx\\.relkind IN ('i', 'I')" (nth 0 queries)))
      (should (string-match-p "n\\.nspname = 'other'" (nth 0 queries)))
      (should (string-match-p "idx\\.relkind IN ('i', 'I')" (nth 1 queries)))
      (should (string-match-p "n\\.nspname = 'other'" (nth 1 queries)))
      (should (string-match-p "CREATE OR REPLACE VIEW %I\\.%I AS" (nth 2 queries)))
      (should (string-match-p "schemaname = 'other'" (nth 2 queries)))
      (should (string-match-p "schemaname = 'other'" (nth 3 queries))))))

(ert-deftest clutch-db-test-sqlite-composite-primary-key-order ()
  "SQLite composite primary keys must follow PRAGMA table_info pk ordinal."
  (skip-unless (and (fboundp 'sqlite-available-p) (sqlite-available-p)))
  (let ((conn (clutch-db-connect 'sqlite '(:database ":memory:"))))
    (unwind-protect
        (progn
          (clutch-db-query
           conn "CREATE TABLE pair_pk (a INT, b INT, PRIMARY KEY (b, a))")
          (should (equal (clutch-db-primary-key-columns conn "pair_pk")
                         '("b" "a"))))
      (clutch-db-disconnect conn))))

(ert-deftest clutch-db-test-mongodb-browseable-objects-single-listing ()
  "MongoDB browseable object entries should only list collections once."
  (require 'clutch-mongodb)
  (let ((conn (make-clutch-mongodb-conn :database "shop"))
        (calls 0))
    (cl-letf (((symbol-function 'clutch-db-list-tables)
               (lambda (_conn)
                 (cl-incf calls)
                 '("orders" "users"))))
      (should (equal (clutch-db-browseable-object-entries conn)
                     '((:name "orders" :schema "shop" :type "COLLECTION")
                       (:name "users" :schema "shop" :type "COLLECTION"))))
      (should (= calls 1)))))

(ert-deftest clutch-db-test-mysql-set-current-schema-timeout-without-refresh ()
  "MySQL schema-switch timeout recovery must not call unbound refresh helpers."
  (require 'mysql)
  (require 'clutch-db-mysql)
  (let ((conn (make-mysql-conn :database "app"))
        disconnected)
    (cl-letf (((symbol-function 'mysql-select-database)
               (lambda (&rest _) (signal 'mysql-timeout '("timed out"))))
              ((symbol-function 'clutch-db-mysql--drain-interrupted-response)
               (lambda (&rest _) t))
              ((symbol-function 'mysql-refresh-current-database) nil)
              ((symbol-function 'mysql-disconnect)
               (lambda (_c) (setq disconnected t))))
      (should-error (clutch-db-set-current-schema conn "other")
                    :type 'clutch-db-error)
      (should disconnected))))

;;; clutch-db-test.el ends here
