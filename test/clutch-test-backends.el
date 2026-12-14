;;; clutch-test-backends.el --- Backend matrix for tests -*- lexical-binding: t; -*-

;;; Commentary:

;; Shared backend capability matrix used by unit and live tests.

;;; Code:

(require 'cl-lib)

(defvar clutch-test-backend)
(defvar clutch-test-host)
(defvar clutch-test-port)
(defvar clutch-test-user)
(defvar clutch-test-password)
(defvar clutch-test-database)
(defvar clutch-test-url)
(defvar clutch-test-display-name)
(defvar clutch-test-props)
(defvar clutch-test-driver-class nil)

(defconst clutch-test-live-backends
  '((:id mysql
     :backend mysql
     :display-name "MySQL"
     :sleep-sql "SELECT * FROM (SELECT SLEEP(%d)) t"
     :capabilities (:result-workflow :updateable-workflow :manual-savepoint
                    :object-describe :duplicate-column-join :async-cancel))
    (:id pg
     :backend pg
     :display-name "PostgreSQL"
     :sleep-sql "SELECT pg_sleep(%d)"
     :capabilities (:result-workflow :updateable-workflow :manual-savepoint
                    :object-describe :ctid-row-identity :async-cancel
                    :data-modifying-cte :select-into))
    (:id sqlserver
     :backend sqlserver
     :display-name "SQL Server"
     :sleep-sql "WAITFOR DELAY '00:00:%02d'"
     :capabilities (:result-workflow :updateable-workflow :manual-savepoint
                    :object-describe :async-cancel :select-into))
    (:id oracle
     :backend oracle
     :display-name "Oracle"
     :sleep-sql "SELECT COUNT(*) FROM (SELECT LEVEL n FROM dual CONNECT BY LEVEL <= %d00000), (SELECT LEVEL n FROM dual CONNECT BY LEVEL <= 100000)"
     :capabilities (:result-workflow :updateable-workflow :manual-savepoint
                    :uppercase-identifiers :async-cancel))
    (:id clickhouse
     :backend clickhouse
     :display-name "ClickHouse"
     :sleep-sql "SELECT sum(cityHash64(number)) FROM numbers(%d * 1000000000)"
     :capabilities (:result-workflow :clickhouse-engine :async-cancel))
    (:id duckdb
     :backend jdbc
     :display-name "DuckDB"
     :url-prefix "jdbc:duckdb:"
     ;; Digits are appended because 30 * 100000000 overflows DuckDB's INTEGER.
     :sleep-sql "SELECT count(*) FROM range(%d00000000) a, range(100) b"
     :capabilities (:result-workflow :updateable-workflow :async-cancel))
    (:id jdbc
     :backend jdbc
     :display-name "Generic JDBC"
     :capabilities nil))
  "Backend descriptors used by live workflow tests.

Each descriptor names the backend identity and behavioral capabilities that
`clutch-test-live.el' can select against.")

(defun clutch-test-live-backend-descriptor (&optional backend url)
  "Return the live workflow descriptor for BACKEND and URL.

When BACKEND is nil, use `clutch-test-backend'.  When URL is nil, use
`clutch-test-url'."
  (let ((backend (or backend clutch-test-backend))
        (url (or url clutch-test-url)))
    (cl-loop for descriptor in clutch-test-live-backends
             for descriptor-backend = (plist-get descriptor :backend)
             for prefix = (plist-get descriptor :url-prefix)
             when (and (eq descriptor-backend backend)
                       (if prefix
                           (and (stringp url)
                                (string-prefix-p prefix url))
                         t))
             return descriptor)))

(defun clutch-test-live-backend-id (&optional backend url)
  "Return the live workflow backend id for BACKEND and URL."
  (or (plist-get (clutch-test-live-backend-descriptor backend url) :id)
      (or backend clutch-test-backend)))

(defun clutch-test-live-backend-capability-p (capability
                                             &optional backend url)
  "Return non-nil when the live backend supports CAPABILITY."
  (when-let* ((descriptor (clutch-test-live-backend-descriptor backend url)))
    (memq capability (plist-get descriptor :capabilities))))

(defun clutch-test-capability-skip-message (capability)
  "Return an ERT skip message for tests that require CAPABILITY."
  (format "Live test covers %s"
          (mapconcat #'identity
                     (cl-loop for descriptor in clutch-test-live-backends
                              when (memq capability
                                         (plist-get descriptor :capabilities))
                              collect (plist-get descriptor :display-name))
                     "/")))

(defun clutch-test--live-connect-params ()
  "Return connection params for `clutch-test--with-conn'."
  (let ((params (if clutch-test-url
                    (list :url clutch-test-url)
                  (list :host clutch-test-host
                        :port clutch-test-port
                        :database clutch-test-database))))
    (when clutch-test-user
      (setq params (plist-put params :user clutch-test-user)))
    (when clutch-test-password
      (setq params (plist-put params :password clutch-test-password)))
    (when clutch-test-display-name
      (setq params (plist-put params :display-name clutch-test-display-name)))
    (when clutch-test-driver-class
      (setq params (plist-put params :driver-class clutch-test-driver-class)))
    (when clutch-test-props
      (setq params (plist-put params :props clutch-test-props)))
    params))

(defun clutch-test--live-column-name (name)
  "Return NAME using the live backend's metadata identifier case."
  (if (clutch-test-live-backend-capability-p :uppercase-identifiers)
      (upcase name)
    name))

(provide 'clutch-test-backends)

;;; clutch-test-backends.el ends here
