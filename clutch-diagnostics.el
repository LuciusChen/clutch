;;; clutch-diagnostics.el --- Debug capture and diagnostics -*- lexical-binding: t; -*-

;; SPDX-License-Identifier: GPL-3.0-or-later

;;; Commentary:

;; Debug capture and diagnostic records for Clutch.

;;; Code:

(require 'cl-lib)
(require 'clutch-backend)
(require 'subr-x)

(defcustom clutch-debug-event-limit 25
  "Maximum number of recent trace events kept in the debug buffer.
Only recorded while `clutch-debug-mode' is enabled."
  :type 'natnum
  :group 'clutch)

(defconst clutch-debug-buffer-name "*clutch-debug*"
  "Name of the dedicated clutch debug buffer.")

(defvar clutch-connection)

;;;###autoload (autoload 'clutch-debug-mode "clutch" nil t)
(define-minor-mode clutch-debug-mode
  "Capture additional redacted troubleshooting data for clutch workflows.
When enabled, clutch records a bounded recent-event trace in the dedicated
`*clutch-debug*' buffer.  JDBC requests also ask the agent for an optional
debug payload."
  :global t
  :group 'clutch
  :lighter " ClutchDbg"
  (when clutch-debug-mode
    (clutch--clear-debug-capture)
    (clutch--replay-problem-records-to-debug-buffer)))

(defvar-local clutch--buffer-error-details nil
  "Current problem record scoped to this buffer.")

(defvar clutch--problem-records-by-conn (make-hash-table :test 'eq :weakness 'key)
  "Problem provenance keyed by live connection object.
Each value is a plist containing :buffer and :problem.")

(defvar clutch--debug-buffer-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map special-mode-map)
    (define-key map (kbd "q") #'quit-window)
    map)
  "Keymap for `clutch--debug-buffer-mode'.")

(define-derived-mode clutch--debug-buffer-mode special-mode "clutch-debug"
  "Mode for inspecting the dedicated clutch debug buffer.")

(defun clutch--debug-buffer ()
  "Return the dedicated clutch debug buffer, creating it if needed."
  (let ((buf (get-buffer-create clutch-debug-buffer-name)))
    (with-current-buffer buf
      (unless (derived-mode-p 'clutch--debug-buffer-mode)
        (clutch--debug-buffer-mode))
      (setq-local header-line-format " Clutch debug capture"))
    buf))

(defun clutch--debug-buffer-source-label (buffer)
  "Return a human-readable source label for BUFFER."
  (when (buffer-live-p buffer)
    (buffer-name buffer)))

(defun clutch--debug-buffer-connection-label (connection)
  "Return a human-readable connection label for CONNECTION."
  (when-let* ((backend (and connection
                            (clutch-db-backend-key connection))))
    (let* ((display-name (clutch-db-display-name connection))
           (database (clutch-db-database connection))
           (user (clutch-db-user connection))
           (host (clutch-db-host connection))
           (port (clutch-db-port connection))
           (endpoint (or (and (stringp host)
                              (not (string-empty-p host))
                              host)
                         display-name
                         (symbol-name backend))))
      (if (eq backend 'sqlite)
          (format "sqlite:%s" (or database ""))
        (concat (if (and (stringp user) (not (string-empty-p user)))
                    (format "%s@" user)
                  "")
                endpoint
                (if port (format ":%s" port) "")
                (if database (format "/%s" database) ""))))))

(defun clutch--remember-recoverable-metadata-warning
    (connection op err &optional context)
  "Record a recoverable metadata warning for CONNECTION and operation OP.
ERR is the original condition object.  Optional CONTEXT is attached to the
debug event when `clutch-debug-mode' is enabled."
  (when clutch-debug-mode
    (let ((buffer (current-buffer))
          (summary (clutch--humanize-db-error (clutch-db--error-message err)))
          (backend (and connection (clutch-db-backend-key connection))))
      (clutch--remember-debug-event
       :buffer buffer
       :connection connection
       :op op
       :phase "warning"
       :backend backend
       :summary summary
       :context context))))

(defun clutch--debug-format-label (key)
  "Return a human-readable label for KEY."
  (capitalize
   (replace-regexp-in-string
    "-" " "
    (string-remove-prefix ":" (format "%s" key)))))

(defun clutch--debug-indent-block (text spaces)
  "Indent TEXT by SPACES."
  (let ((prefix (make-string spaces ?\s)))
    (string-join
     (mapcar (lambda (line)
               (if (string-empty-p line)
                   line
                 (concat prefix line)))
             (split-string (string-trim-right text) "\n"))
     "\n")))

(defun clutch--debug-format-plist-data (plist)
  "Return a human-readable string for PLIST."
  (with-temp-buffer
    (cl-loop for (key val) on plist by #'cddr
             do (clutch--debug-insert-field
                 (clutch--debug-format-label key) val))
    (string-trim-right (buffer-string))))

(defun clutch--debug-format-list-data (items)
  "Return a human-readable string for ITEMS."
  (string-join
   (cl-loop for item in items
            for rendered = (clutch--debug-format-data item)
            when rendered
            collect (if (string-match-p "\n" rendered)
                        (concat "-\n" (clutch--debug-indent-block rendered 2))
                      (concat "- " rendered)))
   "\n"))

(defun clutch--debug-format-data (data)
  "Return a human-readable string for DATA."
  (cond
   ((null data) nil)
   ((stringp data) data)
   ((vectorp data) (clutch--debug-format-data (append data nil)))
   ((and (listp data) (keywordp (car-safe data)))
    (clutch--debug-format-plist-data data))
   ((listp data)
    (clutch--debug-format-list-data data))
   (t (format "%s" data))))

(defun clutch--debug-insert-field (label value)
  "Insert LABEL and VALUE into the current debug output buffer."
  (when-let* ((rendered (clutch--debug-format-data value)))
    (if (string-match-p "\n" rendered)
        (insert (format "%s:\n%s\n"
                        label
                        (clutch--debug-indent-block rendered 2)))
      (insert (format "%s: %s\n" label rendered)))))

(defun clutch--debug-insert-section (title value)
  "Insert a TITLE section containing VALUE into the current debug buffer."
  (when-let* ((rendered (clutch--debug-format-data value)))
    (insert "\n" title "\n")
    (insert (clutch--debug-indent-block rendered 2) "\n")))

(defun clutch--debug-insert-fields (fields)
  "Insert FIELDS into the current debug buffer.
Each field is a cons cell (LABEL . VALUE)."
  (dolist (field fields)
    (clutch--debug-insert-field (car field) (cdr field))))

(defun clutch--debug-insert-sections (sections)
  "Insert SECTIONS into the current debug buffer.
Each section is a cons cell (TITLE . VALUE)."
  (dolist (section sections)
    (clutch--debug-insert-section (car section) (cdr section))))

(defun clutch--debug-context-without-inline-sql (context)
  "Return CONTEXT plist without inline SQL payload entries."
  (when context
    (cl-loop for (key val) on context by #'cddr
             unless (memq key '(:generated-sql :sql))
             append (list key val))))

(defun clutch--trim-debug-buffer-events ()
  "Delete trace entries beyond `clutch-debug-event-limit' from this buffer."
  (let ((pos (point-min)) ranges)
    (while (and (< pos (point-max))
                (setq pos (text-property-any
                           pos (point-max) 'clutch-debug-trace-event t)))
      (let ((end (next-single-property-change
                  pos 'clutch-debug-trace-event nil (point-max))))
        (push (cons pos end) ranges)
        (setq pos end)))
    (dolist (range (nthcdr (max 0 clutch-debug-event-limit) ranges))
      (delete-region (max (point-min) (- (car range) 2)) (cdr range)))))

(defun clutch--redact-url (url &optional legacy)
  "Mask URL credentials.  LEGACY reproduces old console file names."
  (let ((case-fold-search t)
        (gap (if legacy "" "[ \t]*")))
    (replace-regexp-in-string
     (concat "\\([?&;]" gap "\\(?:"
             (if legacy
                 ;; Keep the old filenames reproducible with their exact key list.
                 (rx (or "access_token" "pass" "password" "passwd" "private_key"
                         "private-key" "pwd" "secret" "token"))
               (rx (or "pass" "private_key" "private-key"
                       (seq (* (in alnum "_.-"))
                            (or "password" "passwd" "pwd" "secret" "token"
                                "cookie" "authorization" "credential" "credentials")))))
             "\\)" gap "=" gap "\\)"
             (if legacy "[^&;]*"
               (concat "\\(?:" (rx "{" (* (or (not (in "}\n")) "}}")) "}") "\\|"
                       ;; SQL Server ends unbraced properties at a semicolon.
                       (if (string-match-p "jdbc:sqlserver://" url)
                           "[^;\r\n]*" "[^;& \t\r\n]*")
                       "\\)")))
     "\\1REDACTED"
     (if legacy url
       (replace-regexp-in-string
        (rx (or "jdbc:sqlserver://"
                (seq (group "jdbc:oracle:thin:" (+ (not (in "/@ \t\r\n"))) "/")
                     (or (seq "\"" (* (not (in "\"\n"))) "\"")
                         (+ (not (in "@ \t\r\n")))) "@")
                (seq (group "://" (* (not (in "/@?#: \t\r\n"))) ":")
                     (* (not (in "/@?# \t\r\n"))) "@")))
        (lambda (match)
          ;; SQL Server's authority ends before its semicolon properties.
          (if-let* ((prefix (or (match-string 1 match) (match-string 2 match))))
              (concat prefix "REDACTED@")
            match))
        url t t)) t)))

(defun clutch--redact-diagnostic-urls (text)
  "Mask connection credentials in URLs embedded in TEXT."
  (replace-regexp-in-string (rx (or "jdbc:" "://") (* nonl))
                            #'clutch--redact-url text t t))

(defun clutch--append-debug-buffer-entry (heading body &optional trace-event)
  "Append HEADING and BODY to the dedicated debug buffer.
When TRACE-EVENT is non-nil, mark the entry and enforce the trace limit."
  (with-current-buffer (clutch--debug-buffer)
    (let ((inhibit-read-only t))
      (goto-char (point-max))
      (unless (bobp)
        (let ((start (point)))
          (insert "\n\n")
          (remove-text-properties
           start (point) '(clutch-debug-trace-event nil))))
      (let ((start (point)))
        (insert heading "\n")
        (insert (make-string (length heading) ?-) "\n")
        (when body
          (insert (clutch--redact-diagnostic-urls body)))
        (unless (or (bobp) (eq (char-before) ?\n))
          (insert "\n"))
        (when trace-event
          (put-text-property start (point) 'clutch-debug-trace-event t)
          (clutch--trim-debug-buffer-events))))))

(defun clutch--append-problem-record-to-debug-buffer (buffer connection problem)
  "Append PROBLEM for BUFFER and CONNECTION to the dedicated debug buffer."
  (when (and clutch-debug-mode problem)
    (let* ((backend (plist-get problem :backend))
           (diag (plist-get problem :diag))
           (debug-payload (plist-get problem :debug))
           (stderr-tail (plist-get problem :stderr-tail))
           (context (plist-get diag :context))
           (sql (plist-get context :sql))
           (generated-sql (plist-get context :generated-sql))
           (display-context
            (clutch--debug-context-without-inline-sql context))
           (body
            (with-temp-buffer
              (clutch--debug-insert-fields
               `(("Recorded" . ,(format-time-string "%F %T"))
                 ("Backend" . ,(and backend (upcase (symbol-name backend))))
                 ("Source" . ,(clutch--debug-buffer-source-label buffer))
                 ("Connection" . ,(clutch--debug-buffer-connection-label connection))
                 ("Summary" . ,(plist-get problem :summary))
                 ("Category" . ,(plist-get diag :category))
                 ("Operation" . ,(plist-get diag :op))
                 ("Request ID" . ,(plist-get diag :request-id))
                 ("Conn ID" . ,(plist-get diag :conn-id))
                 ("Exception" . ,(plist-get diag :exception-class))
                 ("SQLState" . ,(plist-get diag :sql-state))
                 ("Vendor code" . ,(plist-get diag :vendor-code))
                 ("Raw message" . ,(plist-get diag :raw-message))))
              (clutch--debug-insert-sections
               `(("SQL" . ,sql)
                 ("Generated SQL" . ,generated-sql)
                 ("Context" . ,display-context)
                 ("Cause chain" . ,(plist-get diag :cause-chain))
                 ("Backend debug" . ,debug-payload)
                 ("Agent stderr tail" . ,stderr-tail)))
              (string-trim-right (buffer-string)))))
      (clutch--append-debug-buffer-entry "Problem" body))))

(defun clutch--append-debug-event-to-buffer (buffer connection event)
  "Append EVENT for BUFFER and CONNECTION to the dedicated debug buffer."
  (let* ((backend (plist-get event :backend))
         (body
          (with-temp-buffer
            (clutch--debug-insert-fields
             `(("Recorded" . ,(plist-get event :time))
               ("Operation" . ,(plist-get event :op))
               ("Phase" . ,(plist-get event :phase))
               ("Backend" . ,(and backend (upcase (symbol-name backend))))
               ("Source" . ,(clutch--debug-buffer-source-label buffer))
               ("Connection" . ,(clutch--debug-buffer-connection-label connection))
               ("Elapsed" . ,(when-let* ((elapsed (plist-get event :elapsed)))
                               (if (< elapsed 1.0)
                                   (format "%dms" (round (* elapsed 1000)))
                                 (format "%.3fs" elapsed))))
               ("Summary" . ,(plist-get event :summary))
               ("SQL preview" . ,(plist-get event :sql-preview))))
            (clutch--debug-insert-sections
             `(("Context" . ,(plist-get event :context))))
            (string-trim-right (buffer-string)))))
    (clutch--append-debug-buffer-entry "Trace Event" body t)))

(defun clutch--clear-debug-capture ()
  "Reset the dedicated debug buffer for a new capture window."
  (with-current-buffer (clutch--debug-buffer)
    (let ((inhibit-read-only t))
      (erase-buffer)
      (insert (format "Clutch Debug\n============\nStarted: %s\n"
                      (format-time-string "%F %T"))))))

(defun clutch--replay-problem-records-to-debug-buffer ()
  "Replay stored problem records into the dedicated debug buffer.
This preserves historical failure context when debug capture starts after a
problem was already recorded."
  (let (records)
    (dolist (buf (buffer-list))
      (with-current-buffer buf
        (when clutch--buffer-error-details
          (cl-pushnew (list :buffer buf
                            :connection clutch-connection
                            :problem clutch--buffer-error-details)
                      records :test #'equal))))
    (maphash
     (lambda (connection provenance)
       (cl-pushnew (list :buffer (plist-get provenance :buffer)
                         :connection connection
                         :problem (plist-get provenance :problem))
                   records :test #'equal))
     clutch--problem-records-by-conn)
    (when records
      (clutch--append-debug-buffer-entry
       "Historical Problems"
       "Recorded before debug mode was enabled.")
      (dolist (entry (nreverse records))
        (clutch--append-problem-record-to-debug-buffer
         (plist-get entry :buffer)
         (plist-get entry :connection)
         (plist-get entry :problem))))))

(defun clutch--redact-problem-data (value)
  "Copy diagnostic VALUE with credentials masked in its strings."
  (cond ((stringp value) (clutch--redact-diagnostic-urls value))
        ((consp value) (cons (clutch--redact-problem-data (car value))
                             (clutch--redact-problem-data (cdr value))))
        ((vectorp value) (cl-map 'vector #'clutch--redact-problem-data value))
        (t value)))

(defun clutch--remember-problem-record (&rest args)
  "Store the current problem record described by ARGS.
Recognized keys are :buffer, :connection, and :problem.  Problem records are
stored buffer-locally and, when CONNECTION is non-nil, with their source
buffer in the shared connection-scoped registry."
  (let* ((buffer (or (plist-get args :buffer) (current-buffer)))
         (connection (plist-get args :connection))
         (problem (clutch--redact-problem-data (plist-get args :problem))))
    (when (and buffer (buffer-live-p buffer))
      (with-current-buffer buffer
        (setq-local clutch--buffer-error-details problem)))
    (when connection
      (if problem
          (puthash connection
                   (list :buffer (and (buffer-live-p buffer) buffer)
                         :problem problem)
                   clutch--problem-records-by-conn)
        (remhash connection clutch--problem-records-by-conn)))
    (when problem
      (clutch--append-problem-record-to-debug-buffer buffer connection problem))
    problem))

(defun clutch--forget-problem-record (&optional buffer connection)
  "Forget the current problem record for BUFFER and CONNECTION.
When BUFFER is non-nil, remove the connection record only when BUFFER owns it.
A nil BUFFER explicitly clears the connection-scoped record."
  (when (and buffer (buffer-live-p buffer))
    (with-current-buffer buffer
      (setq-local clutch--buffer-error-details nil)))
  (when connection
    (let ((record (gethash connection clutch--problem-records-by-conn)))
      (when (or (not buffer)
                (eq (plist-get record :buffer) buffer))
        (remhash connection clutch--problem-records-by-conn)))))

(defun clutch--forget-problem-records-for-connection (connection)
  "Forget problem records for CONNECTION across all attached buffers."
  (when connection
    (remhash connection clutch--problem-records-by-conn)
    (dolist (buf (buffer-list))
      (when (eq (buffer-local-value 'clutch-connection buf) connection)
        (with-current-buffer buf
          (setq-local clutch--buffer-error-details nil))))))

(defun clutch--clear-connection-problem-capture (connection)
  "Forget problem records and backend-local diagnostics for CONNECTION."
  (when connection
    (clutch--forget-problem-records-for-connection connection)
    (clutch-db-clear-error-details connection)))

(defun clutch--debug-sql-preview (sql)
  "Return a compact single-line preview of SQL."
  (when sql
    (truncate-string-to-width
     (replace-regexp-in-string "[\n\r\t ]+" " " (string-trim (clutch--redact-diagnostic-urls sql)))
     160 0 nil "...")))

(defun clutch--normalize-debug-event (event)
  "Return EVENT normalized for display."
  (let ((normalized (copy-tree event)))
    (unless (plist-get normalized :time)
      (setq normalized
            (plist-put normalized :time
                       (format-time-string "%F %T"))))
    (when-let* ((sql (plist-get normalized :sql)))
      (setq normalized (plist-put normalized :sql-preview
                                  (clutch--debug-sql-preview sql)))
      (setq normalized (plist-put normalized :sql-length (length sql)))
      (cl-remf normalized :sql))
    normalized))

(defun clutch--remember-debug-event (&rest event)
  "Record EVENT for the current buffer and optional connection.
Recognized keys include :buffer, :connection, :op, :phase, :summary, :sql,
:backend, :context, and :elapsed.  Recording is disabled unless
`clutch-debug-mode' is non-nil."
  (when clutch-debug-mode
    (let* ((buffer (or (plist-get event :buffer) (current-buffer)))
           (conn (plist-get event :connection))
           (normalized (clutch--normalize-debug-event event)))
      (cl-remf normalized :buffer)
      (cl-remf normalized :connection)
      (when (and conn (not (plist-member normalized :backend)))
        (setq normalized
              (plist-put normalized :backend (clutch-db-backend-key conn))))
      (clutch--append-debug-event-to-buffer buffer conn normalized)
      normalized)))

(defun clutch--debug-workflow-message (message)
  "Return MESSAGE annotated with the single debug-buffer workflow."
  (setq message (clutch--redact-diagnostic-urls message))
  (if (or (string-match-p (regexp-quote clutch-debug-buffer-name) message)
          (string-match-p
           "Run M-x clutch-jdbc-\\(ensure-agent\\|install-driver\\)" message))
      message
    (if clutch-debug-mode
        (format "%s See %s for details." message clutch-debug-buffer-name)
      (format "%s Enable clutch-debug-mode, reproduce the failure, then inspect %s."
              message clutch-debug-buffer-name))))


(defun clutch--db-error-details (err backend)
  "Return structured details for ERR on BACKEND, filling missing fields."
  (let* ((message (clutch-db--error-message err))
         (details (and (memq 'clutch-db-error (get (car err) 'error-conditions))
                       (copy-tree (nth 2 err))))
         (diag (plist-get details :diag)))
    (when (and backend (not (plist-member details :backend)))
      (setq details (plist-put details :backend backend)))
    (unless (plist-get details :summary)
      (setq details (plist-put details :summary (clutch--humanize-db-error message))))
    (unless (plist-get diag :raw-message)
      (setq diag (plist-put diag :raw-message message)))
    (plist-put details :diag diag)))

(defun clutch--make-buffer-query-error-details
    (connection sql err &optional extra-context)
  "Return structured error details for a failed SQL execution on CONNECTION.
SQL is the user-visible statement.  ERR is the original signaled condition.
EXTRA-CONTEXT is merged into the diagnostic context when non-nil."
  (let* ((details (clutch--db-error-details err (and connection (clutch-db-backend-key connection))))
         (diag (plist-get details :diag))
         (context (append extra-context (plist-get diag :context))))
    (unless (or (plist-get context :generated-sql)
                (plist-get context :sql))
      (setq context (plist-put context :sql sql)))
    (setq diag (plist-put diag :context context))
    (plist-put details :diag diag)))

(defun clutch--remember-buffer-query-error-details
    (buffer connection sql err &optional extra-context)
  "Store the failed SQL execution details for BUFFER.
CONNECTION, SQL and ERR describe the failed query.
EXTRA-CONTEXT is merged into the diagnostic context when non-nil."
  (when (buffer-live-p buffer)
    (clutch--remember-problem-record
     :buffer buffer
     :connection connection
     :problem (clutch--make-buffer-query-error-details
               connection sql err extra-context))))

(defun clutch--remember-query-error
    (buffer connection op sql err &optional context)
  "Capture a failed query-like OP for BUFFER on CONNECTION.
SQL is the generated statement and ERR is the original condition.
Optional CONTEXT is merged into the stored problem and debug event.
Return `(MESSAGE . SUMMARY)' for the failure."
  (let* ((problem (or (clutch--remember-buffer-query-error-details
                       buffer connection sql err context)
                      (clutch--redact-problem-data
                       (clutch--make-buffer-query-error-details
                        connection sql err context))))
         (message (or (plist-get (plist-get problem :diag) :raw-message)
                      (clutch--redact-diagnostic-urls (clutch-db--error-message err))))
         (summary (or (plist-get problem :summary)
                      (clutch--humanize-db-error message))))
    (when clutch-debug-mode
      (clutch--remember-debug-event
       :buffer buffer
       :connection connection
       :op op
       :phase "error"
       :summary summary
       :sql sql
       :context context))
    (cons message summary)))

(defun clutch--remember-execute-error (buffer connection sql err &optional context)
  "Capture a failed execute path for BUFFER on CONNECTION.
SQL is the user-visible statement and ERR is the original condition.
Optional CONTEXT is merged into the debug event.  Return
`(MESSAGE . SUMMARY)' for the failure."
  (clutch--remember-query-error buffer connection "execute" sql err context))


(provide 'clutch-diagnostics)

;;; clutch-diagnostics.el ends here
