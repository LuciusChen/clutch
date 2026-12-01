;;; clutch-query.el --- SQL execution and result workflow -*- lexical-binding: t; -*-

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

;; SQL editing mode, query console, REPL, dispatch menu, SQL literal
;; conversion, pagination, execution, and indirect edit buffers for clutch.
;;
;; This module is required by `clutch.el' — do not require `clutch' here.

;;; Code:

(require 'clutch-backend)
(require 'clutch-connection)
(require 'clutch-diagnostics)
(require 'clutch-schema)
(require 'clutch-sql)
(require 'clutch-ui)
(require 'cl-lib)
(require 'comint)
(require 'sql)
(require 'transient)
(require 'xref)

;;;; Configuration

(defcustom clutch-console-directory
  (expand-file-name "clutch" user-emacs-directory)
  "Directory for persisting query console buffer content."
  :type 'directory
  :group 'clutch)

(defcustom clutch-console-yank-cleanup t
  "When non-nil, clean whitespace in pasted text in query consoles.
After `yank', `yank-pop', or `clipboard-yank' in a query console buffer,
trailing whitespace, mixed indentation, and CRLF line endings are
cleaned up in the pasted region only."
  :type 'boolean
  :group 'clutch)

(defcustom clutch-high-risk-query-confirmation 'typed
  "How to confirm SQL that can affect every row in a table.
This applies to TRUNCATE and UPDATE or DELETE without an effective WHERE
condition.  The value `typed' requires entering the exact token YES;
`yes-or-no' uses an ordinary confirmation prompt; nil disables confirmation
for these queries.  Other destructive SQL keeps its ordinary confirmation."
  :type '(choice (const :tag "Require typing YES" typed)
                 (const :tag "Use an ordinary yes-or-no prompt" yes-or-no)
                 (const :tag "Do not confirm" nil))
  :group 'clutch)

(defcustom clutch-pulse-statement-at-point t
  "Non-nil means flash the range Clutch picks around point to execute.
This applies to `clutch-execute-dwim' without an active region and to
the Redis command at point.  The flash marks what Clutch picked and
comes before any confirmation, so a statement that is declined still
flashes.  A region or the whole buffer was chosen by the user and does
not flash.  The flash uses `pulse', so `pulse-flag' and
`pulse-highlight-start-face' apply."
  :type 'boolean
  :group 'clutch)

(defvar-local clutch--last-query nil
  "Last executed SQL query string.")

(defvar-local clutch--last-result-buffer nil
  "Latest result buffer produced from this query source buffer.")

(declare-function clutch-result--display-error
                  "clutch-result"
                  (connection sql summary message &optional elapsed hint))
(declare-function clutch-result--display "clutch-result" (result sql elapsed))
(declare-function clutch-result--check-pending-changes "clutch-result" ())
(declare-function clutch-result--display-select
                  "clutch-result"
                  (connection sql result elapsed &rest keyword-args))
(declare-function clutch-act-dwim "clutch-object" (&optional entry))
(declare-function clutch-jump "clutch-object" (&optional entry))
(declare-function clutch-describe-dwim "clutch-object" (&optional entry))

;;;; Query console

(defvar-local clutch--console-name nil
  "Display name if this buffer is a query console, nil otherwise.
Set by `clutch-query-console'; used for buffer display and persistence.")

(defvar-local clutch--console-storage-name nil
  "Stable storage identity for this query console, or nil.
When nil, console persistence falls back to `clutch--console-name'.")

(defvar-local clutch--console-ad-hoc-params nil
  "Connection params for a query console not backed by a saved profile.")

(defun clutch--install-query-keybindings (map dispatch &optional line-command)
  "Install console keys in MAP, with DISPATCH as its menu.
When LINE-COMMAND is given, bind it in place of statement and range execution."
  (define-key map (kbd "C-c C-c") (or line-command #'clutch-execute-dwim))
  (unless line-command
    (define-key map (kbd "C-c C-r") #'clutch-execute-region)
    (define-key map (kbd "C-c C-b") #'clutch-execute-buffer))
  (define-key map (kbd "C-c C-e") #'clutch-connect)
  (define-key map (kbd "C-c C-j") #'clutch-jump)
  (define-key map (kbd "C-c C-d") #'clutch-describe-dwim)
  (define-key map (kbd "C-c C-o") #'clutch-act-dwim)
  (define-key map (kbd "C-c C-l") #'clutch-switch-schema)
  (define-key map (kbd "C-c C-s") #'clutch-refresh-schema)
  (define-key map (kbd "C-c ?") dispatch)
  (define-key map (kbd "C-g") #'clutch-cancel-query-or-quit)
  map)

(defun clutch--query-mode-common-setup (&optional mode-line-name)
  "Install common local state for clutch query editing modes.
MODE-LINE-NAME is the base name shown while the buffer is idle."
  (setq-local clutch--query-buffer-local-p t)
  (setq-local clutch--query-mode-line-name (or mode-line-name "clutch"))
  (set-buffer-file-coding-system 'utf-8-unix nil t)
  (add-hook 'kill-emacs-hook #'clutch--save-all-consoles)
  (add-hook 'kill-buffer-hook #'clutch--disconnect-on-kill nil t)
  (add-hook 'kill-buffer-hook #'clutch--save-console nil t)
  (clutch--update-mode-line))

(defun clutch--console-buffer-storage-match-p (storage-name)
  "Return non-nil when the current console buffer matches STORAGE-NAME."
  (and storage-name
       (or (equal clutch--console-storage-name storage-name)
           (and (not clutch--console-storage-name)
                clutch--connection-params
                (equal (clutch--console-persistence-name
                        clutch--console-name
                        clutch--connection-params)
                       storage-name)))))

(defun clutch--find-console-buffer (name &optional storage-name)
  "Return the live console buffer for NAME or STORAGE-NAME, or nil."
  (or (and storage-name
           (cl-find-if
            (lambda (buf)
              (with-current-buffer buf
                (and (clutch--query-buffer-p)
                     (clutch--console-buffer-storage-match-p
                      storage-name))))
            (buffer-list)))
      (cl-find-if
       (lambda (buf)
         (with-current-buffer buf
           (and (clutch--query-buffer-p)
                (equal clutch--console-name name)
                (or (not storage-name)
                    (and (not clutch--console-storage-name)
                         (not clutch--connection-params))))))
       (buffer-list))))

(defun clutch--query-console-major-mode (params)
  "Return the major mode function for query console PARAMS."
  (or (clutch-backend-query-mode
       (clutch--backend-key-from-params params)
       params)
      #'clutch-mode))

(defun clutch--ensure-query-console-major-mode (params)
  "Set the current buffer to the query console mode for PARAMS."
  (let ((mode (clutch--query-console-major-mode params)))
    (unless (eq major-mode mode)
      (funcall mode))))

(defun clutch--console-persistence-name (name &optional params)
  "Return storage identity for console NAME and PARAMS."
  (or (clutch--console-identity-from-params params)
      name))

(defun clutch--console-file (name)
  "Return the persistence file path for console NAME."
  (expand-file-name
   (concat (replace-regexp-in-string "[/:\\*?\"<>|]" "_" name) ".sql")
   clutch-console-directory))

(defun clutch--save-console ()
  "Save console buffer content to its persistence file."
  (when clutch--console-name
    (condition-case err
        (progn
          (make-directory clutch-console-directory t)
          (let ((coding-system-for-write 'utf-8-unix)
                (storage-name (or clutch--console-storage-name
                                  clutch--console-name)))
            (write-region (point-min) (point-max)
                          (clutch--console-file storage-name)
                          nil 'silent)))
      (error
       (message "Failed to save console %s: %s"
                clutch--console-name
                (error-message-string err))))))

(defun clutch--save-all-consoles ()
  "Save content of all open query console buffers.
Run from `kill-emacs-hook' to persist consoles on Emacs exit."
  (dolist (buf (buffer-list))
    (with-current-buffer buf
      (clutch--save-console))))

(defun clutch--console-window-for (buf)
  "Return the best window to display BUF.
Priority: (1) window already showing BUF; (2) any visible clutch
console window; (3) nil, meaning use the selected window."
  (or (get-buffer-window buf)
      (cl-find-if (lambda (w)
                    (string-prefix-p "*clutch: "
                                     (buffer-name (window-buffer w))))
                  (window-list))))

(defun clutch--ad-hoc-console-name (params)
  "Return a display name for an ad hoc console using PARAMS."
  (if (eq (plist-get params :backend) 'sqlite)
      (format "SQLite: %s" (abbreviate-file-name (plist-get params :database)))
    (let* ((backend (or (clutch--backend-display-name-from-params params)
                        (format "%s" (plist-get params :backend))))
           (user (or (plist-get params :user) "?"))
           (host (or (plist-get params :host) "?"))
           (port (plist-get params :port))
           (database (or (plist-get params :database)
                         (plist-get params :sid))))
      (format "%s: %s@%s%s%s"
              backend
              user
              host
              (if port (format ":%s" port) "")
              (if database (format "/%s" database) "")))))

(defun clutch--ad-hoc-console-target ()
  "Return an ad hoc query console target for manually entered params."
  (let ((params (clutch--read-manual-connection-params t)))
    (list :name (clutch--ad-hoc-console-name params)
          :params params
          :ad-hoc t)))

(defun clutch--query-console-targets ()
  "Return `(DISPLAY . TARGET)' entries for saved and open consoles."
  (let (matched-buffers)
    (append
     (cl-loop for (name . _) in clutch-connection-alist
              for params = (clutch--saved-connection-params name)
              for storage = (clutch--console-persistence-name name params)
              for buffer = (clutch--find-console-buffer name storage)
              do (when buffer
                   (push buffer matched-buffers))
              collect (cons name name))
     (cl-loop for buffer in (buffer-list)
              for target =
              (unless (memq buffer matched-buffers)
                (with-current-buffer buffer
                  (when (and (clutch--query-buffer-p)
                             clutch--console-name
                             clutch--connection-params)
                    ;; Its own parameters follow the session; the ones it
                    ;; was opened with name it.
                    (cons (buffer-name buffer)
                          (list :name clutch--console-name
                                :params (or clutch--console-ad-hoc-params
                                            clutch--connection-params)
                                :ad-hoc t)))))
              when target collect target))))

(defun clutch--read-query-console-target ()
  "Read an open, saved, or new ad hoc query console target."
  (let* ((targets (clutch--query-console-targets))
         (names (mapcar #'car targets))
         (choice (if names
                     (clutch--read-saved-connection-choice "Console: " names)
                   ""))
         (target (cdr (assoc choice targets))))
    (or target (clutch--ad-hoc-console-target))))

(defun clutch--console-yank-cleanup ()
  "Clean whitespace in the just-pasted region of a query console.
Only runs when `clutch-console-yank-cleanup' is non-nil, the current
buffer is a query console, and the last command was a yank variant."
  (when (and clutch-console-yank-cleanup
             clutch--console-name
             (memq this-command '(yank yank-pop clipboard-yank)))
    (let ((beg (region-beginning))
          (end (region-end)))
      (when (< beg end)
        (whitespace-cleanup-region beg end)))))

(defun clutch--open-query-console
    (name params &optional ad-hoc-params source-default-directory)
  "Open or switch to query console NAME using PARAMS.
AD-HOC-PARAMS, when non-nil, are stored for console-local reconnects.
SOURCE-DEFAULT-DIRECTORY is the buffer directory that initiated the command.
A console whose connection was lost reconnects with its own parameters,
as the automatic reconnect does, rather than with PARAMS."
  (let* ((params (clutch--prepare-connection-origin-params
                  params source-default-directory))
         (ad-hoc-params (and ad-hoc-params params))
         (storage-name (clutch--console-persistence-name name params))
         (existing (clutch--find-console-buffer name storage-name))
         (existing-conn (and existing
                             (buffer-local-value 'clutch-connection existing))))
    (cond
     ((and existing-conn (clutch--connection-alive-p existing-conn))
      (with-current-buffer existing
        (setq-local clutch--console-name name)
        (setq-local clutch--console-storage-name storage-name)
        (setq-local clutch--console-ad-hoc-params ad-hoc-params)
        (clutch--bind-connection-context
         existing-conn (or clutch--connection-params params)
         clutch--conn-sql-product)
        (clutch--update-console-buffer-name))
      (select-window
       (or (clutch--console-window-for existing) (selected-window)))
      (switch-to-buffer existing))
     (existing-conn
      ;; Its session was lost: reconnect it, results and all, as the
      ;; automatic reconnect does, from the console, which keeps it if
      ;; that fails or is refused.
      (select-window
       (or (clutch--console-window-for existing) (selected-window)))
      (switch-to-buffer existing)
      (clutch--try-reconnect)
      (setq-local clutch--console-name name)
      (setq-local clutch--console-storage-name storage-name)
      (setq-local clutch--console-ad-hoc-params ad-hoc-params)
      (clutch--update-console-buffer-name))
     (t
      (let* ((product (clutch--effective-sql-product params))
             (conn (clutch--build-conn params))
             (buf (or existing
                      (generate-new-buffer "*clutch-console*")))
             (is-new (zerop (buffer-size buf))))
        (select-window (or (clutch--console-window-for buf) (selected-window)))
        (switch-to-buffer buf)
        (clutch--ensure-query-console-major-mode params)
        (setq-local clutch--console-name name)
        (setq-local clutch--console-storage-name storage-name)
        (setq-local clutch--console-ad-hoc-params ad-hoc-params)
        (add-hook 'post-command-hook #'clutch--console-yank-cleanup nil t)
        (when is-new
          (let* ((coding-system-for-read 'utf-8)
                 (file (clutch--console-file storage-name))
                 (read-file
                  (cond ((file-readable-p file) file)
                        ((when-let* (((plist-get params :url))
                                     (old (clutch--console-file
                                           (clutch--console-identity-from-params params t))))
                           (and (file-readable-p old) old)))
                        (t (clutch--console-file name)))))
            (when (file-readable-p read-file)
              (insert-file-contents read-file))))
        (clutch--activate-current-buffer-connection conn params product)
        (setq-local clutch--session-target
                    (clutch--connection-target
                     (clutch--resolve-sqlite-file params source-default-directory)))
        (clutch--update-console-buffer-name))))))

;;;###autoload (autoload 'clutch-query-sqlite-file "clutch" nil t)
(defun clutch-query-sqlite-file (file)
  "Open a query console for SQLite database FILE."
  (interactive
   (list (plist-get (clutch--read-sqlite-file-params) :database)))
  (let ((params (list :backend 'sqlite
                      :database (clutch--normalize-sqlite-database-file file))))
    (clutch--open-query-console
     (clutch--ad-hoc-console-name params) params params default-directory)))

;;;###autoload (autoload 'clutch-query-console "clutch" nil t)
(defun clutch-query-console (target)
  "Open or switch to a query console for TARGET.
Creates a dedicated buffer *clutch: TARGET* with `clutch-mode' enabled
and connects automatically if not already connected.
Repeated calls with the same saved connection or ad hoc target switch to the
existing buffer.
When called from outside a clutch buffer, reuses any visible clutch
window rather than replacing the current window."
  (interactive (list (clutch--read-query-console-target)))
  (let ((source-default-directory default-directory))
    (if (stringp target)
        (let ((params (or (clutch--saved-connection-params target)
                          (user-error "No saved connection named %s" target))))
          (clutch--open-query-console
           target params nil source-default-directory))
      (let ((name (plist-get target :name))
            (params (plist-get target :params)))
        (clutch--open-query-console
         name params params source-default-directory)))))

(defconst clutch--row-identity-hidden-prefix "clutch__rid_"
  "Prefix used for hidden row identity result columns.")

(defun clutch--row-identity-hidden-aliases (count)
  "Return COUNT hidden row identity column aliases."
  (cl-loop for i below count
           collect (format "%s%d" clutch--row-identity-hidden-prefix i)))

(defvar clutch--row-identity-cte-alias-suffix
  (format "%08x" (random #x100000000))
  "Random suffix for the hidden identity aliases of a CTE result.
Outer SELECTs pass those columns on by name, so their names must match no
column that the query or its table already has.  The suffix holds 32 bits
drawn at random for the session, which makes such a match very unlikely.")

(defconst clutch--source-column-identifier-pattern
  "\\(?:[[:alpha:]_$][[:alnum:]_$]*\\|`[^`]+`\\|\"[^\"]+\"\\|\\[[^]]+\\]\\)"
  "Conservative SQL identifier pattern accepted for writable projections.")

(defun clutch--select-list-items (sql &optional dialect)
  "Return outer SELECT list items from SQL under DIALECT, or nil."
  (let* ((sql (clutch-db-sql-normalize sql dialect))
         (case-fold-search t)
         (from-pos (clutch-db-sql-find-top-level-clause sql "FROM" nil dialect)))
    (when (and from-pos (string-match "\\`\\s-*SELECT\\b" sql))
      (let ((start (match-end 0))
            items)
        (clutch-db-sql-scan-code
         sql start from-pos
         (lambda (pos _ch depth)
           (when (zerop depth)
             (push (string-trim (substring sql start pos)) items)
             (setq start (1+ pos)))
           nil)
         dialect ",")
        (nreverse
         (cons (string-trim (substring sql start from-pos)) items))))))

(defun clutch--direct-projection-source-column (conn item qualifiers)
  "Return ITEM's source token on CONN, `star', or nil for an expression.
QUALIFIERS hold the identifier parts of each exposed relation name.
Keep quoting until CONN resolves the base column, including through aliases."
  (let* ((ident clutch--source-column-identifier-pattern)
         (path (concat ident "\\(?:\\s-*\\.\\s-*" ident "\\)*"))
         (case-fold-search t))
    (when (string-match (concat "\\`\\(?:\\(" path "\\)\\s-*\\.\\s-*\\)?"
                                "\\(" ident "\\|\\*\\)\\(?:\\s-+AS\\s-+" ident "\\)?\\'")
                        item)
      (let* ((token (match-string 2 item))
             (qualifier (match-string 1 item))
             (parts (and qualifier (clutch-db-sql--table-raw-parts qualifier))))
        (when (or (null qualifier)
                  (and parts
                       (cl-loop for name in qualifiers
                                thereis (null (cl-mismatch
                                               parts name :test
                                               (lambda (a b)
                                                 (eq t (clutch-db-sql--same-identifier-p a b conn))))))))
          (cond
           ((equal token "*") 'star)
           ;; SQL value expressions need neither parentheses nor a FROM column.
           ((or qualifier
                (not (member (upcase token)
                             '("NULL" "TRUE" "FALSE" "UNKNOWN" "CURRENT_DATE"
                               "CURRENT_TIME" "CURRENT_TIMESTAMP" "LOCALTIME"
                               "LOCALTIMESTAMP" "CURRENT_USER" "SESSION_USER"
                               "SYSTEM_USER" "CURRENT_ROLE" "CURRENT_SCHEMA"
                               "CURRENT_CATALOG"))))
            token)))))))

(defun clutch--writable-select-projection (conn sql &optional base-table dialect)
  "Describe the direct source columns in SQL on CONN under DIALECT.
Return `star' for the table's star or one source token or nil per item.
A single BASE-TABLE star can also occur among other items."
  (let ((dialect (or dialect (clutch-db-connection-sql-dialect conn))))
    (if-let* ((items (clutch--select-list-items sql dialect)))
        (let* ((qualifiers (when (cl-some (lambda (item) (string-search "." item)) items)
                             (mapcar #'clutch-db-sql--table-raw-parts
                                     (clutch--row-identity-source-qualifiers
                                      sql
                                      (clutch-db-sql-find-top-level-clause
                                       sql "FROM" nil dialect)
                                      dialect))))
               (sources (mapcar (lambda (item)
                                  (clutch--direct-projection-source-column conn item qualifiers))
                                items)))
          (cond
           ((equal sources '(star)) 'star)
           ((not (memq 'star sources)) sources)
           ((and base-table (= (cl-count 'star sources) 1)
                 (clutch-db-sql-source-table sql t dialect))
            sources)
           (t 'none)))
      'none)))

(defun clutch--row-identity-key-expressions (conn candidate)
  "Return SELECT expressions for key CANDIDATE on CONN."
  (mapcar (lambda (column)
            (clutch-db-escape-identifier conn column))
          (plist-get candidate :columns)))

(defun clutch--row-identity-select-expressions (conn candidate)
  "Return hidden SELECT expressions for CANDIDATE on CONN."
  (or (plist-get candidate :select-expressions)
      (clutch--row-identity-key-expressions conn candidate)))

(defconst clutch--row-identity-aggregate-functions
  '("ARRAY_AGG" "AVG" "BIT_AND" "BIT_OR" "BIT_XOR" "BOOL_AND" "BOOL_OR"
    "COLLECT" "CORR" "COUNT" "COVAR_POP" "COVAR_SAMP" "EVERY"
    "GROUP_CONCAT" "JSON_AGG" "JSON_OBJECT_AGG" "JSONB_AGG"
    "JSONB_OBJECT_AGG" "LISTAGG" "MAX" "MEDIAN" "MIN"
    "PERCENTILE_CONT" "PERCENTILE_DISC" "REGR_COUNT" "STDDEV"
    "STDDEV_POP" "STDDEV_SAMP" "STRING_AGG" "SUM" "VAR_POP"
    "VAR_SAMP" "VARIANCE" "XMLAGG")
  "Aggregate function names that make row identity injection unsafe.")

(defun clutch--row-identity-ident-char-p (char)
  "Return non-nil when CHAR can be part of a SQL identifier."
  (and char
       (or (and (>= char ?A) (<= char ?Z))
           (and (>= char ?a) (<= char ?z))
           (and (>= char ?0) (<= char ?9))
           (= char ?_)
           (= char ?$))))

(defun clutch--row-identity-skip-space (sql pos)
  "Return position after whitespace in SQL starting at POS."
  (let ((len (length sql)))
    (while (and (< pos len)
                (memq (aref sql pos) '(?\s ?\t ?\r ?\n)))
      (cl-incf pos))
    pos))

(defun clutch--row-identity-looking-at-keyword-p (sql pos keyword)
  "Return non-nil for KEYWORD as a token at POS in SQL."
  (let* ((len (length sql))
         (end (+ pos (length keyword)))
         (case-fold-search t))
    (and (<= end len)
         (string= (upcase (substring sql pos end)) keyword)
         (not (clutch--row-identity-ident-char-p
               (and (< end len) (aref sql end)))))))

(defun clutch--row-identity-window-aggregate-call-p (sql open-pos &optional dialect)
  "Return non-nil when SQL has a window aggregate call at OPEN-POS.
DIALECT supplies lexical rules for literals and comments."
  (when-let* ((close-pos (clutch-db-sql-matching-paren-position
                          sql open-pos dialect)))
    (let ((pos (clutch--row-identity-skip-space sql (1+ close-pos))))
      (when (clutch--row-identity-looking-at-keyword-p sql pos "FILTER")
        (setq pos (clutch--row-identity-skip-space
                   sql (+ pos (length "FILTER"))))
        (when (and (< pos (length sql))
                   (= (aref sql pos) ?\())
          (when-let* ((filter-close
                       (clutch-db-sql-matching-paren-position
                        sql pos dialect)))
            (setq pos (clutch--row-identity-skip-space
                       sql (1+ filter-close))))))
      (clutch--row-identity-looking-at-keyword-p sql pos "OVER"))))

(defun clutch--row-identity-select-list-has-aggregate-p (sql &optional dialect)
  "Return non-nil for a non-window aggregate in SQL's outer SELECT list.
DIALECT supplies lexical rules for literals and comments."
  (let ((case-fold-search t))
    (when (string-match "\\`\\s-*select\\b" sql)
      (let* ((start (match-end 0))
             (end (clutch-db-sql-find-top-level-clause sql "FROM" nil dialect)))
        (when end
          (let ((select-list (substring sql start end))
                (pos 0)
                (len (- end start)))
            (catch 'aggregate
              (while (< pos len)
                (if-let* ((skip (clutch-db-sql-skip-literal-or-comment
                                 select-list pos t dialect)))
                    (setq pos skip)
                  (let ((char (aref select-list pos)))
                    (cond
                     ((= char ?\()
                      (let ((inner (clutch--row-identity-skip-space
                                    select-list (1+ pos))))
                        (if (or (clutch--row-identity-looking-at-keyword-p
                                 select-list inner "SELECT")
                                (clutch--row-identity-looking-at-keyword-p
                                 select-list inner "WITH"))
                            (setq pos (if-let* ((close (clutch-db-sql-matching-paren-position
                                                        select-list pos dialect)))
                                          (1+ close)
                                        len))
                          (cl-incf pos))))
                     ((clutch--row-identity-ident-char-p char)
                      (let ((ident-start pos))
                        (while (and (< pos len)
                                    (clutch--row-identity-ident-char-p
                                     (aref select-list pos)))
                          (cl-incf pos))
                        (let* ((ident (upcase (substring select-list ident-start pos)))
                               (call-pos (clutch--row-identity-skip-space
                                          select-list pos)))
                          (when (and (member ident clutch--row-identity-aggregate-functions)
                                     (< call-pos len)
                                     (= (aref select-list call-pos) ?\()
                                     (not (clutch--row-identity-window-aggregate-call-p
                                           select-list call-pos dialect)))
                            (throw 'aggregate t)))))
                     (t
                      (cl-incf pos))))))
              nil)))))))

(defun clutch--row-identity-augmentable-sql-p (sql table &optional dialect)
  "Return non-nil when SQL for TABLE may receive hidden identity columns.
DIALECT supplies lexical rules for literals and comments."
  (and table
       (clutch-db-sql-source-table sql t dialect)
       (not (clutch--row-identity-select-list-has-aggregate-p sql dialect))
       (not (clutch-db-sql-next-top-level-clause-position
             sql 0 '("DISTINCT" "GROUP" "HAVING") dialect))
       ;; A sole * must be qualifiable as TABLE.*; engines such as Oracle
       ;; reject "SELECT *, hidden" once extra columns are appended.
       (let ((from-pos (clutch-db-sql-find-top-level-clause sql "FROM" nil dialect)))
         (or (not (and from-pos
                       (clutch--row-identity-bare-star-select-p sql from-pos)))
             (and (clutch--row-identity-source-qualifiers sql from-pos dialect) t)))))

(defun clutch--row-identity-bare-star-select-p (sql from-pos)
  "Return non-nil when SQL's select list before FROM-POS is a sole *."
  (let ((case-fold-search t))
    (string-match-p "\\`SELECT[ \t\n\r]+\\*\\'"
                    (string-trim (substring sql 0 from-pos)))))

(defun clutch--row-identity-select-list-comment-p (sql &optional dialect)
  "Return non-nil when a comment precedes SQL's top-level FROM under DIALECT.
Hidden identity columns are appended to the select list's text, where a
trailing line comment would swallow them, and a comment or optimizer hint
hides a sole * from `clutch--row-identity-bare-star-select-p'.  String
literals and quoted identifiers are skipped via DIALECT's lexical rules,
so characters such as `#' or `--' inside quotes do not disable editing."
  (cl-flet ((has-comment-p (rules)
              (when-let* ((from-pos (clutch-db-sql-find-top-level-clause
                                     sql "FROM" nil rules)))
                (let ((pos 0)
                      found)
                  (while (and (not found) (< pos from-pos))
                    (if-let* ((skip (clutch-db-sql-skip-literal-or-comment
                                     sql pos t rules)))
                        (if (memq (aref sql pos) '(?- ?/ ?#))
                            (setq found t)
                          (setq pos skip))
                      (cl-incf pos)))
                  found))))
    (or (has-comment-p dialect)
        (and (plist-get dialect :backslash-escapes-optional)
             (has-comment-p
              (plist-put (copy-sequence dialect) :backslash-escapes nil))))))

(defun clutch--row-identity-source-qualifiers (sql from-pos &optional dialect)
  "Return exposed names of the single FROM relation in SQL at FROM-POS.
DIALECT supplies lexical rules for literals and comments."
  (pcase-let* ((`(,start ,end)
                (clutch-db-sql-from-body-range sql from-pos dialect))
               (parts (clutch-db-sql-from-body-parts (substring sql start end))))
    (when parts
      (if (cadr parts) (list (cadr parts))
        (list (clutch-db-sql-table-qualifier (car parts)) (car parts))))))

(defun clutch--row-identity-inject-select-list (conn sql expressions aliases
                                                     &optional dialect)
  "Return SQL with hidden identity EXPRESSIONS inserted using ALIASES.
CONN supplies identifier escaping for the hidden aliases and DIALECT
supplies lexical rules when non-nil."
  (let* ((dialect (or dialect (clutch-db-connection-sql-dialect conn)))
         (sql (clutch-db-sql-trim-end sql)))
    (if-let* ((from-pos (clutch-db-sql-find-top-level-clause
                         sql "FROM" nil dialect)))
      (let* ((star-qualifier
              (and (clutch--row-identity-bare-star-select-p sql from-pos)
                   (car (clutch--row-identity-source-qualifiers
                         sql from-pos dialect))))
             (select-head
              (if star-qualifier
                  (format "SELECT %s.*" star-qualifier)
                (string-trim-right (substring sql 0 from-pos))))
             (hidden (mapconcat
                      #'identity
                      (cl-mapcar
                       (lambda (expr alias)
                         (format "%s AS %s"
                                 expr
                                 (clutch-db-escape-identifier conn alias)))
                       expressions aliases)
                      ", ")))
        (concat select-head
                ", " hidden " "
                (string-trim-left (substring sql from-pos))))
      sql)))

(defun clutch--select-item-label (item)
  "Return the name that select list ITEM gives its column, or nil.
That is its AS alias or the column it reads; an implicit alias or an
expression without an alias fails closed."
  (let ((ident clutch--source-column-identifier-pattern)
        (case-fold-search t))
    (when (or (string-match (concat "\\s-AS\\s-+\\(" ident "\\)\\s-*\\'") item)
              (string-match (concat "\\(?:\\`\\|\\.\\s-*\\)\\(" ident "\\)\\s-*\\'")
                            item))
      (match-string 1 item))))

(defun clutch--cte-writable-projection (conn sql levels &optional dialect)
  "Return the writable projection of CTE query SQL read through LEVELS on CONN.
DIALECT supplies lexical rules for literals and comments.
LEVELS run from the main statement inward, as `clutch-db-sql-source-chain'
returns them.  Like `clutch--writable-select-projection', the value is
`star' when every result column keeps its base table column's name, or one
base column name or nil per result column."
  (cl-labels
      ((column (rest name)
         ;; The base column that column NAME of relation REST reads, or nil.
         ;; REST is the parsed levels from that relation inward; nil is the
         ;; table.
         (if (null rest)
             name
           (pcase-let* ((`(,sources ,names ,_) (car rest))
                        (matches (cl-loop for label in names
                                          for index from 0
                                          for same = (and label
                                                          (clutch-db-sql--same-identifier-p
                                                           label name conn))
                                          when (eq same 'ambiguous) return nil
                                          when same collect index)))
             (cond
              ((and (eq sources 'star) (null names))
               (column (cdr rest) name))
              ((and (listp sources) (= (length matches) 1))
               (when-let* ((source (nth (car matches) sources)))
                 (column (cdr rest) source)))))))
       (columns (rest sources)
         ;; SOURCES is a select list's projection over relation REST.  For a
         ;; `*' it is REST's own, built from its user's select list, not the
         ;; one with identity columns appended, so it aligns with the visible
         ;; result columns.
         (cond
          ((null rest) sources)
          ((eq sources 'star)
           (pcase-let ((`(,inner ,_ ,column-list) (car rest)))
             (if (and (eq inner 'star) column-list)
                 'none
               (columns (cdr rest) inner))))
          ((listp sources)
           (mapcar (lambda (source) (and source (column rest source)))
                   sources))
          (t 'none))))
    ;; Parse each SELECT once rather than once per result column.
    (let ((parsed
           (mapcar
            (lambda (level)
              (let* ((text (substring sql (nth 0 level) (nth 1 level)))
                     (sources (clutch--writable-select-projection
                               conn text nil dialect))
                     (column-list (plist-get (nth 2 level) :columns)))
                (list sources
                      (or column-list
                          (and (listp sources)
                               (mapcar #'clutch--select-item-label
                                       (clutch--select-list-items text dialect))))
                      column-list)))
            levels)))
      (columns (cdr parsed) (car (car parsed))))))

(defun clutch--relation-name-count (sql name &optional dialect)
  "Return how many times SQL names NAME under DIALECT, its CTE included.
Literals, comments and the parts of a dotted name, as in c.id or s.c, do
not count; a column of the same name does."
  (let ((masked (clutch-db-sql-mask-literal-or-comment sql dialect))
        (regexp (concat "\\_<"
                        (regexp-quote (clutch-db-sql--unquote-identifier name))
                        "\\_>"))
        (case-fold-search t)
        (count 0)
        (pos 0))
    (with-syntax-table clutch-db-sql--syntax-table
      (while (string-match regexp masked pos)
        (let ((start (match-beginning 0))
              (end (match-end 0)))
          (unless (or (string-match-p
                       "\\.[ \t\n\r\"`[]*\\'"
                       (substring masked (max 0 (- start 64)) start))
                      (string-match-p
                       "\\`[] \t\n\r\"`]*\\."
                       (substring masked end (min (length masked) (+ end 64)))))
            (cl-incf count))
          (setq pos end))))
    count))

(defun clutch--row-identity-cte-chain (conn sql &optional dialect)
  "Return the source chain of CTE query SQL on CONN, or nil if uneditable.
DIALECT supplies lexical rules for literals and comments.
The value is the plist from `clutch-db-sql-source-chain' with :projection
added.  Every SELECT on the way must be one that row identity can pass
through: one relation, no aggregate, DISTINCT, GROUP BY or HAVING, no
comment in its select list, and either `*' or a list without one.  A CTE
on the way must have no reader besides the next SELECT out, which the
identity columns would change too."
  (let ((dialect (or dialect (clutch-db-connection-sql-dialect conn))))
    (when-let* ((chain (clutch-db-sql-source-chain sql dialect))
                ((cl-every
                  (lambda (level)
                    (let* ((text (substring sql (nth 0 level) (nth 1 level)))
                           (items (clutch--select-list-items text dialect))
                           (definition (nth 2 level)))
                      (and (clutch--row-identity-augmentable-sql-p text t dialect)
                           (not (clutch--row-identity-select-list-comment-p
                                 text dialect))
                           (or (null (cdr items))
                               (not (cl-some (lambda (item)
                                               (string-suffix-p "*" item))
                                             items)))
                           (or (null definition)
                               (= (clutch--relation-name-count
                                   sql (plist-get definition :name) dialect)
                                  2)))))
                  (plist-get chain :levels))))
      (plist-put chain :projection
                 (clutch--cte-writable-projection
                  conn sql (plist-get chain :levels) dialect)))))

(defun clutch--row-identity-inject-cte (conn sql levels expressions aliases
                                             &optional dialect)
  "Return CTE query SQL with identity EXPRESSIONS carried out through LEVELS.
The innermost SELECT selects EXPRESSIONS as ALIASES, which CONN escapes,
using DIALECT's lexical rules.
Each outer one passes them on: a `*' does so already, a list of columns
gains the aliases, and so does a CTE column list, so they reach the result
as its last columns."
  (let ((dialect (or dialect (clutch-db-connection-sql-dialect conn)))
        (references (mapcar (lambda (alias)
                              (clutch-db-escape-identifier conn alias))
                            aliases))
        edits)
    (cl-loop for (level . rest) on levels
             for (start end definition) = level
             for text = (substring sql start end)
             do (unless (and rest
                             (eq (clutch--writable-select-projection
                                  conn text nil dialect)
                                 'star))
                  (push (list start end
                              (clutch--row-identity-inject-select-list
                               conn text (if rest references expressions)
                               aliases dialect))
                        edits))
             (when-let* ((columns-end (plist-get definition :columns-end)))
               (push (list columns-end columns-end
                           (concat ", " (string-join references ", ")))
                     edits)))
    ;; Apply the edits from the end so that their positions stay valid.
    (dolist (edit (sort edits (lambda (a b) (> (car a) (car b)))) sql)
      (setq sql (concat (substring sql 0 (nth 0 edit))
                        (nth 2 edit)
                        (substring sql (nth 1 edit)))))))

(defun clutch--projection-source-names (conn projection source-token keys)
  "Fold PROJECTION on CONN and resolve missing visible KEYS on SOURCE-TOKEN.
When hidden keys supply row identity, the caller leaves KEYS nil."
  (if (not (consp projection)) projection
    (let* ((items (mapcar (lambda (token)
                            (if (stringp token) (clutch-db-sql-fold-identifier conn token) token))
                          projection))
           (names (seq-filter #'stringp items)))
      (if-let* (((and source-token keys (not (memq 'star items))))
                ((null (clutch-db-identifier-case conn)))
                ((seq-difference keys names #'equal))
                (unknown (seq-difference names keys #'equal)))
          (let ((bindings (clutch-db-resolve-column-names conn (delete-dups unknown) source-token)))
            (mapcar (lambda (name) (or (cdr (assoc name bindings)) name)) items))
        items))))

(defun clutch--prepare-row-identity-query (conn sql)
  "Return a row identity preparation plist for executing SQL on CONN.
The returned plist contains :sql, :table, :candidate, :hidden-aliases,
:augmented, and :identity-status.  If no identity candidate is available, :sql
is the original SQL.
A query that starts with a WITH clause reads its table as
`clutch--row-identity-cte-chain' finds it, and :cte is then non-nil.  When
that finds none, the query has no table, so a CTE's name is never looked up
as one.  A query of its table as of another time, as found by
`clutch-db-sql-reads-table-history-p', gets no candidate, since an edit by
key would change the current row instead of the one shown."
  (let* ((dialect (clutch-db-connection-sql-dialect conn))
         (analysis-sql (clutch-db-sql-normalize sql dialect))
         (with-p (clutch-db-sql-starts-with-keyword-p analysis-sql '("WITH") dialect))
         (chain (and with-p (clutch--row-identity-cte-chain conn analysis-sql dialect)))
         (source-token (if with-p (plist-get chain :token)
                         (clutch-db-sql--source-table-token analysis-sql nil dialect)))
         (table (and source-token (clutch-db--source-table-name conn source-token)))
         (source-schema (and source-token
                             (clutch-db--source-table-schema conn source-token)))
         (source-catalog (and source-token
                              (clutch-db--source-table-catalog conn source-token)))
         candidates
         identity-error)
    (when (and table
               (not (clutch-db-sql-reads-table-history-p analysis-sql dialect)))
      (let* ((start (float-time))
             (cached (clutch--cached-row-identity
                      conn table source-schema source-catalog)))
        (if cached
            (setq candidates (car cached))
          (condition-case err
              (setq candidates
                    (if (or source-schema source-catalog)
                        (clutch-db-row-identity-candidates
                         conn table source-schema source-catalog)
                      (clutch-db-row-identity-candidates conn table)))
            (clutch-db-error
             (setq identity-error err)))
          (unless identity-error
            (clutch--cache-row-identity
             conn table source-schema source-catalog candidates)))
        (clutch--metadata-debug-table-event
         conn "row-identity"
         (cond (identity-error "error")
               (cached "cache-hit")
               (t "success"))
         table
         (if identity-error
             (format "Row identity failed: %s"
                     (clutch-db--error-message identity-error))
           (format "Resolved %s"
                   (or (plist-get (car candidates) :name) "no candidate")))
         (- (float-time) start))))
    (let* ((candidate (car candidates))
           (expressions (and candidate
                             (clutch--row-identity-select-expressions
                              conn candidate)))
           (aliases (and expressions
                         (mapcar (lambda (alias)
                                   (if chain
                                       (concat alias "_"
                                               clutch--row-identity-cte-alias-suffix)
                                     alias))
                                 (clutch--row-identity-hidden-aliases
                                  (length expressions)))))
           (augment-p (and candidate expressions
                           (or chain
                               (and (clutch--row-identity-augmentable-sql-p
                                     analysis-sql table dialect)
                                    (not (clutch--row-identity-select-list-comment-p
                                          analysis-sql dialect))))))
           (projection
            (condition-case err
                (clutch--projection-source-names
                 conn (if chain (plist-get chain :projection)
                        (clutch--writable-select-projection
                         conn analysis-sql table dialect))
                 source-token (unless augment-p (plist-get candidate :columns)))
              (clutch-db-error
               (setq identity-error (or identity-error err))
               'none)))
           (mixed-star (and (consp projection) (memq 'star projection)
                            (memq nil projection) projection))
           (identity-status (cond
                             (identity-error 'error)
                             (candidate 'candidate)
                             (table 'unsupported))))
      (list :sql (cond
                  ((not augment-p) sql)
                  (chain (clutch--row-identity-inject-cte
                          conn analysis-sql (plist-get chain :levels)
                          expressions aliases dialect))
                  (t (clutch--row-identity-inject-select-list
                      conn analysis-sql expressions aliases dialect)))
            :table table
            :source-token source-token
            :source-schema source-schema
            :source-catalog source-catalog
            :candidate candidate
            :hidden-aliases (and augment-p aliases)
            :writable-projection (if mixed-star 'none projection)
            :mixed-star mixed-star
            :cte (and chain t)
            :augmented (and augment-p t)
            :identity-status identity-status
            :identity-error-message
            (and identity-error
                 (or (and (stringp (cadr identity-error))
                          (cadr identity-error))
                     (error-message-string identity-error)))
            :identity-error identity-error))))

(defun clutch--row-identity-column-indices (columns names)
  "Return positions of the physical key columns NAMES in COLUMNS."
  (let ((origins (mapcar (lambda (column) (plist-get column :source-column)) columns)))
    (cl-loop for name in names
             for index = (cl-position name origins :test #'equal)
             unless index return nil
             collect index)))

(defun clutch--row-identity-hidden-indices (columns aliases)
  "Return verified trailing indices for hidden ALIASES in COLUMNS.
Injected row identity expressions are appended to the SELECT list.  Requiring
the same aliases at the exact trailing positions avoids confusing a user's
same-named projection with Clutch's hidden values."
  (let* ((column-names (clutch-db-result-column-names columns))
         (count (length aliases))
         (start (- (length column-names) count)))
    (when (and (>= start 0)
               (cl-loop for alias in aliases
                        for idx from start
                        always (string= alias (nth idx column-names))))
      (number-sequence start (1- (length column-names))))))

(defun clutch--finalize-row-identity (prep columns)
  "Return finalized row identity metadata for PREP and result COLUMNS."
  (when-let* ((candidate (plist-get prep :candidate)))
    (let* ((aliases (plist-get prep :hidden-aliases))
           (visible (clutch--row-identity-column-indices columns (plist-get candidate :columns)))
           (indices (if aliases (clutch--row-identity-hidden-indices columns aliases) visible)))
      (when indices
        (append
         (list :table (plist-get prep :table)
               :source-token (plist-get prep :source-token)
               :source-schema (plist-get prep :source-schema)
               :source-catalog (plist-get prep :source-catalog)
               :indices indices
               :source-indices (and (eq (plist-get candidate :kind) 'primary-key) visible)
               :hidden-aliases aliases)
         candidate)))))

(defun clutch--expand-projection-star (items count)
  "Expand the single table star in projection ITEMS to fit COUNT fields."
  (let ((star (and (consp items) (memq 'star items))))
    (if (and star (<= (length items) count))
        (append (butlast items (length star)) (make-list (1+ (- count (length items))) 'star)
                (cdr star))
      items)))

(defun clutch--apply-row-identity-column-metadata (columns prep &optional conn)
  "Mark hidden keys and writable origins on COLUMNS from PREP for CONN."
  (let* ((aliases (plist-get prep :hidden-aliases))
         (hidden-indices (and aliases
                              (clutch--row-identity-hidden-indices
                               columns aliases)))
         (projection-present-p (plist-member prep :writable-projection))
         (items (plist-get prep :writable-projection))
         (visible-count (- (length columns) (length hidden-indices)))
         (projection (clutch--expand-projection-star items visible-count))
         (projection-aligned-p
          (or (eq projection 'star)
              (and (listp projection)
                   (= (length projection) visible-count)))))
    (let* ((case-rule (clutch-db-identifier-case conn))
           (spellings (and (consp items) (eq case-rule 'ascii-insensitive)
                           (make-hash-table :test #'equal))))
      (cl-flet ((source-name (name)
                  (if (not (and spellings name)) name
                    (let ((key (with-case-table ascii-case-table (downcase name))))
                      (or (gethash key spellings) (puthash key name spellings))))))
        ;; Keep the catalog spelling of a key and the first spelling of other columns.
        (when spellings (mapc #'source-name (plist-get (plist-get prep :candidate) :columns)))
        (cl-loop for column in columns
                 for idx from 0
                 for sources = projection then (cdr-safe sources)
                 for source = (if (eq projection 'star) 'star (car-safe sources))
                 for copy = (copy-sequence column)
                 for hidden-p = (memq idx hidden-indices)
                 for origin = (plist-get column :origin)
                 for physical = (and origin (not (plist-get prep :cte))
                                     (equal (car origin) (plist-get prep :table)) (cdr origin))
                 for name = (and (not hidden-p) projection-aligned-p source
                                 (source-name
                                  (cond ((plist-member column :source-column) (plist-get column :source-column))
                                        (physical)
                                        ((eq source 'star) (plist-get column :name))
                                        (t source))))
                 do (when hidden-p (setq copy (plist-put copy :hidden t)))
                 when (and (plist-get prep :mixed-star) (not (plist-get prep :cte))
                           (or physical (plist-member column :source-column)))
                 do (setq copy (plist-put copy :read-source (and (not hidden-p) physical)))
                 when projection-present-p
                 do (setq copy (plist-put copy :source-column name))
                 when (and name (not case-rule))
                 do (setq copy (plist-put copy :unresolved-source
                                          (and (not physical) (stringp source)
                                               (not (member name (plist-get (plist-get prep :candidate) :columns))))))
                 collect copy)))))

;;;; SQL pagination helpers

(defun clutch--unique-result-labels-p (columns)
  "Return non-nil if the user-projected COLUMNS have distinct nonempty labels."
  (let* ((projected (cl-remove-if (lambda (col) (plist-get col :hidden)) columns))
         (seen (make-hash-table :test 'equal)))
    (cl-loop for name in (clutch-db-result-column-names projected)
             when (string-empty-p name) return nil
             for key = (downcase name)
             never (gethash key seen)
             do (puthash key t seen))))

(defun clutch--server-rewritable-result-p (sql columns &optional dialect)
  "Return non-nil when SQL result COLUMNS allow server sorting and filtering.
The check is intentionally conservative: the SQL must be a simple single-table
SELECT without its own row limit or explicit row-locking clause under DIALECT,
and the actual result labels must be unique and nonempty.  After a WITH clause,
the main statement is checked, so a CTE may be its table.  Arbitrary query
results are displayed as result sets instead."
  (let* ((analysis-sql (cdr (clutch-db-sql-split-with-clause sql dialect)))
         (table (clutch-db-sql-source-table analysis-sql nil dialect)))
    (and table
         (not (clutch-db-sql-has-top-level-row-limit-p analysis-sql dialect))
         (not (clutch-db-sql-locks-rows-p analysis-sql dialect))
         (clutch--row-identity-augmentable-sql-p analysis-sql table dialect)
         (clutch--unique-result-labels-p columns))))

;;;; Query execution engine

(defun clutch--risky-dml-where-condition (sql)
  "Return top-level WHERE condition expression from normalized SQL, or nil."
  (when-let* ((where-pos (clutch-db-sql-find-top-level-clause sql "WHERE")))
    (let* ((cond-start (+ where-pos 5))
           (cond-end (or (clutch-db-sql-next-top-level-clause-position
                          sql cond-start
                          '("RETURNING" "ORDER\\s-+BY" "LIMIT" "OFFSET"
                            "FETCH" "GROUP\\s-+BY" "HAVING" "UNION"
                            "INTERSECT" "EXCEPT" "FOR\\s-+UPDATE"
                            "OPTION"))
                         (length sql))))
      (string-trim (substring sql cond-start cond-end)))))

(defun clutch--risky-dml-trivially-true-expression-p (expr)
  "Return non-nil when EXPR is visibly true without row data."
  (cl-labels
      ((strip-parens (expr)
         (let ((expr (string-trim expr)))
           (while (and (> (length expr) 1)
                       (= (aref expr 0) ?\()
                       (let ((close
                              (clutch-db-sql-matching-paren-position expr 0)))
                         (and close (= close (1- (length expr))))))
             (setq expr (string-trim (substring expr 1 -1))))
           expr))
       (split-keyword (expr keyword)
         (let ((matches (clutch-db-sql-code-match-positions
                         expr 0 nil (concat "\\b" keyword "\\b")))
               (start 0)
               parts)
           (clutch-db-sql-scan-code
            expr 0 nil
            (lambda (pos _ch depth)
              (when (zerop depth)
                (push (string-trim (substring expr start pos)) parts)
                (setq start (gethash pos matches)))
              nil)
            nil matches)
           (nreverse (cons (string-trim (substring expr start)) parts))))
       (literal-true-p (expr)
         (let ((expr (strip-parens expr))
               (case-fold-search t))
           (or (string-match-p "\\`\\(?:TRUE\\|1\\)\\'" expr)
               (and (string-match
                     "\\`\\([0-9]+\\)\\s-*=\\s-*\\([0-9]+\\)\\'" expr)
                    (string= (match-string 1 expr)
                             (match-string 2 expr))))))
       (true-p (expr)
         (let ((expr (strip-parens expr)))
           (or (literal-true-p expr)
               (let ((parts (split-keyword expr "OR")))
                 (and (cdr parts)
                      (cl-some #'true-p parts)))
               (let ((parts (split-keyword expr "AND")))
                 (and (cdr parts)
                      (cl-every #'true-p parts)))))))
    (true-p expr)))

(defun clutch--risky-dml-reason (sql)
  "Return why normalized SQL may change every row of its table, or nil."
  (when (or (member (clutch-db-sql-main-op-keyword sql) '("UPDATE" "DELETE"))
            (clutch-db-sql-starts-with-keyword-p sql '("ERASE")))
    (if-let* ((where (clutch--risky-dml-where-condition sql)))
        (and (clutch--risky-dml-trivially-true-expression-p where)
             "WHERE is always true")
      "no WHERE")))

(defun clutch--high-risk-query-reason (sql)
  "Return a confirmation reason for high-risk SQL, or nil.
An UPDATE or DELETE embedded in SQL is checked like the main statement."
  (let ((code (clutch-db-sql-mask-literal-or-comment
               sql (clutch--buffer-sql-dialect) t)))
    (if (equal (clutch-db-sql-leading-keyword code) "TRUNCATE")
        "TRUNCATE removes all rows"
      (cl-some #'clutch--risky-dml-reason
               (cons (clutch-db-sql-normalize code)
                     (clutch-db-sql-embedded-statements code))))))

(defun clutch--confirm-high-risk-query (sql)
  "Apply the configured high-risk confirmation to SQL.
Return non-nil when SQL is high-risk, including when confirmation is disabled."
  (when-let* ((reason (clutch--high-risk-query-reason sql)))
    (let ((preview (truncate-string-to-width (string-trim sql) 80)))
      (pcase clutch-high-risk-query-confirmation
        ('typed
         (unless (string= (read-string
                           (format "High-risk query (%s):\n  %s\n\nType YES to continue: "
                                   reason preview))
                          "YES")
           (user-error "Query cancelled")))
        ('yes-or-no
         (unless (yes-or-no-p
                  (format "Execute high-risk query (%s)?\n  %s\n\nProceed? "
                          reason preview))
           (user-error "Query cancelled")))
        ('nil nil)
        (_ (user-error "Invalid `clutch-high-risk-query-confirmation': %S"
                       clutch-high-risk-query-confirmation))))
    t))

(defun clutch--plsql-confirmation-statements (sql dialect)
  "Return the statements to check before running an anonymous block in SQL.
Use DIALECT to skip literals and comments.  Once static SQL starts,
its CASE or MERGE clauses belong to that statement until the semicolon."
  (let ((delimiters (clutch-db-sql-code-match-positions
                     sql 0 nil (concat ";\\|" (regexp-opt '("BEGIN" "THEN" "ELSE" "LOOP") 'words))))
        (start 0) in-sql statements)
    (clutch-db-sql-scan-code
     sql 0 nil
     (lambda (pos ch depth)
       (when (zerop depth)
         (when (= ch ?\;)
           (when (< start pos) (push (substring sql start pos) statements))
           (setq in-sql nil))
         (unless in-sql
           (setq start (clutch-db-sql--skip-blank sql (gethash pos delimiters) dialect)
                 in-sql (when-let* ((end (clutch-db-sql--token-end sql start)))
                          (member (upcase (substring sql start end))
                                  '("SELECT" "WITH" "INSERT" "UPDATE" "DELETE" "MERGE"))))))
       nil)
     dialect delimiters)
    (when (< start (length sql)) (push (substring sql start) statements))
    (nreverse statements)))

(defun clutch--confirm-query-execution (sql)
  "Prompt for any confirmation required before executing SQL."
  (let* ((dialect (clutch--buffer-sql-dialect))
         (statements
          (pcase (and (plist-get dialect :plsql) (clutch-db-sql-plsql-unit-kind sql 0))
            ('stored nil) ; Compiling the definition does not run its body.
            ('anonymous (clutch--plsql-confirmation-statements sql dialect))
            (_ (list (if (plist-get dialect :cql)
                         (clutch-db-sql-strip-leading-comments sql dialect)
                       sql))))))
    (dolist (statement statements)
      (unless (clutch--confirm-high-risk-query statement)
        (when (or (clutch-db-sql-destructive-p statement)
                  (and (plist-get dialect :cql)
                       (equal "BEGIN" (clutch-db-sql-leading-keyword statement))))
          (unless (yes-or-no-p
                   (format "Execute destructive query?\n  %s\n\nProceed? "
                           (truncate-string-to-width (string-trim statement) 80)))
            (user-error "Query cancelled")))))))

(defun clutch--query-debug-summary (result)
  "Return a compact summary string for RESULT."
  (if-let* ((rows (clutch-db-result-rows result)))
      (format "Returned %d row(s)" (length rows))
    (format "Affected %s row(s)"
            (or (clutch-db-result-affected-rows result) 0))))

(defun clutch--remember-execute-debug-event (connection phase sql
                                                        &optional buffer summary
                                                        elapsed context)
  "Record an execute debug event.
CONNECTION, PHASE, SQL, BUFFER, SUMMARY, ELAPSED, and CONTEXT describe it."
  (when clutch-debug-mode
    (clutch--remember-debug-event
     :buffer buffer
     :connection connection
     :op "execute"
     :phase phase
     :backend (and connection (clutch-db-backend-key connection))
     :sql sql
     :summary summary
     :elapsed elapsed
     :context context)))

(defun clutch--read-resolution-context (connection)
  "Return CONNECTION's `clutch-db-resolution-context', or `unknown'.
The statement has succeeded, so an error or a quit while asking only
records `unknown', and its result is still shown.  A result whose
context could not be read refuses whatever would run its query or write
its table again."
  (condition-case nil
      (clutch-db-resolution-context connection)
    ((clutch-db-error quit) 'unknown)))

(defun clutch--stream-page-window-async (conn sql offset limit region callback)
  "Fetch up to LIMIT rows of SQL from OFFSET on CONN without wrapping SQL.
Use `clutch-db-stream-rows-async' so the backend closes its cursor as
soon as LIMIT rows past OFFSET arrive.  REGION marks statement status
when non-nil.  Pass (RESULT ERROR CANCELLED) to CALLBACK like
`clutch--run-db-query-async'.  Return nil if CONN cannot stream rows."
  (let ((buffer (current-buffer))
        (skip offset)
        (remaining limit)
        collected)
    (clutch--run-db-query-async
     conn sql region
     (lambda (result error &optional cancelled)
       (when (and result (not error) (not cancelled))
         (setf (clutch-db-result-rows result) (nreverse collected)))
       (funcall callback result error cancelled))
     (lambda (outcome)
       (clutch-db-stream-rows-async
        conn sql
        (lambda (rows)
          (cond
           ((or (not (buffer-live-p buffer))
                (not (eq conn (buffer-local-value 'clutch-connection buffer)))
                (plist-get (gethash conn clutch--running-queries) :cancelling))
            'stop)
           (t
            (when (> skip 0)
              (let ((drop (min skip (length rows))))
                (setq skip (- skip drop)
                      rows (nthcdr drop rows))))
            (while (and rows (> remaining 0))
              (push (pop rows) collected)
              (cl-decf remaining))
            (when (<= remaining 0)
              'stop))))
        outcome)))))

(defun clutch--execute-statement-attempt
    (sql connection present-result-p result-context region k)
  "Attempt one SQL statement on CONNECTION and call K with an outcome plist.
When PRESENT-RESULT-P is non-nil, prepare result queries for pagination and
row identity.  RESULT-CONTEXT carries verified metadata for generated SQL.
REGION is the statement's source region, or nil.  Database failures reach
K under :error.  A statement that finishes synchronously calls K after
this function's quit handling.  Query-phase quits recover the connection
and signal `clutch-query-interrupted'."
  (clutch--await-background-request connection)
  (let ((dispatching t) released dispatched inline-outcome
        (before (clutch--namespace-before connection)))
    (clutch-db--reserve-connection connection)
    (cl-labels
        ((release ()
           (unless released
             (setq released t)
             (clutch-db--release-connection connection))))
      (unwind-protect
          (progn
            (condition-case nil
                (let* ((result-query-p (clutch-db-result-query-p connection sql))
                       (prepare-result-p (and result-query-p present-result-p))
                       (source-buffer (current-buffer))
                       (result-context
                        (and prepare-result-p
                             (append result-context
                                     (clutch-db-query-result-context connection sql))))
                       (dialect
                        (and prepare-result-p
                             (clutch-db-connection-sql-dialect connection)))
                       (base (or (plist-get result-context :base-query) sql))
                       (filter (plist-get result-context :where-filter))
                       (row-identity-prep
                        (and prepare-result-p
                             (or (plist-get result-context :row-identity-prep)
                                 (and (clutch-db-sql-pageable-query-p base dialect)
                                      (clutch--prepare-row-identity-query
                                       connection base)))))
                       (prepared-sql (plist-get row-identity-prep :sql))
                       (identity-sql (cond ((and filter prepared-sql)
                                            (clutch-db-apply-where
                                             connection prepared-sql filter))
                                           (prepared-sql)
                                           (t sql)))
                       (server-pageable
                        (and prepare-result-p
                             (if (plist-member result-context :server-pageable)
                                 (plist-get result-context :server-pageable)
                               (and (clutch-db-sql-pageable-query-p
                                     identity-sql dialect)
                                    (not (clutch-db-sql-has-top-level-row-limit-p
                                          identity-sql dialect))
                                    (not (clutch-db-sql-locks-rows-p
                                          identity-sql dialect))))))
                       (execution-sql
                        (if server-pageable
                            (clutch-db-build-paged-sql
                             connection identity-sql 0 (1+ clutch-result-max-rows) nil 0)
                          identity-sql))
                       (retried-ambiguous nil)
                       (start (float-time)))
                  (clutch--remember-execute-debug-event
                   connection "start" sql source-buffer nil nil
                   (and prepare-result-p
                        (list :execution-sql (clutch--debug-sql-preview execution-sql)
                              :server-pageable server-pageable)))
                  (cl-labels
                      ((finish (result err &optional cancelled)
                         (if (and err (not cancelled) (not retried-ambiguous)
                                  server-pageable (not (equal execution-sql identity-sql))
                                  (buffer-live-p source-buffer)
                                  (eq connection (buffer-local-value 'clutch-connection source-buffer))
                                  (clutch-db-paged-sql-ambiguous-column-error-p connection err)
                                  (clutch--connection-alive-p connection))
                             (let (started)
                               (setq retried-ambiguous t)
                               (clutch-db-clear-error-details connection)
                               (unwind-protect
                                   (condition-case retry-err
                                       (if (with-current-buffer source-buffer
                                             (clutch--stream-page-window-async
                                              connection identity-sql 0
                                              (1+ clutch-result-max-rows)
                                              region #'finish))
                                           (setq started t)
                                         (setq started t)
                                         (finish nil err cancelled))
                                     (clutch-db-error
                                      (setq started t)
                                      (finish nil retry-err)))
                                 (unless started
                                   (release))))
                           (release)
                           (let* ((elapsed (- (float-time) start))
                                  (moved (not (equal (cadr before)
                                                     (clutch-db-metadata-scope connection))))
                                  (outcome
                                   (if (or err (eq cancelled 'confirmed))
                                       (list :error err
                                             :cancelled cancelled
                                             :connection connection
                                             :elapsed elapsed
                                             :result-context result-context
                                             :source-buffer source-buffer)
                                     (unless (clutch-db-result-connection result)
                                       (setf (clutch-db-result-connection result)
                                             connection))
                                     (when (clutch-db-result-columns result)
                                       (setq result-query-p t))
                                     (clutch--remember-execute-debug-event
                                      connection "success" sql source-buffer
                                      (clutch--query-debug-summary result) elapsed)
                                     (unless result-query-p
                                       (clutch--forget-row-identities connection))
                                     (list :result result
                                           :connection connection
                                           :elapsed elapsed
                                           :result-query-p result-query-p
                                           :resolution-context
                                           (and result-query-p
                                                present-result-p
                                                ;; A batch can return rows before switching database.
                                                (if moved 'unknown
                                                  (clutch--read-resolution-context connection)))
                                           :row-identity-prep row-identity-prep
                                           :server-pageable server-pageable
                                           :result-context result-context
                                           :source-buffer source-buffer
                                           :cancelled cancelled))))
                             ;; A batch can change database before a later statement fails.
                             (clutch--sync-statement-metadata
                              connection (unless (or err (eq cancelled 'confirmed)) sql)
                              before moved)
                             (if dispatching
                                 (setq inline-outcome outcome)
                               (funcall k outcome))))))
                    (condition-case err
                        (clutch--run-db-query-async
                         connection execution-sql region #'finish)
                      (clutch-db-error (finish nil err)))))
              (quit (clutch--handle-query-quit connection)))
            (setq dispatched t))
        (setq dispatching nil)
        (unless dispatched
          (release))))
    (when inline-outcome
      (funcall k inline-outcome))))

(defun clutch--execute-statement
    (sql connection present-result-p region k
         &optional result-context no-idle-retry-p)
  "Execute one SQL statement on CONNECTION and call K with its outcome plist.
When PRESENT-RESULT-P is non-nil, prepare result queries for pagination and
row identity.  REGION is the statement's source region, or nil.
RESULT-CONTEXT carries verified metadata for generated SQL.
NO-IDLE-RETRY-P prevents reconnecting after a proven pre-execution failure,
as required after a preceding statement in the same batch.  The caller has
already confirmed SQL."
  ;; A result kept on failure keeps its query; a new result records its own.
  (unless (plist-get result-context :keep-result-on-error)
    (setq clutch--last-query sql))
  (let ((unresolved (clutch--tx-unresolved-p connection))
        (source-buffer (current-buffer)))
    (clutch--execute-statement-attempt
     sql connection present-result-p result-context region
     (lambda (outcome)
       (let (answered retry-conn)
         (cl-flet ((answer (outcome)
                     (setq answered t)
                     (funcall k outcome)))
           ;; A reply runs this outside any command, so the reconnect or
           ;; the retry failing before it answers ends the statement on
           ;; the connection that failed: the retry's, or else the one
           ;; that could not reconnect.
           (condition-case err
               (if (and (not no-idle-retry-p)
                        (not (plist-get outcome :cancelled))
                        (not unresolved)
                        (eq (car-safe (plist-get outcome :error))
                            'clutch-db-execution-not-started)
                        (buffer-live-p source-buffer)
                        (with-current-buffer source-buffer
                          (and (eq connection clutch-connection)
                               (not (clutch--connection-alive-p connection))
                               (not (clutch-db-unreachable-namespace connection))
                               (setq retry-conn (clutch--try-reconnect))))
                        ;; The reconnect's wait can kill the buffer or move
                        ;; it to another connection, which the SQL is not for.
                        (buffer-live-p source-buffer)
                        (eq (buffer-local-value 'clutch-connection source-buffer)
                            retry-conn))
                   (with-current-buffer source-buffer
                     (let ((retry-context (copy-sequence result-context)))
                       (when retry-context
                         (cl-remf retry-context :row-identity-prep))
                       (clutch--execute-statement-attempt
                        sql retry-conn present-result-p retry-context region
                        #'answer)))
                 (answer outcome))
             (error
              (if answered
                  (signal (car err) (cdr err))
                (answer (plist-put
                         (plist-put (copy-sequence outcome) :error err)
                         :connection (or retry-conn connection))))))))))))

(defconst clutch--transaction-outcome-unknown-message
  "Connection was lost with uncommitted changes; the transaction outcome is unknown."
  "Warning shown when a dirty transaction loses its session.")

(defun clutch--connection-loss-context (connection &optional context)
  "Add transaction-loss state for CONNECTION to a copy of CONTEXT."
  (if (clutch--tx-unresolved-p connection)
      (plist-put (copy-sequence context) :transaction-outcome 'unknown)
    context))

(defun clutch--retire-query-connection (connection)
  "Retire unsafe query CONNECTION while retaining reconnect anchors."
  (unwind-protect
      (when (clutch--connection-alive-p connection)
        (clutch-db-disconnect connection))
    (clutch--preserve-dead-connection-for-reconnect connection)
    (clutch-db-clear-error-details connection)))

(defun clutch--retire-dead-query-connection (connection)
  "Retire CONNECTION when it is no longer alive, keeping reconnect anchors."
  (unless (clutch--connection-alive-p connection)
    (clutch--retire-query-connection connection)))

(defun clutch--handle-query-quit (connection)
  "Convert a raw quit on CONNECTION into an interrupt or disconnect."
  (let* ((source-buffer (current-buffer))
         (interrupted
          (condition-case err
              (and (clutch--connection-alive-p connection)
                   (clutch-db-interrupt-query connection))
            (clutch-db-error
             (let ((summary
                    (cdr (clutch--remember-query-error
                          source-buffer connection "cancel" nil err
                          (clutch--connection-loss-context connection)))))
               (message "Interrupt failed: %s"
                        (clutch--debug-workflow-message summary))
               nil)))))
    (let ((transaction-lost (and (not interrupted)
                                 (clutch--tx-unresolved-p connection))))
      (when clutch-debug-mode
        (clutch--remember-debug-event
         :connection connection
         :op "interrupt"
         :phase (if interrupted "success" "disconnect")
         :backend (and connection (clutch-db-backend-key connection))
         :summary (if interrupted
                      "Interrupted running query without disconnecting"
                    "Interrupt recovery failed; connection retired")
         :context (and transaction-lost
                       '(:transaction-outcome unknown))))
      (unless interrupted
        (clutch--retire-query-connection connection))
      (signal 'clutch-query-interrupted
              (and transaction-lost
                   (list clutch--transaction-outcome-unknown-message))))))

(defun clutch--prepare-query-activity (connection)
  "Clear stale errors and reject pending result edits for CONNECTION."
  (clutch--forget-problem-record (current-buffer) connection)
  (clutch-result--check-pending-changes))

(defun clutch--region-markers (beg end)
  "Return markers for BEG..END that follow later edits to the buffer.
Text inserted at either edge stays outside the region."
  (cons (copy-marker beg t) (copy-marker end)))

(cl-defun clutch--present-statement-outcome (sql connection outcome &optional region)
  "Present OUTCOME for SQL on CONNECTION.
REGION, when non-nil, is the statement's source region; it is marked as
executed or failed."
  (setq connection (or (plist-get outcome :connection) connection))
  (when (eq (plist-get outcome :cancelled) 'confirmed)
    (when region
      (with-current-buffer (plist-get outcome :source-buffer)
        (clutch--clear-executed-sql-overlay)))
    (cl-return-from clutch--present-statement-outcome (message "Query cancelled")))
  (if-let* ((err (plist-get outcome :error)))
      (let* ((connection-lost (not (clutch--connection-alive-p connection)))
             (context (and connection-lost
                           (clutch--connection-loss-context connection))))
        (if (and (plist-get (plist-get outcome :result-context)
                            :keep-result-on-error)
                 (not connection-lost))
            (pcase-let ((`(,raw . ,summary)
                         (clutch--remember-execute-error
                          (plist-get outcome :source-buffer)
                          connection sql err context)))
              (message "%s (result unchanged)"
                       (or (plist-get (clutch--humanize-db-error-parts raw)
                                      :summary)
                           summary)))
          (clutch--show-execution-error
           (plist-get outcome :source-buffer) connection sql err
           (plist-get outcome :elapsed) context region))
        (when connection-lost
          (clutch--retire-query-connection connection)))
    (let ((result (plist-get outcome :result))
          (elapsed (plist-get outcome :elapsed))
          (source-buffer (plist-get outcome :source-buffer)))
      ;; Mark first, as for an error, so a result that fails to show
      ;; does not leave the statement marked as running.
      (when region
        (with-current-buffer source-buffer
          (clutch--mark-executed-sql-region (car region) (cdr region))))
      (if (plist-get outcome :result-query-p)
          (clutch-result--display-select
           connection sql result elapsed
           :row-identity-prep (plist-get outcome :row-identity-prep)
           :server-pageable (plist-get outcome :server-pageable)
           :result-context (plist-get outcome :result-context)
           :resolution-context (plist-get outcome :resolution-context)
           :source-buffer source-buffer)
        (clutch-result--display result sql elapsed))
      (clutch--retire-dead-query-connection connection))))

(defun clutch--statement-running-here-p ()
  "Return non-nil while a statement of this buffer is running on its connection.
The buffer's status marker then belongs to that statement."
  (when-let* ((entry (and clutch-connection
                          (gethash clutch-connection clutch--running-queries))))
    (eq (plist-get entry :buffer) (current-buffer))))

(cl-defun clutch--report-moved-outcome (sql outcome &optional region)
  "Report OUTCOME of SQL, whose buffer has left the statement's connection.
REGION, when non-nil, is marked with the outcome, which the echo area also
gives, unless the buffer now runs a statement whose marker that would
replace, and a failure is recorded for diagnostics.  No result or error page
is drawn: the buffer's result buffer now belongs to another connection, or
to none.  Return the text the echo area gives."
  (with-current-buffer (plist-get outcome :source-buffer)
    (setq region (and (not (clutch--statement-running-here-p)) region))
    (when (eq (plist-get outcome :cancelled) 'confirmed)
      (cl-return-from clutch--report-moved-outcome
        (clutch--present-statement-outcome
         sql (plist-get outcome :connection) outcome region)))
    (let* ((connection (plist-get outcome :connection))
           (text
            (if-let* ((err (plist-get outcome :error)))
                (let ((summary (cdr (clutch--remember-execute-error
                                     (current-buffer) connection sql err))))
                  (when region
                    (clutch--mark-failed-sql-region
                     (car region) (cdr region) summary))
                  summary)
              (when region
                (clutch--mark-executed-sql-region (car region) (cdr region)))
              (format "Statement on %s finished after this buffer left it; its result is not shown"
                      (clutch--connection-key connection)))))
      (message "%s" text)
      text)))

(defun clutch--execute (sql &optional result-context region)
  "Execute SQL on the current buffer's connection.
Times execution and displays results when SQL finishes.  For SELECT
queries, applies pagination (LIMIT/OFFSET).  RESULT-CONTEXT carries
internal result metadata for generated SELECT SQL.  REGION, when
non-nil, is SQL's source region and shows its status.  Prompts for
confirmation on destructive operations."
  (clutch--ensure-connection)
  (let ((connection clutch-connection))
    (clutch--prepare-query-activity connection)
    (clutch--confirm-query-execution sql)
    (let* ((region (and region
                        (clutch--region-markers (car region) (cdr region))))
           (activity (clutch--begin-query-activity
                      connection (and region (list (car region) (cdr region))))))
      (clutch--dispatch-query-activity
       activity
       (lambda ()
         (clutch--execute-statement
          sql connection t region
          (lambda (outcome)
            (clutch--query-activity-reply
             activity (plist-get outcome :connection)
             (lambda ()
               (clutch--finish-query-activity
                activity
                (lambda ()
                  (clutch--present-statement-outcome
                   sql connection outcome region))))
             :moved (lambda ()
                      (clutch--report-moved-outcome sql outcome region))))
          result-context))))))


(defun clutch--show-execution-error
    (source-buffer connection sql err &optional elapsed context region)
  "Record ERR for SQL on CONNECTION and render the execution error result.
SOURCE-BUFFER is updated with the failed SQL marker and last result buffer
when live.  ELAPSED records the failed duration.  CONTEXT is merged into
stored diagnostics.  REGION is an optional (BEG . END) source range to mark.
Return the failure summary."
  (let* ((failure (clutch--remember-execute-error
                   source-buffer connection sql err context))
         (message (car failure))
         (summary (cdr failure))
         (display (clutch--humanize-db-error-parts message))
         (display-summary (or (plist-get display :summary) summary))
         (hints (delq nil
                      (list
                       (plist-get display :hint)
                       (when (eq (plist-get context :transaction-outcome)
                                 'unknown)
                         clutch--transaction-outcome-unknown-message))))
         (hint (and hints (string-join hints "\n"))))
    (when (and (buffer-live-p source-buffer) region)
      (with-current-buffer source-buffer
        (clutch--mark-failed-sql-region
         (car region) (cdr region) display-summary)))
    (let ((buf (clutch-result--display-error
                connection sql display-summary message elapsed hint)))
      (when (and (buffer-live-p source-buffer)
                 (buffer-live-p buf))
        (with-current-buffer source-buffer
          (setq-local clutch--last-result-buffer buf))))
    summary))

(defun clutch--execute-and-mark (sql beg end &optional at-point)
  "Execute SQL on the current buffer connection and mark BEG..END with its status.
AT-POINT non-nil means BEG..END was picked around point, so it flashes
when `clutch-pulse-statement-at-point' is non-nil."
  (pcase-let* ((`(,trim-beg . ,trim-end)
                 (or (clutch--trim-sql-bounds beg end)
                     (cons beg end))))
    (clutch--clear-executed-sql-overlay)
    (when (and at-point clutch-pulse-statement-at-point)
      (pulse-momentary-highlight-region trim-beg trim-end))
    (redisplay t)
    (clutch--execute sql nil (cons trim-beg trim-end))))

;;;; Query-at-point detection

(defun clutch--query-bounds-at-point ()
  "Return the SQL statement bounds around point as (BEG . END)."
  (let* ((text (buffer-substring-no-properties (point-min) (point-max)))
         (offset (- (point) (point-min)))
         (bounds (clutch-db-sql-blank-line-statement-bounds text offset)))
    (cons (+ (point-min) (car bounds))
          (+ (point-min) (cdr bounds)))))

(defun clutch--statement-delimited-buffer-p ()
  "Return non-nil when statement delimiters or a PL/SQL unit select the bounds."
  (let ((text (buffer-substring-no-properties (point-min) (point-max)))
        (dialect (clutch--buffer-sql-dialect)))
    (or (and (plist-get dialect :plsql) (clutch-db-sql-plsql-unit-kind text 0))
        (consp (clutch-db-sql-statement-breaks text dialect)))))

;;;; Interactive commands

(defun clutch--statement-bounds-at-point ()
  "Return the SQL statement bounds using only semicolons as delimiters.
Unlike `clutch--query-bounds-at-point', blank lines are ignored so that
long statements spanning multiple paragraphs are captured whole.
Semicolons inside strings, line comments, and block comments are skipped."
  (let* ((text (buffer-substring-no-properties (point-min) (point-max)))
         (offset (- (point) (point-min)))
         (bounds (clutch-db-sql-semicolon-statement-bounds-at-offset
                  text offset (clutch--buffer-sql-dialect))))
    (cons (+ (point-min) (car bounds))
          (+ (point-min) (cdr bounds)))))

(defun clutch--dwim-bounds-at-point ()
  "Return point-local SQL bounds for DWIM execute and preview workflows.
Prefer semicolon-delimited statement bounds when the current buffer
contains any top-level semicolon, but drop detached leading paragraphs made
only of line comments.  CQL batches and Oracle PL/SQL units also use
statement bounds.  Otherwise fall back to query-at-point bounds, which
also split on blank lines."
  (if (or (plist-get (clutch--buffer-sql-dialect) :cql)
          (clutch--statement-delimited-buffer-p))
      (let* ((statement-bounds (clutch--statement-bounds-at-point))
             (query-bounds (clutch--query-bounds-at-point))
             (statement-beg (car statement-bounds))
             (query-beg (car query-bounds)))
        (if (and (< statement-beg query-beg)
                 (cl-every
                  (lambda (line)
                    (let ((trimmed (string-trim-left line)))
                      (or (string-empty-p trimmed)
                          (string-prefix-p "--" trimmed))))
                  (split-string
                   (buffer-substring-no-properties statement-beg query-beg)
                   "\n")))
            (cons query-beg (cdr statement-bounds))
          statement-bounds))
    (clutch--query-bounds-at-point)))

(defun clutch--split-statement-specs (sql &optional base-position)
  "Split SQL into `(STATEMENT BEG END)' specs on unquoted semicolons.
BEG and END are buffer positions when BASE-POSITION is non-nil.  Semicolons
inside single-quoted strings, -- line comments, and /* */ block comments are
skipped.  PostgreSQL dollar-quoted bodies are skipped when the current SQL
product is `postgres'.  A fragment holding only comments, such as one after
the last semicolon, is no statement and is dropped unless it contains /*! or
/*M!, which open a comment whose body MySQL and MariaDB run."
  (let ((stmts nil)
        (start 0)
        (dialect (clutch--buffer-sql-dialect))
        (len (length sql)))
    (cl-labels
        ((blank-char-p (ch)
           (memq ch '(?\s ?\t ?\r ?\n)))
         (emit (end)
           (let ((tbeg start)
                 (tend end))
             (while (and (< tbeg tend)
                         (blank-char-p (aref sql tbeg)))
               (cl-incf tbeg))
             (while (and (< tbeg tend)
                         (blank-char-p (aref sql (1- tend))))
               (cl-decf tend))
             (let ((fragment (substring sql tbeg tend)))
               (when (or (string-match-p "/\\*M?!" fragment)
                         (not (string-empty-p
                               (clutch-db-sql-strip-leading-comments
                                fragment dialect))))
                 (push (list fragment
                             (and base-position (+ base-position tbeg))
                             (and base-position (+ base-position tend)))
                       stmts))))))
      (dolist (break (clutch-db-sql-statement-breaks sql dialect))
        (emit break)
        (setq start (clutch-db-sql-statement-start sql (1+ break))))
      (emit len))
    (nreverse stmts)))

(defun clutch--execute-statements (stmts)
  "Execute STMTS sequentially.
DML/DDL statements run silently; the final SELECT (if any) opens a
result buffer.  Every statement is confirmed before the first one runs.
Stops and reports on the first error."
  (let* ((specs (mapcar (lambda (stmt)
                          (if (consp stmt)
                              stmt
                            (list stmt nil nil)))
                        stmts))
         (connection clutch-connection)
         (source-buffer (current-buffer))
         (done 0)
         (last-redisplay 0.0)
         waiting
         activity)
    (clutch--prepare-query-activity connection)
    (dolist (spec specs)
      (clutch--confirm-query-execution (car spec)))
    (let (markers)
      ;; Markers follow edits made while earlier statements run.
      (setq specs (mapcar (pcase-lambda (`(,stmt ,beg ,end))
                            (if (and beg end)
                                (let ((region (clutch--region-markers beg end)))
                                  (push (car region) markers)
                                  (push (cdr region) markers)
                                  (list stmt (car region) (cdr region)))
                              (list stmt nil nil)))
                          specs)
            activity (clutch--begin-query-activity connection markers)))
    (cl-labels
        ((redraw ()
           ;; A forced redisplay costs milliseconds, which would dominate a
           ;; script of thousands of short statements.  A backend that runs
           ;; SQL synchronously never reaches the refresh timer, so the batch
           ;; shows its progress itself, as often as that timer would.
           (when (> (- (float-time) last-redisplay)
                    clutch--execution-refresh-interval)
             (redisplay t)
             (setq last-redisplay (float-time))))
         (report-complete (&optional ending)
           (message "%s statement%s %s%s"
                    (clutch--message-count done)
                    (if (= done 1) "" "s")
                    (clutch--message-keyword "executed")
                    (or ending "")))
         (fail (outcome stmt region)
           (let* ((failed-connection (plist-get outcome :connection))
                  (connection-lost
                   (not (clutch--connection-alive-p failed-connection)))
                  (context
                   (if connection-lost
                       (clutch--connection-loss-context
                        failed-connection (list :statement-index (1+ done)))
                     (list :statement-index (1+ done))))
                  (summary
                   (clutch--show-execution-error
                    source-buffer failed-connection stmt
                    (plist-get outcome :error) (plist-get outcome :elapsed)
                    context region)))
             (when connection-lost
               (clutch--retire-query-connection failed-connection))
             (format "Statement %d failed: %s" (1+ done)
                     (clutch--debug-workflow-message summary))))
         (stop-moved (outcome stmt region)
           ;; The statement in flight ran on the connection the buffer left.
           (let ((failure (and (plist-get outcome :error)
                               (clutch--report-moved-outcome
                                stmt outcome region))))
             (unless failure
               (cl-incf done)
               (when region
                 (with-current-buffer source-buffer
                   (unless (clutch--statement-running-here-p)
                     (clutch--mark-executed-sql-region
                      (car region) (cdr region))))))
             (report-complete
              (concat ", then stopped: the connection changed"
                      (and failure
                           (format "; statement %d: %s" (1+ done) failure))))))
         (handle (outcome stmt region final-p)
           ;; Return non-nil when the next statement should run.
           (cond
            ((eq (plist-get outcome :cancelled) 'confirmed)
             (clutch--finish-query-activity
              activity
              (lambda ()
                (clutch--present-statement-outcome stmt connection outcome region)))
             nil)
            ((plist-get outcome :error)
             (let (failure)
               (clutch--finish-query-activity
                activity
                (lambda () (setq failure (fail outcome stmt region))))
               ;; Only a command still running can signal to the user.
               ;; A killed buffer has already said the outcome was dropped.
               (if waiting
                   (when failure (message "%s" failure))
                 (user-error "%s" failure)))
             nil)
            (final-p
             (clutch--finish-query-activity
              activity
              (lambda ()
                (if (plist-get outcome :result-query-p)
                    (progn
                      (when (> done 0)
                        (report-complete))
                      (clutch--present-statement-outcome
                       stmt connection outcome region))
                  (cl-incf done)
                  (when region
                    (clutch--mark-executed-sql-region
                     (car region) (cdr region)))
                  (clutch--retire-dead-query-connection
                   (or (plist-get outcome :connection) connection))
                  (report-complete))))
             nil)
            (t
             (cl-incf done)
             ;; After an idle reconnect the statement ran on the new connection.
             (setq connection (plist-get outcome :connection))
             (when (and region (buffer-live-p source-buffer))
               (with-current-buffer source-buffer
                 (clutch--mark-executed-sql-region (car region) (cdr region))
                 (redraw)))
             (if (not (plist-get outcome :cancelled))
                 t
               ;; The cancel met this statement's result; stop the batch.
               (clutch--finish-query-activity
                activity
                (lambda ()
                  (clutch--retire-dead-query-connection connection)
                  (report-complete ", then cancelled")))
               nil))))
         (reply (outcome stmt region final-p continue)
           ;; A reply that came while its statement was dispatched counts
           ;; only through the gate too: a backend that waits on the
           ;; network synchronously runs timers, which can move the buffer.
           (clutch--query-activity-reply
            activity (plist-get outcome :connection)
            (lambda ()
              (when (handle outcome stmt region final-p)
                (funcall continue)))
            :moved (lambda ()
                     (if (eq (plist-get outcome :cancelled) 'confirmed)
                         (clutch--report-moved-outcome stmt outcome region)
                       (stop-moved outcome stmt region)))))
         (run ()
           ;; Run statements until one finishes asynchronously or the batch ends.
           (catch 'wait
             (while specs
               (pcase-let* ((`(,stmt ,beg ,end) (pop specs))
                            (region (and beg end (cons beg end)))
                            (final-p (null specs))
                            (dispatching t)
                            (inline nil)
                            (next nil))
                 (with-current-buffer source-buffer
                   (when region
                     (clutch--clear-executed-sql-overlay)
                     (redraw))
                   (clutch--execute-statement
                    stmt connection final-p region
                    (lambda (outcome)
                      (if dispatching
                          (setq inline (list outcome))
                        (setq waiting t)
                        (reply outcome stmt region final-p #'run)))
                    nil (> done 0)))
                 (setq dispatching nil)
                 (when inline
                   (reply (car inline) stmt region final-p
                          (lambda () (setq next t))))
                 (unless next
                   (throw 'wait nil)))))))
      (clutch--dispatch-query-activity activity #'run))))

;;;###autoload (autoload 'clutch-execute-dwim "clutch" nil t)
(defun clutch-execute-dwim (beg end)
  "Execute SQL from BEG to END using the most useful local boundary.
With an active region, execute that region.  Otherwise, prefer the
semicolon-delimited statement at point when the current buffer contains
top-level semicolons; fall back to the current query-at-point when it does
not.  When the region contains multiple semicolon-separated statements, they
are executed sequentially."
  (interactive
   (if (use-region-p)
       (list (region-beginning) (region-end))
     (list (point) (point))))
  (clutch--ensure-connection)
  (if (use-region-p)
      (clutch--execute-sql-range beg end "region")
    (pcase-let* ((`(,qb . ,qe) (clutch--dwim-bounds-at-point))
                 (sql (string-trim (buffer-substring-no-properties qb qe))))
      (when (string-empty-p sql)
        (user-error "No SQL at point"))
      (clutch--execute-and-mark sql qb qe t))))

(defun clutch--execute-sql-range (beg end scope)
  "Execute trimmed SQL between BEG and END for SCOPE.
Semicolon-delimited multi-statement ranges run sequentially."
  (let* ((raw-sql (buffer-substring-no-properties beg end))
         (sql (string-trim raw-sql))
         (stmts (clutch--split-statement-specs raw-sql beg)))
    (when (or (string-empty-p sql) (null stmts))
      (user-error "No SQL in %s" scope))
    (if (cdr stmts)
        (clutch--execute-statements stmts)
      (apply #'clutch--execute-and-mark (car stmts)))))

;;;###autoload (autoload 'clutch-execute-region "clutch" nil t)
(defun clutch-execute-region (beg end)
  "Execute SQL in the region from BEG to END.
Semicolon-delimited multi-statement regions run sequentially."
  (interactive "r")
  (clutch--ensure-connection)
  (clutch--execute-sql-range beg end "region"))

;;;###autoload (autoload 'clutch-execute-buffer "clutch" nil t)
(defun clutch-execute-buffer ()
  "Execute SQL in the current buffer.
Semicolon-delimited multi-statement buffers run sequentially."
  (interactive)
  (clutch--ensure-connection)
  (clutch--execute-sql-range (point-min) (point-max) "buffer"))

(defun clutch--find-connection ()
  "Find a live database connection from any `clutch-mode' buffer.
Returns the connection or nil."
  (cl-loop for buf in (buffer-list)
           for conn = (buffer-local-value 'clutch-connection buf)
           when (clutch--connection-alive-p conn)
           return conn))

;;;; Indirect edit buffer

(defun clutch--string-at-point ()
  "Return the string literal content at point, or nil.
Uses `syntax-ppss' to detect string boundaries, so it works in
any mode that has a proper syntax table (Java, Kotlin, Python,
Go, Ruby, etc.)."
  (let ((ppss (syntax-ppss)))
    (when (nth 3 ppss)
      (let ((str-start (nth 8 ppss)))
        (save-excursion
          (goto-char str-start)
          (forward-sexp 1)
          (buffer-substring-no-properties (1+ str-start) (1- (point))))))))

(defvar clutch--indirect-mode-map
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "C-c '") #'clutch-indirect-execute)
    (define-key map (kbd "C-c C-k") #'clutch-indirect-abort)
    map)
  "Keymap for `clutch--indirect-mode'.")

(define-minor-mode clutch--indirect-mode
  "Minor mode active in indirect SQL edit buffers.
\\<clutch--indirect-mode-map>
Key bindings:
  \\[clutch-indirect-execute]   Execute and close
  \\[clutch-indirect-abort]     Abort and close"
  :lighter " Indirect")

;;;###autoload (autoload 'clutch-indirect-execute "clutch" nil t)
(defun clutch-indirect-execute ()
  "Execute the SQL in the indirect buffer, then close it.
The SQL runs in another buffer that holds the connection, as a statement
run there would.  When the session is this buffer's own, as after
connecting here, or no other buffer holds it, the SQL runs here and the
buffer is buried instead of killed."
  (interactive)
  (let ((sql (string-trim
              (buffer-substring-no-properties (point-min) (point-max))))
        (conn (or clutch-connection
                  (clutch--find-connection)))
        (indirect (current-buffer)))
    (when (string-empty-p sql)
      (user-error "No SQL to execute"))
    (unless conn
      (user-error "No active connection"))
    (let ((home (or (and (clutch--borrowed-session-p)
                         (cl-find-if
                          (lambda (buffer)
                            (and (not (eq buffer indirect))
                                 (eq (buffer-local-value 'clutch-connection
                                                         buffer)
                                     conn)))
                          (buffer-list)))
                    indirect)))
      ;; Killing the buffer the statement runs in would drop its reply.
      (quit-window (not (eq home indirect)))
      (with-current-buffer home
        (clutch--execute sql)))))

;;;###autoload (autoload 'clutch-indirect-abort "clutch" nil t)
(defun clutch-indirect-abort ()
  "Abort the indirect edit buffer."
  (interactive)
  (quit-window 'kill))

(defun clutch--extract-indirect-sql-text ()
  "Return SQL text to populate an indirect edit buffer.
Uses region if active, string literal at point if inside one,
or the current line otherwise."
  (string-trim
   (cond
    ((use-region-p)
     (buffer-substring-no-properties (region-beginning) (region-end)))
    ((clutch--string-at-point))
    (t
     (buffer-substring-no-properties
      (line-beginning-position) (line-end-position))))))

;;;###autoload (autoload 'clutch-edit-indirect "clutch" nil t)
(defun clutch-edit-indirect ()
  "Open an indirect `clutch-mode' buffer with SQL extracted from context.
With an active region, use the region.  When point is inside a
string literal (DAO code, etc.), extract the string content.
Otherwise use the current line.

The indirect buffer inherits the connection from any live
`clutch-mode' buffer.  Edit the SQL freely, then press
\\<clutch--indirect-mode-map>\\[clutch-indirect-execute] \
to execute or \\[clutch-indirect-abort] to abort."
  (interactive)
  (let* ((text (clutch--extract-indirect-sql-text))
         (conn (or clutch-connection
                   (clutch--find-connection)))
         (context (clutch--connection-context conn))
         (target (clutch--session-target-of conn))
         (buf  (generate-new-buffer "*clutch: indirect*")))
    (pop-to-buffer buf)
    (clutch-mode)
    (when conn
      (clutch--bind-connection-context conn (car context) (cadr context))
      (setq-local clutch--session-target target)
      (clutch--update-mode-line))
    (clutch--indirect-mode 1)
    (insert text)
    (goto-char (point-min))
    (message "Edit SQL, then C-c ' to execute, C-c C-k to abort")))

;;;; REPL mode

(defvar clutch-repl-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map comint-mode-map)
    (define-key map (kbd "RET") #'clutch-repl-send-input)
    (define-key map (kbd "<return>") #'clutch-repl-send-input)
    (define-key map (kbd "C-c C-e") #'clutch-connect)
    (clutch--install-transaction-keybindings map)
    (define-key map (kbd "C-c C-j") #'clutch-jump)
    (define-key map (kbd "C-c C-d") #'clutch-describe-dwim)
    (define-key map (kbd "C-c C-o") #'clutch-act-dwim)
    (define-key map (kbd "C-c C-l") #'clutch-switch-schema)
    (define-key map (kbd "C-g") #'clutch-cancel-query-or-quit)
    map)
  "Keymap for `clutch-repl-mode'.")

(defvar-local clutch-repl--pending-input ""
  "Accumulated partial SQL input waiting for a semicolon.")

;;;###autoload (autoload 'clutch-repl-mode "clutch" nil t)
(define-derived-mode clutch-repl-mode comint-mode "clutch-repl"
  "Major mode for database REPL.

\\<clutch-repl-mode-map>
  \\[clutch-connect]\tConnect to server
  \\[clutch-jump]\tObject jump
  \\[clutch-describe-dwim]\tDescribe object
  \\[clutch-act-dwim]\tObject actions
  \\[clutch-switch-schema]\tSwitch schema/database"
  (setq comint-prompt-regexp "^db> \\|^    -> ")
  (setq comint-input-sender #'clutch-repl--input-sender)
  (clutch--install-completion-capfs)
  (add-hook 'xref-backend-functions #'clutch--xref-backend nil t)
  (add-hook 'kill-buffer-hook #'clutch--disconnect-on-kill nil t))

(defun clutch-repl--prompt (&optional continuation)
  "Return the REPL prompt string.
When CONTINUATION is non-nil, return the continuation prompt."
  (propertize (if continuation "    -> " "db> ")
              'face 'minibuffer-prompt))

(defun clutch-repl--input-start-position ()
  "Return the best input-start position for the current REPL line."
  (save-excursion
    (beginning-of-line)
    (if (looking-at comint-prompt-regexp)
        (match-end 0)
      (point))))

(defun clutch-repl--ensure-process ()
  "Ensure the current REPL buffer has a live dummy comint process."
  (let ((proc (get-buffer-process (current-buffer))))
    (if (and proc (process-live-p proc))
        proc
      (let ((mark-pos (and proc (marker-position (process-mark proc)))))
        (when proc
          (delete-process proc))
        (setq proc (start-process "clutch-repl" (current-buffer) "cat"))
        (set-process-query-on-exit-flag proc nil)
        (set-marker (process-mark proc)
                    (or mark-pos (clutch-repl--input-start-position))
                    (current-buffer))
        proc))))

;;;###autoload (autoload 'clutch-repl-send-input "clutch" nil t)
(defun clutch-repl-send-input ()
  "Send REPL input, recreating the dummy comint process when needed."
  (interactive)
  (clutch-repl--ensure-process)
  (comint-send-input))

(defun clutch-repl--input-complete-p (input)
  "Return non-nil when INPUT ends with a top-level statement terminator.
The terminator must sit outside string literals and comments under
the connection's dialect, and outside parentheses, so a line ending inside
an open literal keeps accumulating instead of executing a fragment."
  (let ((end (string-match "[;/][ \t\r\n]*\\'" input)))
    (and end
         (memq end (clutch-db-sql-statement-breaks
                    input (clutch--buffer-sql-dialect)))
         t)))

(defun clutch-repl--input-sender (_proc input)
  "Process INPUT from comint.
Accumulates input until a statement terminator ends it, then executes."
  (let ((combined (concat clutch-repl--pending-input
                          (unless (string-empty-p clutch-repl--pending-input) "\n")
                          input)))
    (if (clutch-repl--input-complete-p combined)
        (progn
          (setq clutch-repl--pending-input "")
          (let ((sql (string-trim combined)))
            ;; A slash line terminates Oracle input on the client.
            (clutch-repl--execute-and-print
             (if (string-suffix-p "/" sql) (string-trim-right (substring sql 0 -1)) sql))))
      (setq clutch-repl--pending-input combined)
      (clutch-repl--output (clutch-repl--prompt t)))))

(defun clutch-repl--font-lock-output (text)
  "Return TEXT with display faces preserved in a font-locked REPL buffer."
  (let ((copy (copy-sequence text))
        (pos 0)
        next face)
    (while (< pos (length copy))
      (setq next (or (next-single-property-change pos 'face copy)
                     (length copy))
            face (get-text-property pos 'face copy))
      (when face
        (add-text-properties pos next `(font-lock-face ,face) copy))
      (setq pos next))
    copy))

(defun clutch-repl--output (text)
  "Insert TEXT into the REPL buffer at the process mark."
  (let ((inhibit-read-only t)
        (proc (clutch-repl--ensure-process)))
    (goto-char (process-mark proc))
    (insert (clutch-repl--font-lock-output text))
    (set-marker (process-mark proc) (point))))

(defun clutch-repl--format-dml-result (result elapsed)
  "Format a DML RESULT with ELAPSED time as a string for the REPL."
  (let ((msg (concat "\n"
                     (mapconcat (lambda (message) (concat message "\n"))
                                (clutch-db-result-messages result))
                     (clutch--message-keyword "Affected rows")
                     ": "
                     (clutch--message-count
                      (or (clutch-db-result-affected-rows result) 0)))))
    (when-let* ((id (clutch-db-result-last-insert-id result))
                ((> id 0)))
      (setq msg (concat msg
                        ", "
                        (clutch--message-keyword "Last insert ID")
                        ": "
                        (clutch--message-count id))))
    (when-let* ((w (clutch-db-result-warnings result))
                ((> w 0)))
      (setq msg (concat msg
                        ", "
                        (clutch--message-keyword "Warnings")
                        ": "
                        (clutch--message-count w))))
    (concat msg
            " ("
            (clutch--message-literal (format "%.3fs" elapsed))
            ")\n\n"
            (clutch-repl--prompt))))

(defun clutch-repl--format-error (message)
  "Format MESSAGE as a REPL error."
  (concat "\n"
          (propertize "ERROR" 'face 'error)
          ": "
          (propertize message 'face 'clutch-error-summary-face)
          "\n\n"
          (clutch-repl--prompt)))

(defun clutch-repl--execute-and-print (sql)
  "Execute SQL from the REPL and display the result when it finishes."
  (let ((repl-buffer (current-buffer)))
    (cl-labels ((output (text)
                  (when (buffer-live-p repl-buffer)
                    (with-current-buffer repl-buffer
                      (clutch-repl--output text))))
                (report-error (err)
                  (if (eq (car err) 'clutch-query-interrupted)
                      (output (clutch-repl--format-error
                               (or (cadr err) "Query interrupted")))
                    (let ((summary
                           (cdr (clutch--remember-query-error
                                 repl-buffer clutch-connection "repl" sql err))))
                      (output (clutch-repl--format-error summary)))))
                (present (outcome)
                  (let ((elapsed (plist-get outcome :elapsed)))
                    (if-let* ((db-error (plist-get outcome :error)))
                        (let* ((connection (plist-get outcome :connection))
                               (connection-lost
                                (not (clutch--connection-alive-p connection)))
                               (context
                                (and connection-lost
                                     (clutch--connection-loss-context connection)))
                               (summary
                                (cdr (clutch--remember-execute-error
                                      repl-buffer connection sql db-error context)))
                               (display-summary
                                (if (eq (plist-get context :transaction-outcome)
                                        'unknown)
                                    (concat summary "\n"
                                            clutch--transaction-outcome-unknown-message)
                                  summary)))
                          (when connection-lost
                            (clutch--retire-query-connection connection))
                          (output (clutch-repl--format-error display-summary)))
                      (let ((result (plist-get outcome :result))
                            (connection (or (plist-get outcome :connection)
                                            clutch-connection)))
                        (if (plist-get outcome :result-query-p)
                            (let* ((rows (clutch-db-result-rows result))
                                   (row-count
                                    (if (plist-get outcome :server-pageable)
                                        (min (length rows) clutch-result-max-rows)
                                      (length rows))))
                              (clutch--present-statement-outcome
                               sql connection outcome)
                              (output
                               (concat "\n"
                                       (mapconcat (lambda (message)
                                                    (concat message "\n"))
                                                  (clutch-db-result-messages result))
                                       (clutch--message-count row-count)
                                       " "
                                       (if (= row-count 1) "row" "rows")
                                       " shown in "
                                       (clutch--message-ident "result buffer")
                                       " in "
                                       (clutch--message-literal
                                        (format "%.3fs" elapsed))
                                       "\n\n"
                                       (clutch-repl--prompt))))
                          (output
                           (clutch-repl--format-dml-result result elapsed))
                          (clutch--retire-dead-query-connection connection)))))))
      (condition-case err
          (progn
            (clutch--ensure-connection)
            (clutch--prepare-query-activity clutch-connection)
            (clutch--confirm-query-execution sql)
            (let* ((connection clutch-connection)
                   (activity (clutch--begin-query-activity connection)))
              (clutch--dispatch-query-activity
               activity
               (lambda ()
                 (clutch--execute-statement
                  sql connection t nil
                  (lambda (outcome)
                    (clutch--query-activity-reply
                     activity (plist-get outcome :connection)
                     (lambda ()
                       (clutch--finish-query-activity
                        activity
                        (lambda ()
                          (condition-case err
                              (if (eq (plist-get outcome :cancelled) 'confirmed)
                                  (output (concat "\nQuery cancelled\n\n"
                                                  (clutch-repl--prompt)))
                                (present outcome))
                            (error (report-error err))))))
                     :moved
                     (lambda ()
                       (let ((text (clutch--report-moved-outcome sql outcome)))
                         (output (if (plist-get outcome :error)
                                     (clutch-repl--format-error text)
                                   (concat "\n" text "\n\n"
                                           (clutch-repl--prompt)))))))))))))
        (error (report-error err))))))

;;;###autoload (autoload 'clutch-repl "clutch" nil t)
(defun clutch-repl ()
  "Start a database REPL buffer."
  (interactive)
  (let* ((buf-name "*clutch REPL*")
         (buf (get-buffer-create buf-name)))
    (unless (comint-check-proc buf)
      (with-current-buffer buf
        (unless (derived-mode-p 'clutch-repl-mode)
          (clutch-repl-mode))
        (clutch-repl--ensure-process)
        (clutch-repl--output (clutch-repl--prompt))))
    (pop-to-buffer buf '((display-buffer-at-bottom)))))

;;;; Query editing major mode

(defvar clutch-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map sql-mode-map)
    (clutch--install-query-keybindings map #'clutch-dispatch)
    (clutch--install-transaction-keybindings map)
    (define-key map (kbd "C-c C-v") 'clutch-er-diagram)
    (define-key map (kbd "C-c C-z") #'undefined)
    (define-key map (kbd "C-c C-n") #'undefined)
    (define-key map (kbd "C-c TAB") #'clutch-complete-at-point)
    (define-key map (kbd "TAB") #'clutch-complete-qualified-or-indent)
    map)
  "Keymap for `clutch-mode'.")

;;;###autoload (autoload 'clutch-mode "clutch" nil t)
(define-derived-mode clutch-mode sql-mode "clutch"
  "Major mode for editing and executing SQL queries.

\\<clutch-mode-map>
Key bindings:
  \\[clutch-execute-dwim]       Execute region or statement/query at point
  \\[clutch-execute-region]     Execute region
  \\[clutch-execute-buffer]     Execute buffer
  \\[clutch-connect]    Connect to server
  \\[clutch-jump]       Object jump
  \\[clutch-describe-dwim]      Describe object
  \\[clutch-act-dwim]   Object actions
  \\[clutch-switch-schema]      Switch schema/database
  \\[clutch-complete-at-point]  Complete SQL identifier at point
  \\[clutch-complete-qualified-or-indent]       Complete qualified column or indent"
  (clutch--query-mode-common-setup)
  (clutch--install-completion-capfs)
  (add-hook 'eldoc-documentation-functions
            #'clutch--eldoc-function nil t)
  (add-hook 'xref-backend-functions #'clutch--xref-backend nil t))

;;;###autoload
(add-to-list 'auto-mode-alist '("\\.mysql\\'" . clutch-mode))

;;;; Transient dispatch menu

(defun clutch--dispatch-transaction-controls-p ()
  "Return non-nil when the current connection has transaction controls."
  (and clutch-connection
       (clutch-db-manual-commit-supported-p clutch-connection)))

(defun clutch--dispatch-auto-commit-description ()
  "Return the transient description for the current auto-commit state."
  (concat "Auto-commit "
          (clutch--transient-state-display
           (if (clutch-db-manual-commit-p clutch-connection) 'manual 'auto)
           '((manual . "manual") (auto . "auto")))))

(defun clutch--dispatch-context-description ()
  "Return the connection the dispatch menu acts on, for its heading.
It reads the buffer's cached render state, so opening the menu asks the
server nothing."
  (let ((state clutch--connection-render-state))
    (if (plist-get state :connected-p)
        (mapconcat
         #'identity
         (delq nil
               (list (propertize (plist-get state :connection-label)
                                 'face 'transient-value)
                     (plist-get state :backend-label)
                     (let ((namespace (plist-get state :namespace)))
                       (and (stringp namespace)
                            (not (string-empty-p namespace))
                            namespace))))
         " · ")
      (propertize "Not connected" 'face 'transient-inactive-value))))

;;;###autoload (autoload 'clutch-dispatch "clutch" nil t)
(transient-define-prefix clutch-dispatch ()
  "Main dispatch menu for clutch."
  [:description clutch--dispatch-context-description
   :pad-keys t
   ["Connection"
    ("c" "Connect" clutch-connect)
    ("q" "Query console" clutch-query-console)
    ("f" "SQLite file" clutch-query-sqlite-file)
    ("S" "Prepare SSH" clutch-prepare-ssh-host)
    ("d" "Disconnect" clutch-disconnect)]
   ["Transaction"
    :if clutch--dispatch-transaction-controls-p
    ("m" "Commit" clutch-commit)
    ("u" "Rollback" clutch-rollback)
    ("a" "Auto-commit" clutch-toggle-auto-commit
     :description clutch--dispatch-auto-commit-description
     :inapt-if (lambda ()
                 (and (clutch-db-manual-commit-p clutch-connection)
                      (clutch--tx-unresolved-p clutch-connection))))]
   ["Run"
    ("x" "DWIM" clutch-execute-dwim)
    ("r" "Region" clutch-execute-region)
    ("b" "Buffer" clutch-execute-buffer)
    ("E" "Explain plan" clutch-explain-plan)
    ("e" "Export query to file" clutch-export-query)]]
  [:pad-keys t
   ["Objects"
    ("j" "Jump to object" clutch-jump)
    ("D" "Describe object" clutch-describe-dwim)
    ("o" "Object actions" clutch-act-dwim)
    ("v" "ER view" clutch-er-diagram)
    ("l" "Switch schema/db" clutch-switch-schema)
    ("s" "Refresh schema" clutch-refresh-schema)]
   ["Tools"
    ("R" "REPL" clutch-repl)
    ("'" "Indirect edit" clutch-edit-indirect)
    ("k" "Copy agent context" clutch-copy-context-for-agent)]])

(provide 'clutch-query)
;;; clutch-query.el ends here
