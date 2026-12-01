;;; clutch-edit.el --- Staged result edit and insert workflow -*- lexical-binding: t; -*-

;; SPDX-License-Identifier: GPL-3.0-or-later

;;; Commentary:

;; Internal result editing, insert, and staged mutation helpers loaded from `clutch.el'.

;;; Code:

(require 'cl-lib)
(require 'clutch-backend)
(require 'clutch-connection)
(require 'clutch-diagnostics)
(require 'clutch-schema)
(require 'clutch-ui)
(require 'json)

(defcustom clutch-insert-validation-idle-delay 0.2
  "Idle seconds before validating heavier insert fields such as JSON."
  :type 'number
  :group 'clutch)

(defvar clutch--row-identity)
(defvar clutch--active-edit-cell)
(defvar clutch--result-column-defs)
(defvar clutch--result-column-details)
(defvar clutch--result-columns)
(defvar clutch--result-resolution-context)
(defvar clutch--row-identity-error-message)
(defvar clutch--row-identity-status)
(defvar clutch-record--result-buffer)

(defvar-local clutch--fk-info nil
  "Outgoing relations by result index, with each target column in :ref-column.")
(defvar-local clutch--pending-deletes nil
  "List of row identity vectors staged for deletion.")
(defvar-local clutch--pending-edits nil
  "Alist of staged edits: ((IDENTITY-VEC . COL-IDX) . NEW-VALUE).")
(defvar-local clutch--pending-inserts nil
  "List of field alists staged for insertion.")

(defun clutch-result--refuse-if-moved ()
  "Signal unless the connection resolves names as this result's query did.
A staged change, a page, a count and an export name the result's tables
as its query did, and the connection resolves them wherever it is when
they run: after a switch of schema, database or search path, or a
reconnect that restored another one, they would reach other tables.
Nothing is checked while the connection is not live, and a failure to
ask where it is now is reported as the server gave it."
  (when (and clutch--result-resolution-context
             (clutch--connection-alive-p clutch-connection))
    (cond
     ((eq clutch--result-resolution-context 'unknown)
      (user-error
       "Cannot tell where this result's query ran; run the query again"))
     ((not (equal clutch--result-resolution-context
                  (condition-case err
                      (clutch-db-resolution-context clutch-connection)
                    (clutch-db-error
                     (user-error "%s" (clutch--humanize-db-error
                                       (clutch-db--error-message err)))))))
      (user-error
       "The connection moved to another database or schema since this result's query ran; switch back, or run the query again")))))

(defun clutch-result--require-connection ()
  "Signal unless this result has a connection, live or lost.
A result whose session ended has none, and `clutch--ensure-connection'
says so.  A lost one still builds SQL as its backend does, and the
command that runs the SQL reconnects it."
  (unless clutch-connection
    (clutch--ensure-connection)))

(defun clutch-edit--require-sql-staged-mutation (op)
  "Signal unless SQL staged mutation OP is available for this result.
It is not while a query runs on the connection, since a page arriving
then would drop what was staged, nor once the connection moved from
where the result's query ran."
  (unless (clutch-db-sql-surface-p clutch-connection clutch--connection-params)
    (user-error
     "%s is SQL-only and is not available for non-SQL results" op))
  (clutch--refuse-while-running clutch-connection)
  (clutch-result--refuse-if-moved))

;;;; Cell editing (C-c ')

(defvar-local clutch-result--edit-callback nil
  "Callback for the cell edit buffer: (lambda (new-value) ...).")

(defvar-local clutch-result--edit-result-buffer nil
  "The result buffer to stage edits in after `clutch-result-edit-finish'.")

(defvar-local clutch-result-edit--return-buffer nil
  "Buffer that opened the current single-cell edit buffer.")

(defvar-local clutch-result-edit--result-viewport nil
  "Result window viewport captured when the edit buffer opened.")

(defvar-local clutch-result-edit--initial-value-state nil
  "Cons of special-value state and text captured when the edit buffer opened.")

(defvar-local clutch-result-edit--column-name nil
  "Column name for the current single-cell edit buffer.")

(defvar-local clutch-result-edit--target-label nil
  "Qualified write target captured when this cell editor was opened.")

(defvar-local clutch-result-edit--column-def nil
  "Column definition plist for the current single-cell edit buffer.")

(defvar-local clutch-result-edit--column-detail nil
  "Schema detail plist for the current single-cell edit buffer.")

(defvar-local clutch-result-edit--blob-encoding nil
  "Source byte encoding retained while editing a JDBC text BLOB.")

(defvar-local clutch-result-edit--validation-timer nil
  "Idle validation timer for the current single-cell edit buffer.")

(defvar-local clutch-result-edit--error-message nil
  "Current validation message for the single-cell edit buffer, or nil.")

(defvar-local clutch-result-edit--target-cell nil
  "Cons cell (ROW-IDX . COL-IDX) represented by this edit buffer.")

(defvar-local clutch-result-edit--special-value nil
  "Special value staged by this edit buffer: nil, `null', or `default'.")

(defvar-local clutch-result-edit--special-placeholder-overlay nil
  "Overlay displaying a special database value in an edit buffer.")

(defvar-local clutch-result-edit--default-supported-p nil
  "Non-nil when this edit buffer's connection supports UPDATE DEFAULT.")

(defvar-local clutch-result-edit-json--parent-buffer nil
  "Parent edit buffer for the current JSON sub-editor.")

(defvar-local clutch-result-edit-json--field-name nil
  "Field name for the current JSON sub-editor.")

(defvar-local clutch-result-edit-json--whole-edit-p nil
  "Non-nil when this JSON editor owns the whole result cell edit.")

(defvar clutch--result-edit-mode-map
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "C-c C-c") #'clutch-result-edit-finish)
    (define-key map (kbd "C-c C-k") #'clutch-result-edit-cancel)
    (define-key map (kbd "C-c '") #'clutch-result-edit-json-field)
    (define-key map (kbd "M-TAB") #'clutch-result-edit-complete-field)
    (define-key map (kbd "C-M-i") #'clutch-result-edit-complete-field)
    (define-key map (kbd "C-c .") #'clutch-result-edit-set-current-time)
    (define-key map (kbd "C-c C-n") #'clutch-result-edit-set-null)
    (define-key map (kbd "C-c C-d") #'clutch-result-edit-set-default)
    map)
  "Keymap for the cell edit buffer.")

(define-minor-mode clutch--result-edit-mode
  "Minor mode for editing a database cell value.
\\<clutch--result-edit-mode-map>
\\[clutch-result-edit-finish]  Accept edit
\\[clutch-result-edit-cancel]  Cancel
\\[clutch-result-edit-complete-field]  Complete enum/bool-like values
\\[clutch-result-edit-set-current-time]  Set temporal field to now
\\[clutch-result-edit-set-null]  Set database NULL
\\[clutch-result-edit-set-default]  Set database DEFAULT
\\[clutch-result-edit-json-field]  Open JSON editor"
  :lighter " DB-Edit"
  :keymap clutch--result-edit-mode-map
  (if clutch--result-edit-mode
      (progn
        (add-hook 'after-change-functions #'clutch-result-edit--after-change nil t)
        (add-hook 'kill-buffer-hook #'clutch-result-edit--clear-active-target nil t))
    (remove-hook 'after-change-functions #'clutch-result-edit--after-change t)
    (remove-hook 'kill-buffer-hook #'clutch-result-edit--clear-active-target t)
    (clutch-result-edit--cancel-validation-timer)
    (clutch-result-edit--set-special-value nil)
    (setq-local clutch-result-edit--error-message nil)))

(defun clutch-result--field-candidates-from-detail (detail)
  "Return completion candidates derived from column DETAIL, or nil."
  (let ((type (downcase (or (plist-get detail :type) ""))))
    (or (clutch-result-insert--enum-candidates type)
        (cond
         ((member type '("boolean" "bool"))
          '("true" "false"))
         ((member type '("tinyint(1)" "bit(1)"))
          '("0" "1"))
         (t nil)))))

(defun clutch-result--field-json-p (col-def detail)
  "Return non-nil when COL-DEF/DETAIL describe a JSON field."
  (let ((type (downcase (or (plist-get detail :type) ""))))
    (or (eq (plist-get col-def :type-category) 'json)
        (string= type "json"))))

(defun clutch-result--editable-field-string (value col-def detail)
  "Return editable text for VALUE in a field described by COL-DEF/DETAIL."
  (clutch-db-require-complete-value value)
  (if (clutch-result--field-json-p col-def detail)
      (clutch--json-value-to-string value)
    (clutch--format-value value)))

(defun clutch-result--writable-source-column (cidx op)
  "Return the writable source column at CIDX, or signal for OP.
Real query results carry an explicit `:source-column' key, including nil when
the SELECT projection cannot be proven writable."
  (let* ((column-def (nth cidx clutch--result-column-defs))
         (display-name (nth cidx clutch--result-columns))
         (source-known-p (plist-member column-def :source-column))
         (source-column (plist-get column-def :source-column)))
    (when (plist-get column-def :hidden)
      (user-error "Cannot %s: hidden result column %s is not writable"
                  op display-name))
    (cond
     ((and source-known-p source-column)
      source-column)
     (source-known-p
      (user-error "Cannot %s: result column %s is not a direct source column"
                  op display-name))
     (t
     (user-error "Cannot %s: writable source for result column %s is unknown"
                  op display-name)))))

(defun clutch-result--bind-source-columns (columns target &optional details)
  "Resolve unconfirmed source spellings in COLUMNS on TARGET.
Use exact names in DETAILS and cached spellings for fully qualified tables.
Ask the original relation about remaining names together."
  (when-let* ((pending (seq-filter (lambda (col) (plist-get col :unresolved-source)) columns)))
    (let* ((names (delete-dups (mapcar (lambda (col) (plist-get col :source-column)) pending)))
           (known (append (mapcar (lambda (detail) (plist-get detail :name)) details)
                          (cl-loop for col in columns unless (plist-get col :unresolved-source)
                                   collect (plist-get col :source-column))))
           (unknown (seq-difference names known #'equal))
           ;; A relative target can name different tables on the two sessions.
           (catalog (pcase (clutch--result-source-key)
                      ((and key `(,(pred stringp) ,(pred stringp) ,_))
                       (plist-get (clutch--table-metadata clutch-connection key) :catalog-columns))))
           (bindings (when unknown
                       (clutch-result--refuse-if-moved)
                       (when catalog
                         (setq unknown (seq-remove (lambda (name) (gethash name catalog)) unknown)))
                       (when unknown
                         (clutch-db-resolve-column-names clutch-connection unknown target)))))
      (dolist (col pending)
        (let* ((name (plist-get col :source-column))
               (bound (or (cdr (assoc name bindings)) (car (member name known))
                          (and catalog (gethash name catalog)))))
          (when bound
            (setf (plist-get col :source-column) bound
                  (plist-get col :unresolved-source) nil)))))))

(defun clutch-result--source-column-details (table op indices)
  "Load details of source TABLE and bind the result columns at INDICES for OP."
  (clutch--ensure-connection)
  (clutch-result--refuse-if-moved)
  (let ((details (or (clutch--ensure-column-details clutch-connection table t)
                     (user-error "Cannot %s: source column metadata is unavailable" op))))
    (clutch-result--bind-source-columns
     (mapcar (lambda (i) (nth i clutch--result-column-defs)) indices)
     (clutch-result--insert-target clutch-connection table clutch--last-query) details)
    details))

(defun clutch-result--writable-source-detail (table cidx op &optional details)
  "Return canonical source-column metadata for CIDX in TABLE during OP.
TABLE is a metadata key from `clutch--table-key'.  A database-confirmed
name must match DETAILS exactly."
  (let* ((details (or details (clutch-result--source-column-details table op (list cidx))))
         (name (clutch-result--writable-source-column cidx op)))
    (if (plist-member (nth cidx clutch--result-column-defs) :unresolved-source)
        (or (cl-find name details :key (lambda (detail) (plist-get detail :name)) :test #'equal)
            (user-error "Cannot %s: source column %s is missing from table metadata" op name))
      (clutch-db-source-column-detail name details op))))

(defun clutch-result--field-metadata-tags (col-def detail)
  "Return short metadata tags for COL-DEF and DETAIL."
  (let* ((type-category (plist-get col-def :type-category))
         (type (downcase (or (plist-get detail :type) "")))
         tags)
    (when (clutch-result-insert--enum-candidates type)
      (push "enum" tags))
    (when (or (member type '("boolean" "bool"))
              (member type '("tinyint(1)" "bit(1)")))
      (push "bool" tags))
    (when (clutch-result--field-json-p col-def detail)
      (push "json" tags))
    (when (eq type-category 'date)
      (push "date" tags))
    (when (eq type-category 'time)
      (push "time" tags))
    (when (eq type-category 'datetime)
      (push "datetime" tags))
    (nreverse tags)))

(defun clutch-result--field-validation-message (field-name value col-def detail)
  "Validate FIELD-NAME/VALUE for COL-DEF/DETAIL.
Return nil when validation succeeds, or signal `user-error' when invalid."
  (clutch-result--validate-field-value field-name value col-def detail)
  nil)

(defun clutch-result-edit--field-candidates ()
  "Return completion candidates for the current edit buffer, or nil."
  (clutch-result--field-candidates-from-detail clutch-result-edit--column-detail))

(defun clutch-result-edit-completion-at-point ()
  "Return CAPF data for the current edit buffer, or nil."
  (when-let* ((candidates (clutch-result-edit--field-candidates)))
    (list (point-min) (point-max) candidates :exclusive 'no)))

(defun clutch-result-edit--temporal-p ()
  "Return non-nil when the current edit buffer is for a temporal column."
  (memq (plist-get clutch-result-edit--column-def :type-category)
        '(date time datetime)))

(defun clutch-result-edit--json-p ()
  "Return non-nil when the current edit buffer is for a JSON column."
  (clutch-result--field-json-p clutch-result-edit--column-def
                               clutch-result-edit--column-detail))

(defun clutch-result-edit--json-text-p (text)
  "Return non-nil when TEXT is a JSON object or array string."
  (and (clutch--json-like-string-p text)
       (condition-case nil
           (progn
             (ignore (json-parse-string text))
             t)
         (error nil))))

(defun clutch-result-edit--json-editor-available-p ()
  "Return non-nil when the current edit buffer can use the JSON editor."
  (and (not clutch-result-edit--special-value)
       (or (clutch-result-edit--json-p)
           (clutch-result-edit--json-text-p
            (string-trim
             (buffer-substring-no-properties (point-min) (point-max)))))))

(defun clutch-result-edit--metadata-tags ()
  "Return short metadata tags for the current edit buffer."
  (clutch-result--field-metadata-tags clutch-result-edit--column-def
                                      clutch-result-edit--column-detail))

(defun clutch-result-edit--set-special-value (value)
  "Set special edit VALUE to nil, `null', or `default'.
For a non-nil VALUE, clear the buffer and display a visual placeholder that is
not part of the buffer text."
  (when (overlayp clutch-result-edit--special-placeholder-overlay)
    (delete-overlay clutch-result-edit--special-placeholder-overlay))
  (setq-local clutch-result-edit--special-placeholder-overlay nil
              clutch-result-edit--special-value value)
  (when value
    (erase-buffer)
    (let* ((placeholder
            (pcase value
              ('null clutch--null-cell-display-text)
              ('default (clutch--cell-placeholder-value
                         clutch--cell-default-placeholder))
              (_ (error "Unknown special edit value: %S" value))))
           (ov (make-overlay (point-min) (point-min) nil t nil)))
      (overlay-put ov 'after-string
                   (propertize placeholder 'face 'clutch-null-face))
      (setq-local clutch-result-edit--special-placeholder-overlay ov))
    (goto-char (point-min))))

(defun clutch-result-edit--state-for-value (value &optional text)
  "Return comparison state for staged VALUE and optional editable TEXT."
  (cond
   ((eq value clutch--cell-default-placeholder) '(default . ""))
   ((null value) '(null . ""))
   (t (cons nil (or text value)))))

(defun clutch-result-edit--current-state ()
  "Return the current edit buffer's comparable value state."
  (cons clutch-result-edit--special-value
        (string-trim-right
         (buffer-substring-no-properties (point-min) (point-max)))))

(defun clutch-result-edit--null-available-p ()
  "Return non-nil when the current column accepts database NULL."
  (plist-get clutch-result-edit--column-detail :nullable))

(defun clutch-result-edit--validate-special-value (value)
  "Validate special edit VALUE against current column capabilities."
  (pcase value
    ('null
     (unless (clutch-result-edit--null-available-p)
       (user-error "Column %s does not allow NULL"
                   clutch-result-edit--column-name)))
    ('default
     (unless (plist-get clutch-result-edit--column-detail :default)
       (user-error "Column %s has no default"
                   clutch-result-edit--column-name))
     (unless clutch-result-edit--default-supported-p
       (user-error "This database does not support DEFAULT in UPDATE assignments")))))

(defun clutch-result-edit--refresh-target-row (ridx)
  "Refresh rendered result row RIDX when the row is currently rendered."
  (when (and (integerp ridx)
             (vectorp clutch--row-start-positions)
             (<= 0 ridx)
             (< ridx (length clutch--row-start-positions)))
    (clutch--replace-row-at-index ridx)))

(defun clutch-result-edit--clear-active-target ()
  "Clear this edit buffer's active-cell marker from its result buffer."
  (let ((result-buf clutch-result--edit-result-buffer)
        (cell clutch-result-edit--target-cell))
    (when (and cell (buffer-live-p result-buf))
      (with-current-buffer result-buf
        (when (equal clutch--active-edit-cell cell)
          (setq-local clutch--active-edit-cell nil)
          (clutch-result-edit--refresh-target-row (car cell))))))
  (setq-local clutch-result-edit--target-cell nil))

(defun clutch-result-edit--restore-result-position
    (result-buf cell &optional return-buf viewport)
  "Restore point in RESULT-BUF to CELL and return to RETURN-BUF.
VIEWPORT, when non-nil, restores the result window start and hscroll."
  (when (and (buffer-live-p result-buf) cell)
    (pcase-let ((`(,ridx . ,cidx) cell))
      (if-let* ((win (and (or (not (buffer-live-p return-buf))
                              (eq return-buf result-buf))
                          (get-buffer-window result-buf t))))
          (with-selected-window win
            (clutch--goto-cell ridx cidx)
            (when viewport
              (when-let* ((start (plist-get viewport :window-start))
                          ((<= (point-min) start))
                          ((<= start (point-max))))
                (set-window-start win start))
              (set-window-hscroll win (plist-get viewport :hscroll))))
        (with-current-buffer result-buf
          (clutch--goto-cell ridx cidx)))))
  (when (and (buffer-live-p return-buf)
             (not (eq return-buf result-buf)))
    (if-let* ((win (get-buffer-window return-buf t)))
        (select-window win)
      (pop-to-buffer return-buf))))

(defun clutch-result--refresh-record (rows &optional record field)
  "Redraw the Record for this result when its row is among ROWS.
Use RECORD when the command started there.  FIELD restores point after
closing a cell editor; otherwise the Record keeps its current field."
  (when-let* ((record (or record (get-buffer "*clutch-record*")))
              ((buffer-live-p record))
              ((eq (current-buffer) (buffer-local-value 'clutch-record--result-buffer record)))
              ((memq (buffer-local-value 'clutch-record--row record) rows)))
    (with-current-buffer record
      (revert-buffer t t)
      (when field
        (goto-char (point-min))
        (when-let* ((match (text-property-search-forward 'clutch-col-idx field #'eq)))
          (goto-char (prop-match-beginning match)))))))

(defun clutch-result-edit--header-line ()
  "Build the edit-buffer header line."
  (let* ((tags (clutch-result-edit--metadata-tags))
         (title (concat " Edit " clutch-result-edit--target-label
                        (when tags
                          (format " [%s]" (string-join tags " ")))))
         (affordances nil))
    (when (clutch-result-edit--field-candidates)
      (push '("M-TAB" "Complete") affordances))
    (when (clutch-result-edit--temporal-p)
      (push '("C-c ." "Set current time") affordances))
    (when (clutch-result-edit--json-editor-available-p)
      (push '("C-c '" "Edit JSON") affordances))
    (concat title
            (clutch--status-separator)
            (clutch--key-hints
             (append '(("C-c C-c" "Stage") ("C-c C-k" "Cancel"))
                     (nreverse affordances)
                     (when (clutch-result-edit--null-available-p)
                       '(("C-c C-n" "Set NULL")))
                     (when (and clutch-result-edit--default-supported-p
                                (plist-get clutch-result-edit--column-detail
                                           :default))
                       '(("C-c C-d" "Set DEFAULT"))))))))

(defun clutch-result-edit--refresh-header-line ()
  "Refresh the edit-buffer header line, including any validation token."
  (setq-local
   header-line-format
   (concat
    (clutch-result-edit--header-line)
    (if clutch-result-edit--error-message
        (propertize
         (format "  [%s]"
                 (clutch-result-insert--short-error-message
                  clutch-result-edit--error-message))
         'face 'clutch-insert-inline-error-face)
      ""))))

(defun clutch-result-edit--cancel-validation-timer ()
  "Cancel any pending edit-buffer validation timer."
  (when (timerp clutch-result-edit--validation-timer)
    (cancel-timer clutch-result-edit--validation-timer))
  (setq-local clutch-result-edit--validation-timer nil))

(defun clutch-result-edit--current-validation-message ()
  "Return a validation message for the current edit buffer, or nil."
  (condition-case err
      (if clutch-result-edit--special-value
          (clutch-result-edit--validate-special-value
           clutch-result-edit--special-value)
        (clutch-result--field-validation-message
         clutch-result-edit--column-name
         (string-trim-right (buffer-string))
         clutch-result-edit--column-def
         clutch-result-edit--column-detail))
    (user-error (error-message-string err))))

(defun clutch-result-edit--validate-live ()
  "Run local validation for the current edit buffer and refresh UI."
  (setq-local clutch-result-edit--error-message
              (clutch-result-edit--current-validation-message))
  (clutch-result-edit--refresh-header-line))

(defun clutch-result-edit--run-idle-validation (buffer)
  "Validate edit BUFFER after an idle delay."
  (when (buffer-live-p buffer)
    (with-current-buffer buffer
      (setq-local clutch-result-edit--validation-timer nil)
      (clutch-result-edit--validate-live))))

(defun clutch-result-edit--schedule-validation ()
  "Validate the current edit buffer after a short idle delay.
All field types use the same delay so feedback timing is consistent."
  (clutch-result-edit--cancel-validation-timer)
  (setq-local clutch-result-edit--validation-timer
              (run-with-idle-timer
               clutch-insert-validation-idle-delay nil
               #'clutch-result-edit--run-idle-validation
               (current-buffer))))

(defun clutch-result-edit--after-change (_beg _end _len)
  "Schedule local validation after any edit-buffer change."
  (when (and clutch-result-edit--special-value
             (> (buffer-size) 0))
    (clutch-result-edit--set-special-value nil))
  (clutch-result-edit--schedule-validation))

;;;###autoload
(defun clutch-result-edit-complete-field ()
  "Complete the current edit buffer when the column has candidates."
  (interactive)
  (let ((handled (completion-at-point)))
    (unless handled
      (let* ((candidates (or (clutch-result-edit--field-candidates)
                             (user-error "No completion candidates for %s"
                                         clutch-result-edit--column-name)))
             (current (buffer-substring-no-properties (point-min) (point-max)))
             (choice (completing-read (format "%s: " clutch-result-edit--column-name)
                                      candidates nil t current nil current)))
        (erase-buffer)
        (insert choice)))))

;;;###autoload
(defun clutch-result-edit-set-current-time ()
  "Replace the current edit buffer contents with a current time value."
  (interactive)
  (let ((value (or (clutch-result-insert--current-time-value
                    (plist-get clutch-result-edit--column-def :type-category))
                   (user-error "Column %s is not a date/time field"
                               clutch-result-edit--column-name))))
    (erase-buffer)
    (insert value)
    (goto-char (point-max))))

(defun clutch-result-edit-set-null ()
  "Set the current edit buffer to database NULL."
  (interactive)
  (clutch-result-edit--validate-special-value 'null)
  (clutch-result-edit--set-special-value 'null)
  (clutch-result-edit--validate-live)
  (message "Cell set to NULL"))

;;;###autoload
(defun clutch-result-edit-set-default ()
  "Set the current edit buffer to the column's database DEFAULT."
  (interactive)
  (clutch-result-edit--validate-special-value 'default)
  (clutch-result-edit--set-special-value 'default)
  (clutch-result-edit--validate-live)
  (message "Cell set to DEFAULT"))

;;;###autoload
(defun clutch-result-edit-json-field (&optional whole-edit-p)
  "Open a dedicated JSON editor for the current edit buffer.
When WHOLE-EDIT-P is non-nil, saving or canceling the JSON editor also saves or
cancels the parent edit buffer."
  (interactive)
  (unless (clutch-result-edit--json-editor-available-p)
    (user-error "Column %s is not JSON and current text is not a JSON object or array"
                clutch-result-edit--column-name))
  (let* ((parent-buf (current-buffer))
         (field-name clutch-result-edit--column-name)
         (parent-text (buffer-substring-no-properties (point-min) (point-max)))
         (initial-text (clutch-result--json-normalize-string
                        (string-trim parent-text)
                        field-name))
         (buf-name (format "*clutch-edit-json: %s*" clutch-result-edit--column-name)))
    (let ((buf (clutch--open-json-sub-editor
                buf-name initial-text field-name
                #'clutch-result-edit-json-finish
                #'clutch-result-edit-json-cancel)))
      (with-current-buffer buf
        (setq-local clutch-result-edit-json--parent-buffer parent-buf
                    clutch-result-edit-json--field-name field-name
                    clutch-result-edit-json--whole-edit-p whole-edit-p))
      buf)))

(defun clutch--finish-json-sub-editor (parent missing-message updater
                                              &optional success-message)
  "Close the current JSON sub-editor and apply UPDATER in PARENT.
Signal MISSING-MESSAGE when PARENT is dead.  UPDATER runs in PARENT.
When SUCCESS-MESSAGE is non-nil, echo it after returning to PARENT."
  (unless (buffer-live-p parent)
    (user-error "%s" missing-message))
  (quit-window 'kill)
  (with-current-buffer parent
    (funcall updater))
  (pop-to-buffer parent)
  (when success-message
    (message "%s" success-message)))

(defun clutch--cancel-json-sub-editor (parent &optional restorer)
  "Close the current JSON sub-editor and return to live PARENT.
When RESTORER is non-nil, run it in PARENT before switching back."
  (quit-window 'kill)
  (when (buffer-live-p parent)
    (with-current-buffer parent
      (when restorer
        (funcall restorer)))
    (pop-to-buffer parent)))

;;;###autoload
(defun clutch-result-edit-json-finish ()
  "Save the JSON sub-editor contents back to the parent edit buffer."
  (interactive)
  (let* ((parent clutch-result-edit-json--parent-buffer)
         (field-name clutch-result-edit-json--field-name)
         (raw (string-trim (buffer-substring-no-properties (point-min) (point-max))))
         (value (clutch-result--json-normalize-string raw field-name)))
    (if clutch-result-edit-json--whole-edit-p
        (let ((editor (current-buffer)))
          (unless (buffer-live-p parent)
            (user-error "Edit buffer no longer exists"))
          (with-current-buffer parent
            (erase-buffer)
            (insert value)
            (goto-char (point-min))
            (clutch-result-edit--finish-buffer editor)))
      (clutch--finish-json-sub-editor
       parent "Edit buffer no longer exists"
       (lambda ()
         (erase-buffer)
         (insert value)
         (goto-char (point-min)))
       (format "Updated JSON for %s" field-name)))))

;;;###autoload
(defun clutch-result-edit-json-cancel ()
  "Cancel JSON sub-editing and return to the parent edit buffer."
  (interactive)
  (let ((parent clutch-result-edit-json--parent-buffer)
        (whole-edit-p clutch-result-edit-json--whole-edit-p))
    (if whole-edit-p
        (progn
          (quit-window 'kill)
          (when (buffer-live-p parent)
            (with-current-buffer parent
              (clutch-result-edit--close-buffer t))))
      (clutch--cancel-json-sub-editor parent))))

(defun clutch-result--edit-pending-insert (ridx)
  "Re-open staged insert at result row RIDX in the insert buffer."
  (let* ((display-rows (clutch--result-display-rows))
         (nrows (length display-rows))
         (iidx (- ridx nrows)))
    (unless (< iidx (length clutch--pending-inserts))
      (user-error "No staged insert at this row"))
    (let ((table (or (clutch--result-source-key)
                     (user-error "Cannot detect source table")))
          (fields (nth iidx clutch--pending-inserts)))
      (clutch-result-insert--open-buffer table (current-buffer) fields t))))

(defun clutch-record--editable-cell-at-point ()
  "Return (ROW FIELD VALUE DRAFT-COLUMN) for the current Record field.
FIELD keeps the editor on the selected alias.  DRAFT-COLUMN identifies
the staged edit that supplied VALUE, or FIELD for a new edit."
  (let ((pos (line-beginning-position)))
    (pcase-let ((`(,_ ,field ,value) (or (clutch--cell-at pos)
                                         (user-error "No field at point"))))
      (list (clutch-record--resolve-row-index) field value
            (get-text-property pos 'clutch-draft-column)))))

(defun clutch-result-edit--draft-at (row column &optional source-columns)
  "Find the staged entry for ROW and COLUMN.
In Record, SOURCE-COLUMNS supplies the names used to display shared drafts."
  (when clutch--pending-edits
    (when-let* ((owner (if source-columns
                           (car (nth column (clutch-result--field-edits row (funcall source-columns))))
                         column)))
      (assoc (cons (clutch-db-row-identity-values row clutch--row-identity) owner)
             clutch--pending-edits))))

(defun clutch-result-edit--open-cell (cell return-buffer &optional source-columns)
  "Open an edit buffer for CELL using the current result buffer state.
RETURN-BUFFER is the buffer that invoked the edit command.  A Record cell
also names the column owning its displayed draft.  SOURCE-COLUMNS resolves
the Record projection when checking that draft at save time."
  (cl-destructuring-bind (ridx cidx val &optional (draft-column cidx)) cell
    (if (>= ridx (length (clutch--result-display-rows)))
        (clutch-result--edit-pending-insert ridx)
      (let* ((op "edit cell")
             (table (clutch--result-source-table-or-user-error op))
             (_ (clutch-result--row-identity-or-user-error table op))
             (display-row (nth ridx (clutch--result-display-rows)))
             (opened-draft (clutch-result-edit--draft-at display-row draft-column))
             (original (nth draft-column display-row))
             (col-name (nth cidx clutch--result-columns))
             (col-def (nth cidx clutch--result-column-defs))
             (detail
              (or (clutch-result--writable-source-detail
                   (clutch--result-source-key) cidx op)
                  (user-error
                   "Cannot %s: source column %s is missing from table metadata"
                   op (clutch-result--writable-source-column cidx op))))
             (default-supported-p
              (clutch-backend-update-default-p
               (clutch-db-backend-key clutch-connection)))
             (source-column (plist-get detail :name))
             (target-label (string-replace
                            "%" "%%" ; Literal identifiers in a header-line format.
                            (concat (clutch--table-key-label (clutch--result-source-key))
                                    "." source-column)))
             (original-state
              (clutch-result-edit--state-for-value
               original
               (unless (or (null original)
                           (eq original clutch--cell-default-placeholder))
                 (string-trim-right
                  (clutch-result--editable-field-string
                   original col-def detail)))))
             (result-buf (current-buffer))
             (target-cell (cons ridx cidx))
             (viewport (when-let* ((win (get-buffer-window result-buf t)))
                         (list :window-start (window-start win)
                               :hscroll (window-hscroll win))))
             (edit-buf
              (if (plist-get detail :read-only)
                  (user-error "Cannot %s: source column %s is generated" op source-column)
                (generate-new-buffer (format "*clutch-edit: [%d].%s*" ridx col-name)))))
        (with-current-buffer edit-buf
          (clutch--result-edit-mode 1)
          (setq-local clutch-result-edit--column-name col-name
                      clutch-result-edit--target-label target-label
                      clutch-result-edit--column-def col-def
                      clutch-result-edit--column-detail detail
                      clutch-result-edit--blob-encoding
                      (and (stringp original)
                           (> (length original) 0)
                           (get-text-property
                            0 'clutch-jdbc-blob-encoding original))
                      clutch-result-edit--default-supported-p
                      default-supported-p
                      clutch-result-edit--target-cell target-cell
                      clutch-result--edit-result-buffer result-buf
                      clutch-result-edit--return-buffer return-buffer
                      clutch-result-edit--result-viewport viewport
                      clutch-result-edit--initial-value-state nil
                      completion-at-point-functions
                      '(clutch-result-edit-completion-at-point))
          (cond
           ((eq val clutch--cell-default-placeholder)
            (clutch-result-edit--set-special-value 'default))
           ((null val)
            (clutch-result-edit--set-special-value 'null))
           (t
            (clutch-result-edit--set-special-value nil)
            (insert (clutch-result--editable-field-string val col-def detail))))
          (setq-local clutch-result-edit--initial-value-state
                      (clutch-result-edit--current-state))
          (goto-char (point-min))
          (clutch-result-edit--refresh-header-line)
          (setq-local clutch-result--edit-callback
                      (lambda (new-value)
                        (unless (buffer-live-p result-buf)
                          (user-error "Result buffer no longer exists"))
                        (with-current-buffer result-buf
                          (clutch-result--apply-edit
                           ridx draft-column new-value display-row original-state
                           (lambda ()
                             (eq opened-draft (clutch-result-edit--draft-at
                                               display-row cidx source-columns)))))))
          (with-current-buffer result-buf
            (setq-local clutch--active-edit-cell target-cell)
            (clutch-result-edit--refresh-target-row ridx)))
        (if (with-current-buffer edit-buf
              (clutch-result-edit--json-editor-available-p))
            (with-current-buffer edit-buf
              (clutch-result-edit-json-field t))
          (pop-to-buffer edit-buf))))))

;;;###autoload
(defun clutch-result-edit-finish ()
  "Stage the edit and return to the result buffer.
Use \\<clutch-result-mode-map>\\[clutch-result-submit] in the result buffer to submit all staged edits."
  (interactive)
  (clutch-result-edit--finish-buffer))

(defun clutch-result-edit--finish-buffer (&optional json-editor)
  "Stage the current edit buffer and return to the result buffer.
When saving from JSON-EDITOR, close both editors after staging succeeds."
  (let* ((new-state (clutch-result-edit--current-state))
         (new-value
          (pcase (car new-state)
            ('null nil)
            ('default clutch--cell-default-placeholder)
            (_ (cdr new-state))))
         (changed (not (equal new-state clutch-result-edit--initial-value-state)))
         (cb clutch-result--edit-callback)
         (return-buf clutch-result-edit--return-buffer)
         (result-buf clutch-result--edit-result-buffer)
         (target-cell clutch-result-edit--target-cell))
    (when (and clutch-result-edit--blob-encoding
               (stringp new-value)
               (> (length new-value) 0))
      (setq new-value (copy-sequence new-value))
      (put-text-property 0 (length new-value)
                         'clutch-jdbc-blob-encoding
                         clutch-result-edit--blob-encoding
                         new-value))
    (clutch-result-edit--cancel-validation-timer)
    (if clutch-result-edit--special-value
        (clutch-result-edit--validate-special-value
         clutch-result-edit--special-value)
      (clutch-result--validate-field-value
       clutch-result-edit--column-name
       new-value
       clutch-result-edit--column-def
       clutch-result-edit--column-detail))
    (setq-local clutch-result-edit--error-message nil)
    (when (and cb changed)
      (funcall cb new-value))
    (when json-editor
      (with-current-buffer json-editor (quit-window 'kill)))
    (clutch-result-edit--close-buffer json-editor)
    ;; `quit-window' restores its saved point, so refresh the Record afterward.
    (when (and changed target-cell (buffer-live-p result-buf))
      (with-current-buffer result-buf
        (let ((record (unless (eq return-buf result-buf) return-buf)))
          (clutch-result--refresh-record
           (list (nth (car target-cell) (clutch--result-display-rows)))
           record (and record (cdr target-cell))))))))

;;;###autoload
(defun clutch-result-edit-cancel ()
  "Cancel the edit and return to the result buffer."
  (interactive)
  (clutch-result-edit--close-buffer))

(defun clutch-result-edit--close-buffer (&optional kill-buffer-directly)
  "Clear edit state and close the current edit buffer.
Shared tail for both `clutch-result-edit--finish-buffer' and cancelling the
edit.  When KILL-BUFFER-DIRECTLY is non-nil, kill the current buffer without
relying on the selected window."
  (let ((result-buf clutch-result--edit-result-buffer)
        (return-buf clutch-result-edit--return-buffer)
        (target-cell clutch-result-edit--target-cell)
        (viewport clutch-result-edit--result-viewport))
    (clutch-result-edit--cancel-validation-timer)
    (clutch-result-edit--clear-active-target)
    (if kill-buffer-directly
        (kill-buffer (current-buffer))
      (quit-window 'kill))
    (clutch-result-edit--restore-result-position result-buf target-cell
                                                 return-buf
                                                 viewport)))

(defun clutch-result--apply-edit (ridx cidx new-value original-row original-state
                                      &optional draft-current-p)
  "Record edit for row RIDX, column CIDX with NEW-VALUE.
ORIGINAL-ROW and ORIGINAL-STATE are the row and cell state at editor entry.
DRAFT-CURRENT-P checks that the editor still owns the draft it opened.
Refresh the affected row and footer in place when possible."
  (clutch--refuse-while-running clutch-connection)
  (clutch-result--refuse-if-moved)
  (let* ((table (clutch--result-source-table-or-user-error "Stage UPDATE"))
         (row-identity (clutch-result--row-identity-or-user-error table "Stage UPDATE"))
         (display-rows (clutch--result-display-rows))
         (row (or (nth ridx display-rows)
                  (user-error "Edited row no longer exists; reopen the edit buffer")))
         (identity-vec (clutch-db-row-identity-values row row-identity))
         (key (cons identity-vec cidx))
         (slot (cl-member key clutch--pending-edits :key #'car :test #'equal))
         (new-state (clutch-result-edit--state-for-value new-value)))
    ;; A new result can have the same values at this position for another
    ;; table or projection.  Its rows belong to a different snapshot.
    (unless (eq row original-row)
      (user-error "Edited row changed; reopen the edit buffer"))
    (when (and draft-current-p (not (funcall draft-current-p)))
      (user-error "The field's draft changed; reopen the edit buffer"))
    ;; Each replacement has its own identity, including an edit back to the same value.
    (cond ((equal new-state original-state)
           (setq clutch--pending-edits (delq (car slot) clutch--pending-edits)))
          (slot (setcar slot (cons key new-value)))
          (t (push (cons key new-value) clutch--pending-edits))))
  (clutch--replace-row-at-index ridx)
  (clutch--refresh-footer-line)
  (force-mode-line-update)
  (if clutch--pending-edits
      (message "%s staged edit%s — C-c C-c to submit"
               (clutch--message-count (length clutch--pending-edits))
               (if (= (length clutch--pending-edits) 1) "" "s"))
    (message "Edit reverted to original")))

;;;; Submit staged changes

(defun clutch-result--row-identity-or-user-error (table op)
  "Return row identity metadata for TABLE, or signal `user-error' for OP."
  (or clutch--row-identity
      (when (eq clutch--row-identity-status 'error)
        (user-error "Cannot %s: row identity metadata failed for table %s: %s"
                    op table
                    (clutch--debug-workflow-message
                     (or clutch--row-identity-error-message
                         "unknown error"))))
      (when (clutch-db-sql-reads-table-history-p
             clutch--last-query
             (clutch-db-connection-sql-dialect clutch-connection))
        (user-error "Cannot %s: the query reads table %s as of another time, so a row may be a past version"
                    op table))
      (user-error "Cannot %s: no primary, unique, or row locator identity available for table %s"
                  op table)))

(defun clutch-result--ensure-where-guard (statements op-name)
  "Ensure every statement in STATEMENTS has a top-level WHERE for OP-NAME."
  (dolist (stmt statements)
    (unless (clutch-db-sql-find-top-level-clause
             (clutch-db-sql-normalize stmt) "WHERE")
      (user-error "%s blocked: statement without WHERE: %s"
                  op-name
                  (truncate-string-to-width (string-trim stmt) 120 nil nil "…")))))

(defun clutch-result--column-backend-type (table col-name &optional cidx)
  "Return backend type metadata for COL-NAME in TABLE, or nil.
TABLE is a metadata key from `clutch--table-key'."
  (or (when (integerp cidx)
        (plist-get (nth cidx clutch--result-column-defs) :backend-type))
      (when (integerp cidx)
        (plist-get (nth cidx clutch--result-column-details) :backend-type))
      (when-let* ((details (and table
                                clutch-connection
                                (clutch-db-backend-key clutch-connection)
                                (clutch--ensure-column-details
                                 clutch-connection table)))
                  (detail (cl-find col-name details
                                   :key (lambda (item)
                                          (plist-get item :name))
                                   :test #'string=)))
        (plist-get detail :backend-type))))

(defun clutch-result--typed-param-for-column (table col-name value &optional cidx)
  "Return VALUE tagged with backend type metadata for TABLE.COL-NAME.
TABLE is a metadata key from `clutch--table-key'."
  (clutch-db-typed-param
   (clutch-db-require-complete-value value)
   (clutch-result--column-backend-type table col-name cidx)))

(defun clutch-result--row-identity-param-types (row-identity)
  "Return backend type metadata aligned with ROW-IDENTITY values."
  (let* ((table (clutch--table-key (plist-get row-identity :table)
                                   (plist-get row-identity :source-schema)
                                   (plist-get row-identity :source-catalog)))
         (columns (plist-get row-identity :columns))
         (indices (plist-get row-identity :indices))
         (source-indices (plist-get row-identity :source-indices)))
    (cl-loop for idx in indices
             for col in (or columns (make-list (length indices) nil))
             for source-idx in (or source-indices
                                   (make-list (length indices) nil))
             collect
             (or (plist-get (nth idx clutch--result-column-defs)
                            :backend-type)
                 (and col
                      (clutch-result--column-backend-type
                       table col (or source-idx idx)))))))

(defun clutch--pk-where-parts (conn pk-names pk-values param-types)
  "Return `(PARTS . PARAMS)' for PK-NAMES with PK-VALUES using CONN.
NULL primary-key values stay literal as `IS NULL' and are not added to
the parameter list."
  (let (parts params)
    (cl-mapc
     (lambda (col val type)
       (let ((column-sql (clutch-db-escape-identifier conn col)))
         (if (null val)
             (push (format "%s IS NULL" column-sql) parts)
           (push (format "%s = ?" column-sql) parts)
           (push (clutch-db-typed-param val type) params))))
     pk-names pk-values param-types)
    (cons (nreverse parts) (nreverse params))))

(defun clutch-result--render-statements (statements)
  "Return preview SQL strings for mutation STATEMENTS."
  (mapcar (lambda (statement)
            (pcase-let ((`(,sql . ,params) statement))
              (clutch-db-substitute-params
               sql params
               (lambda (param)
                 (clutch-db-value-to-literal
                  clutch-connection param #'clutch--format-value))
               (clutch-db-connection-sql-dialect clutch-connection))))
          statements))

(defun clutch--row-identity-where-parts (conn row-identity values)
  "Return `(PARTS . PARAMS)' for ROW-IDENTITY using VALUES on CONN."
  (let ((param-types (clutch-result--row-identity-param-types row-identity))
        (param-values (append values nil)))
    (if-let* ((where-sql (plist-get row-identity :where-sql)))
        (cons (list where-sql)
              (cl-loop for value in param-values
                       for type-tail = param-types then (cdr type-tail)
                       collect (clutch-db-typed-param value (car type-tail))))
      (clutch--pk-where-parts
       conn
       (plist-get row-identity :columns)
       param-values
       param-types))))

(defun clutch-result--update-source-columns (table col-indices op &optional details)
  "Return the source columns of TABLE to update for COL-INDICES.
TABLE is a metadata key from `clutch--table-key'.  Each element is
\(CIDX NAME . BACKEND-TYPE), with NAME as the table spells it.
Use DETAILS if already loaded.  Signal a `user-error' for OP when a column
is not a writable source column."
  (let ((details (or details (clutch-result--source-column-details table op col-indices)))
        columns invalid)
    (dolist (cidx col-indices)
      (let ((detail (clutch-result--writable-source-detail table cidx op details)))
        (if (and detail (not (plist-get detail :read-only)))
            (let ((name (plist-get detail :name)))
              (push (cons cidx (cons name (clutch-result--column-backend-type
                                           table name cidx)))
                    columns))
          (push (nth cidx clutch--result-columns) invalid))))
    (when invalid
      (user-error "Cannot %s: selected columns are not writable source columns: %s"
                  op (string-join (nreverse invalid) ", ")))
    (nreverse columns)))

(defun clutch-result--source-edits (table identity edits source-name &optional for-display)
  "Group EDITS to row IDENTITY of TABLE by the source name of each field.
SOURCE-NAME maps a result index to its source column, or nil to skip it.
Return (NAME INDEX . VALUE) entries.  Conflicting aliases are omitted
FOR-DISPLAY so each can show its own draft; an action reports the conflict."
  (let ((groups (make-hash-table :test #'equal)) names)
    (dolist (edit edits)
      (when-let* ((name (funcall source-name (car edit))))
        (unless (gethash name groups) (push name names))
        (push edit (gethash name groups))))
    (cl-loop for name in (nreverse names)
             for (first . others) = (nreverse (gethash name groups))
             for conflict = (seq-find (lambda (other)
                                        (not (equal-including-properties
                                              (cdr first) (cdr other))))
                                      others)
             when (and conflict (not for-display))
             do (user-error "Conflicting values for %s.%s in row %S (columns %s and %s)"
                            table name identity
                            (nth (car first) clutch--result-columns)
                            (nth (car conflict) clutch--result-columns))
             unless conflict collect (cons name first))))

(defun clutch-result--row-edits (identity)
  "Return the staged (INDEX . VALUE) edits for IDENTITY."
  (cl-loop for ((id . idx) . val) in clutch--pending-edits
           when (equal id identity) collect (cons idx val)))

(defun clutch-result--field-edits (row columns &optional required)
  "Return staged edits in result order for ROW, shared by aliases.
COLUMNS lists the source names in result order.
REQUIRED lists the source names used by an action as alist keys.  Edits
to those columns must agree.  For display, aliases keep conflicting drafts."
  (when-let* (clutch--pending-edits clutch--row-identity
              (id (clutch-db-row-identity-values row clutch--row-identity))
              (edits (clutch-result--row-edits id)))
    (let* ((names (or required (mapcar #'list columns)))
           (shared (clutch-result--source-edits
                    (clutch--result-source-key) id edits
                    (lambda (idx)
                      (car (clutch-db-assoc-column clutch-connection (nth idx columns) names)))
                    (not required))))
      (cl-loop for name in columns for idx from 0
               collect (or (assq idx edits)
                           (cdr (clutch-db-assoc-column clutch-connection name shared)))))))

(defun clutch-result--build-update-stmt
    (table identity-vec edits row-identity columns)
  "Build an UPDATE statement spec for TABLE.
IDENTITY-VEC is the row identity vector, EDITS is a list of
\(cidx . value), and ROW-IDENTITY describes the WHERE predicate.
COLUMNS, from `clutch-result--update-source-columns', gives the source
column of each cidx.  Aliases of one source column must agree."
  (let* ((conn clutch-connection)
         (where-spec (clutch--row-identity-where-parts conn row-identity identity-vec))
         (unique (clutch-result--source-edits
                  table identity-vec edits (lambda (idx) (car (alist-get idx columns)))))
         set-parts set-params)
    (pcase-dolist (`(,name ,idx . ,value) unique)
      (let ((column (clutch-db-escape-identifier conn name)))
        (if (eq value clutch--cell-default-placeholder)
            (push (format "%s = DEFAULT" column) set-parts)
          (push (format "%s = ?" column) set-parts)
          (push (clutch-db-typed-param
                 (clutch-db-require-complete-value value) (cdr (alist-get idx columns)))
                set-params))))
    (cons (format "UPDATE %s SET %s WHERE %s"
                  (or (plist-get row-identity :source-token)
                      (clutch-db-escape-identifier conn table))
                  (mapconcat #'identity (nreverse set-parts) ", ")
                  (mapconcat #'identity (car where-spec) " AND "))
          (append (nreverse set-params) (cdr where-spec)))))

(defun clutch-result--build-update-statements ()
  "Build UPDATE statement specs from staged edits."
  (let* ((table (clutch--result-source-table-or-user-error "Build UPDATE"))
         (row-identity (clutch-result--row-identity-or-user-error table "Build UPDATE"))
         (columns (clutch-result--update-source-columns
                   (clutch--result-source-key)
                   (delete-dups (mapcar #'cdar clutch--pending-edits))
                   "build UPDATE"))
         (by-identity (make-hash-table :test 'equal))
         statements)
    (pcase-dolist (`((,identity-vec . ,cidx) . ,val) clutch--pending-edits)
      (push (cons cidx val) (gethash identity-vec by-identity)))
    (maphash
     (lambda (identity-vec edits)
       (push (clutch-result--build-update-stmt
              table identity-vec edits row-identity columns)
             statements))
     by-identity)
    statements))

(defun clutch-result--build-pending-insert-statements ()
  "Build INSERT statement specs for staged new rows."
  (let ((table (or (clutch--result-source-key)
                   (user-error "Cannot detect source table"))))
    (mapcar (lambda (fields)
              (clutch-result-insert--build-sql clutch-connection table fields))
            clutch--pending-inserts)))

(defun clutch-result--build-pending-delete-statements ()
  "Build DELETE statement specs from staged deletes."
  (let* ((table (clutch--result-source-table-or-user-error "Build DELETE"))
         (row-identity (clutch-result--row-identity-or-user-error
                        table "Build DELETE")))
    (mapcar (lambda (identity-vec)
              (clutch-result--build-delete-stmt-for-identity
               table identity-vec row-identity))
            clutch--pending-deletes)))

(defun clutch-result--pending-sql-statements ()
  "Return the staged SQL statements that would run on submit."
  (unless (or clutch--pending-inserts clutch--pending-edits clutch--pending-deletes)
    (user-error "No staged SQL"))
  (clutch-result--require-connection)
  (clutch-result--render-statements
   (append
    (when clutch--pending-inserts
      (clutch-result--build-pending-insert-statements))
    (when clutch--pending-edits
      (clutch-result--build-update-statements))
    (when clutch--pending-deletes
      (clutch-result--build-pending-delete-statements)))))

(defun clutch-result--pending-sql-content (&optional stmts)
  "Return STMTS as a trailing-newline-terminated staged SQL batch string.
When STMTS is nil, build statements from the current staged state."
  (let ((stmts (or stmts (clutch-result--pending-sql-statements))))
    (concat (mapconcat (lambda (s) (concat s ";")) stmts "\n") "\n")))

;;;###autoload
(defun clutch-result-copy-pending-sql ()
  "Copy the staged SQL batch to the kill ring."
  (interactive)
  (let ((stmts (clutch-result--pending-sql-statements)))
    (kill-new (clutch-result--pending-sql-content stmts))
    (message "Copied %s staged %s statement%s"
             (clutch--message-count (length stmts))
             (clutch--message-keyword "SQL")
             (if (= (length stmts) 1) "" "s"))))

;;;###autoload
(defun clutch-result-save-pending-sql ()
  "Save the staged SQL batch to a file."
  (interactive)
  (let* ((stmts (clutch-result--pending-sql-statements))
         (sql (clutch-result--pending-sql-content stmts))
         (path (read-file-name "Save staged SQL to file: " nil nil nil "staged.sql")))
    (with-temp-buffer
      (insert sql)
      (write-region (point-min) (point-max) path nil 'silent))
    (message "Saved %s staged %s statement%s to %s"
             (clutch--message-count (length stmts))
             (clutch--message-keyword "SQL")
             (if (= (length stmts) 1) "" "s")
             (clutch--message-path path))))

(defun clutch-result--submit-mutation-batch
    (insert-statements update-statements delete-statements)
  "Submit INSERT-STATEMENTS, UPDATE-STATEMENTS, and DELETE-STATEMENTS.
The backend supplies an atomic transaction or savepoint boundary according to
the current mode.  Return `submitted' in Manual mode and `committed' in Auto
mode."
  (cl-labels
      ((execute-one
        (statement &optional require-single-row)
        (pcase-let ((`(,sql . ,params) statement))
          (let ((result (clutch--run-db-query
                         clutch-connection sql params t)))
            (when-let* ((affected
                         (and require-single-row
                              (clutch-db-result-affected-rows result))))
              (unless (= affected 1)
                (user-error "Mutation matched %d rows; expected exactly 1"
                            affected)))
            result)))
       (execute-all ()
         (dolist (statement insert-statements)
           (execute-one statement))
         (dolist (statement update-statements)
           (execute-one statement t))
         (dolist (statement delete-statements)
           (execute-one statement t))))
    (let ((manual (clutch-db-manual-commit-p clutch-connection)))
      (clutch-db-call-with-atomic-batch clutch-connection #'execute-all)
      (when manual
        (clutch--set-tx-dirty clutch-connection))
      (if manual 'submitted 'committed))))

;;;###autoload
(defun clutch-result-submit ()
  "Submit all staged row mutations: INSERT, UPDATE, DELETE.
Execute INSERTs first, then UPDATEs, then DELETEs."
  (interactive)
  (unless (or clutch--pending-edits clutch--pending-deletes clutch--pending-inserts)
    (user-error "No staged changes"))
  (when (clutch--tx-uncertain-p clutch-connection)
    (user-error
     "Transaction state is uncertain; roll back or reconnect before submitting"))
  (clutch--ensure-connection)
  (clutch-result--refuse-if-moved)
  (let* ((insert-stmts (when clutch--pending-inserts
                         (clutch-result--build-pending-insert-statements)))
         (update-stmts (when clutch--pending-edits
                         (clutch-result--build-update-statements)))
         (delete-stmts (when clutch--pending-deletes
                         (clutch-result--build-pending-delete-statements)))
         (insert-preview (clutch-result--render-statements insert-stmts))
         (update-preview (clutch-result--render-statements update-stmts))
         (delete-preview (clutch-result--render-statements delete-stmts))
         (all-stmts (append insert-stmts update-stmts delete-stmts))
         (preview-stmts (append insert-preview update-preview delete-preview))
         (sql-text (mapconcat (lambda (s) (concat s ";")) preview-stmts "\n")))
    (clutch-result--ensure-where-guard delete-preview "DELETE")
    (clutch-result--ensure-where-guard update-preview "UPDATE")
    (when (yes-or-no-p (format "Submit %d statement%s?\n\n%s\n\nProceed? "
                               (length all-stmts)
                               (if (= (length all-stmts) 1) "" "s")
                               sql-text))
      (let (outcome restore-error)
        (condition-case err
            (setq outcome
                  (clutch-result--submit-mutation-batch
                   insert-stmts update-stmts delete-stmts))
          (clutch-db-session-restore-error
           (clutch--refresh-transaction-ui clutch-connection)
           (pcase (plist-get (cddr err) :outcome)
             ('committed
              (setq outcome 'committed
                    restore-error err))
             ('rolled-back
              (user-error "%s" (clutch--humanize-db-error
                                (clutch-db--error-message err))))
             (_
              (signal (car err) (cdr err)))))
          (clutch-db-batch-outcome-uncertain
           (clutch--set-tx-uncertain clutch-connection)
           (user-error
            "%s; %s before continuing"
            (clutch--humanize-db-error (clutch-db--error-message err))
            (if (clutch-db-manual-commit-supported-p clutch-connection)
                "roll back or reconnect"
              "reconnect")))
          (clutch-db-error
           (user-error "%s" (clutch--humanize-db-error
                             (clutch-db--error-message err)))))
        (setq clutch--pending-edits nil
              clutch--pending-deletes nil
              clutch--pending-inserts nil)
        (revert-buffer nil t)
        (if restore-error
            (user-error "%s" (clutch--humanize-db-error
                              (clutch-db--error-message restore-error)))
          (message "%s change%s %s"
                   (clutch--message-count (length all-stmts))
                   (if (= (length all-stmts) 1) "" "s")
                   (if (eq outcome 'submitted) "submitted" "committed")))))))

;;;; Delete rows

(defun clutch-result--build-delete-stmt-for-identity
    (table identity-vec row-identity)
  "Build a DELETE statement spec for TABLE using IDENTITY-VEC and ROW-IDENTITY."
  (let* ((conn clutch-connection)
         (where-spec (clutch--row-identity-where-parts
                      conn row-identity identity-vec)))
    (cons (format "DELETE FROM %s WHERE %s"
                  (or (plist-get row-identity :source-token)
                      (clutch-db-escape-identifier conn table))
                  (mapconcat #'identity (car where-spec) " AND "))
          (cdr where-spec))))

;;;###autoload
(defun clutch-result-delete-rows ()
  "Stage selected rows for deletion.
Use \\[clutch-result-submit] in the result buffer to submit."
  (interactive)
  (clutch-edit--require-sql-staged-mutation "Stage delete")
  (let* ((indices (or (clutch--selected-row-indices)
                      (user-error "No row at point")))
         (table (clutch--result-source-table-or-user-error "Stage DELETE"))
         (row-identity (clutch-result--row-identity-or-user-error table "Stage DELETE"))
         (display-rows (clutch--result-display-rows)))
    (dolist (ridx indices)
      (let ((identity-vec (clutch-db-row-identity-values
                           (nth ridx display-rows)
                           row-identity)))
        (cl-pushnew identity-vec clutch--pending-deletes :test #'equal)))
    (dolist (ridx indices)
      (clutch--replace-row-at-index ridx))
    (clutch--refresh-footer-line)
    (force-mode-line-update)
    (message "%s row%s staged for deletion — C-c C-c to submit"
             (clutch--message-count (length indices))
             (if (= (length indices) 1) "" "s"))))

;;;; Insert row

(defvar clutch--result-insert-major-mode-map
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "C-c '") #'clutch-result-insert-edit-json-field)
    (define-key map (kbd "RET") #'clutch-result-insert-submit-field)
    (define-key map (kbd "<return>") #'clutch-result-insert-submit-field)
    (define-key map (kbd "TAB") #'clutch-result-insert-next-field)
    (define-key map (kbd "<backtab>") #'clutch-result-insert-prev-field)
    (define-key map (kbd "M-TAB") #'clutch-result-insert-complete-field)
    (define-key map (kbd "C-M-i") #'clutch-result-insert-complete-field)
    (define-key map (kbd "C-c .") #'clutch-result-insert-fill-current-time)
    (define-key map (kbd "C-c C-y") #'clutch-result-insert-import-delimited)
    (define-key map (kbd "C-c C-n") #'clutch-result-insert-set-null)
    (define-key map (kbd "C-c C-e") #'clutch-result-insert-set-empty)
    (define-key map (kbd "C-c C-d") #'clutch-result-insert-set-default)
    (define-key map (kbd "C-c C-c") #'clutch-result-insert-stage)
    (define-key map (kbd "C-c C-k") #'clutch-result-insert-cancel)
    map)
  "Keymap for the internal INSERT form buffer.")

(define-derived-mode clutch--result-insert-major-mode text-mode "clutch-insert"
  "Major mode for editing a new row to INSERT.
\\{clutch--result-insert-major-mode-map}"
  (setq-local truncate-lines t)
  (add-hook 'post-command-hook #'clutch-result-insert--normalize-point nil t)
  (add-hook 'after-change-functions #'clutch-result-insert--after-change nil t)
  (add-hook 'kill-buffer-hook #'clutch-result-insert--cleanup nil t))

(defvar-local clutch-result-insert--result-buffer nil
  "Reference to the parent result buffer (Insert buffer local).")

(defvar-local clutch-result-insert--table nil
  "Metadata key of the table for the INSERT (Insert buffer local).")

(defvar-local clutch-result-insert--pending-entry nil
  "Original fields of the staged insert being edited, or nil for a new insert.")

(defvar-local clutch-result-insert--fields nil
  "Canonical field state for the current insert buffer.")

(defvar-local clutch-result-insert--validation-timer nil
  "Idle validation timer for the current insert buffer.")

(defvar-local clutch-result-insert--pending-validation-fields nil
  "Names of insert fields changed since the last idle validation.")

(defvar-local clutch-result-insert--active-field-overlay nil
  "Overlay highlighting the active insert field line.")

(defvar-local clutch-result-insert--active-prefix-overlay nil
  "Overlay highlighting the active insert field prefix.")

(defvar-local clutch-result-insert--label-width 0
  "Display width reserved for insert field labels.")

(defvar-local clutch-result-insert-json--parent-buffer nil
  "Insert buffer that opened the current JSON editor.")

(defvar-local clutch-result-insert-json--field-name nil
  "Insert-field name edited by the current JSON editor.")

(defun clutch-result-insert--cancel-validation-timer ()
  "Cancel any pending insert-field validation timer."
  (when (timerp clutch-result-insert--validation-timer)
    (cancel-timer clutch-result-insert--validation-timer))
  (setq-local clutch-result-insert--validation-timer nil))

(defun clutch-result-insert--cleanup ()
  "Tear down timers and overlays owned by the current insert buffer."
  (clutch-result-insert--cancel-validation-timer)
  (when (overlayp clutch-result-insert--active-field-overlay)
    (delete-overlay clutch-result-insert--active-field-overlay))
  (when (overlayp clutch-result-insert--active-prefix-overlay)
    (delete-overlay clutch-result-insert--active-prefix-overlay))
  (setq-local clutch-result-insert--active-field-overlay nil
              clutch-result-insert--active-prefix-overlay nil)
  (dolist (field clutch-result-insert--fields)
    (when-let* ((ov (plist-get field :special-overlay)))
      (delete-overlay ov)
      (setf (plist-get field :special-overlay) nil))
    (when-let* ((ov (plist-get field :error-overlay)))
      (delete-overlay ov)
      (setf (plist-get field :error-overlay) nil
            (plist-get field :error-message) nil))))

(defun clutch-result-insert--all-column-names ()
  "Return canonical column order for the current insert buffer."
  (mapcar (lambda (field) (plist-get field :name))
          clutch-result-insert--fields))

(defun clutch-result-insert--field-state (field-name)
  "Return structured insert field state for FIELD-NAME, or nil."
  (cl-find field-name clutch-result-insert--fields
           :key (lambda (field) (plist-get field :name))
           :test #'string=))

(defun clutch-result-insert--set-field-prop (field prop value)
  "Store VALUE for PROP on structured FIELD in canonical field state."
  (setf (plist-get field prop) value)
  (when (eq prop :value)
    (setf (plist-get field :special-value) nil
          (plist-get field :provided) (not (string-empty-p value))))
  value)

(defun clutch-result-insert--refresh-field-placeholder (field)
  "Display explicit special state for FIELD without changing its text."
  (when-let* ((ov (plist-get field :special-overlay)))
    (delete-overlay ov)
    (setf (plist-get field :special-overlay) nil))
  (when-let* ((marker (plist-get field :value-marker))
              (label (pcase (plist-get field :special-value)
                       ('null "<null>")
                       ('default "<default>")
                       (_ (when (and (plist-get field :provided)
                                     (string-empty-p (plist-get field :value)))
                            "<empty string>")))))
    (let ((ov (make-overlay marker marker nil t nil)))
      (overlay-put ov 'after-string (propertize label 'face 'clutch-null-face))
      (setf (plist-get field :special-overlay) ov))))

(defun clutch-result-insert--set-special-value (value)
  "Set the current insert field to special VALUE: null, empty or default."
  (let* ((field (clutch-result-insert--current-field-or-error))
         (bounds (clutch-result-insert--field-value-bounds field)))
    (when (and (eq value 'null)
               (not (plist-get (plist-get field :detail) :nullable)))
      (user-error "Column %s does not allow NULL" (plist-get field :name)))
    (let ((inhibit-modification-hooks t))
      (delete-region (car bounds) (cdr bounds)))
    (setf (plist-get field :value) ""
          (plist-get field :provided) (not (eq value 'default))
          (plist-get field :special-value) (and (memq value '(null default)) value))
    (clutch-result-insert--clear-field-error field)
    (clutch-result-insert--refresh-field-placeholder field)))

;;;###autoload
(defun clutch-result-insert-set-null ()
  "Set the current insert field to SQL NULL."
  (interactive)
  (clutch-result-insert--set-special-value 'null))

;;;###autoload
(defun clutch-result-insert-set-empty ()
  "Set the current insert field to an explicit empty string."
  (interactive)
  (clutch-result-insert--set-special-value 'empty))

;;;###autoload
(defun clutch-result-insert-set-default ()
  "Omit the current insert field so the server supplies its default."
  (interactive)
  (clutch-result-insert--set-special-value 'default))

(defun clutch-result-insert--field-state-at-position (&optional pos)
  "Return structured insert field state at POS, or at point when POS is nil."
  (let ((pos (min (or pos (point)) (1- (point-max)))))
    (seq-find (lambda (field)
                (when-let* ((end (plist-get field :end-marker)))
                  (<= pos end)))
              clutch-result-insert--fields)))

(defun clutch-result-insert--field-value-bounds (field)
  "Return editable value bounds for structured FIELD, or nil."
  (when-let* ((beg (plist-get field :value-marker))
              (end (plist-get field :end-marker)))
    (cons (marker-position beg) (marker-position end))))

(defun clutch-result-insert--field-value (field)
  "Return the canonical value for structured FIELD."
  (plist-get field :value))

(defun clutch-result-insert--json-field-p (field)
  "Return non-nil for structured JSON FIELD values."
  (clutch-result--field-json-p (plist-get field :column-def)
                               (plist-get field :detail)))

(defun clutch-result-insert--clear-field-error (field)
  "Clear inline validation state for structured FIELD."
  (when-let* ((ov (plist-get field :error-overlay)))
    (delete-overlay ov))
  (clutch-result-insert--set-field-prop field :error-overlay nil)
  (clutch-result-insert--set-field-prop field :error-message nil))

(defun clutch-result-insert--short-error-message (message)
  "Return a compact inline summary for validation MESSAGE."
  (cond
   ((string-match-p " must be one of: " message) "invalid enum")
   ((string-match-p " expects true/false\\'" message) "invalid bool")
   ((string-match-p " expects 0/1\\'" message) "invalid bool")
   ((string-match-p " expects a numeric value\\'" message) "invalid numeric")
   ((string-match-p " expects YYYY-MM-DD\\'" message) "invalid date")
   ((string-match-p " expects HH:MM" message) "invalid time")
   ((string-match-p " expects YYYY-MM-DD HH:MM" message) "invalid datetime")
   ((string-match-p " expects valid JSON\\'" message) "invalid JSON")
   (t "invalid value")))

(defun clutch-result-insert--show-field-error (field message)
  "Show inline validation MESSAGE for structured FIELD."
  (clutch-result-insert--clear-field-error field)
  (when-let* ((bounds (clutch-result-insert--field-value-bounds field)))
    (let* ((beg (car bounds))
           (end (cdr bounds))
           (ov (make-overlay beg end nil t t))
           (hint (propertize
                  (format "  [%s]"
                          (clutch-result-insert--short-error-message message))
                  'face 'clutch-insert-inline-error-face)))
      (overlay-put ov 'face 'clutch-insert-field-error-face)
      (overlay-put ov 'after-string hint)
      (overlay-put ov 'help-echo message)
      ;; An empty value shares its display position with the placeholder.
      (when (< beg end)
        (overlay-put ov 'priority 100)
        (overlay-put ov 'evaporate t))
      (clutch-result-insert--set-field-prop field :error-overlay ov)
      (clutch-result-insert--set-field-prop field :error-message message))))

(defun clutch-result-insert--field-validation-message (field)
  "Return a validation message for structured FIELD, or nil."
  (let* ((name (plist-get field :name))
         (value (clutch-result-insert--field-value field))
         (detail (plist-get field :detail))
         (col-def (plist-get field :column-def)))
    (when (and (plist-get field :provided) (not (plist-get field :special-value)))
      (condition-case err
          (clutch-result--field-validation-message name value col-def detail)
        (user-error (error-message-string err))))))

(defun clutch-result-insert--validate-field-live (field)
  "Run local validation for structured FIELD and update inline UI."
  (if-let* ((message (clutch-result-insert--field-validation-message field)))
      (clutch-result-insert--show-field-error field message)
    (clutch-result-insert--clear-field-error field)))

(defun clutch-result-insert--run-idle-validation (buffer)
  "Validate every insert field in BUFFER changed since the last idle run."
  (when (buffer-live-p buffer)
    (with-current-buffer buffer
      (setq-local clutch-result-insert--validation-timer nil)
      (let ((field-names (reverse clutch-result-insert--pending-validation-fields)))
        (setq-local clutch-result-insert--pending-validation-fields nil)
        (dolist (field-name field-names)
          (when-let* ((field (clutch-result-insert--field-state field-name)))
            (clutch-result-insert--validate-field-live field)))))))

(defun clutch-result-insert--schedule-field-validation (field)
  "Validate structured FIELD after a short idle delay.
All field types use the same delay so feedback timing is consistent."
  (cl-pushnew (plist-get field :name)
              clutch-result-insert--pending-validation-fields
              :test #'equal)
  (clutch-result-insert--cancel-validation-timer)
  (setq-local clutch-result-insert--validation-timer
              (run-with-idle-timer
               clutch-insert-validation-idle-delay nil
               #'clutch-result-insert--run-idle-validation
               (current-buffer))))

(defun clutch-result-insert--after-change (beg _end _len)
  "Update the insert field containing the edit at BEG."
  (when-let* ((field (clutch-result-insert--field-state-at-position beg))
              (bounds (clutch-result-insert--field-value-bounds field)))
    (clutch-result-insert--set-field-prop
     field :value (buffer-substring-no-properties (car bounds) (cdr bounds)))
    (clutch-result-insert--refresh-field-placeholder field)
    (clutch-result-insert--schedule-field-validation field)))

(defun clutch-result-insert--field-label-width (col-names)
  "Return the display width needed for labeled insert fields in COL-NAMES."
  (cl-loop for col in col-names
           maximize (let* ((tags (clutch-result-insert--field-tag-list col))
                           (tag-text (if tags
                                         (format " [%s]" (string-join tags " "))
                                       "")))
                      (string-width (concat col tag-text)))))

(defun clutch-result-insert--field-label-padded (col-name)
  "Return padded insert label text for COL-NAME."
  (let* ((tags (clutch-result-insert--field-tag-list col-name))
         (tag-text (if tags
                       (format " [%s]" (string-join tags " "))
                     ""))
         (plain-width (string-width (concat col-name tag-text)))
         (gap-width (max 0 (- clutch-result-insert--label-width plain-width)))
         (name-part (clutch--string-pad
                     (propertize col-name
                                 'face 'clutch-field-name-face)
                     (+ (string-width col-name) gap-width)))
         (tag-part (when tags
                     (propertize tag-text
                                 'face 'clutch-insert-field-tag-face))))
    (concat name-part tag-part)))

(defun clutch-result--json-normalize-string (value field-name)
  "Return VALUE normalized as compact JSON for FIELD-NAME."
  (if (string-empty-p value)
      ""
    (clutch--json-serialize-text
     (condition-case nil
         (json-parse-string value)
       (json-error (user-error "Field %s expects valid JSON" field-name))))))

(defun clutch-result-insert--json-editor-mode ()
  "Select the best available major mode for JSON field editing."
  (cond
   ((clutch--json-ts-mode-available-p)
    (json-ts-mode))
   (t
    (js-mode))))

(defun clutch--open-json-sub-editor (buffer-name initial-text field-name finish-fn cancel-fn)
  "Open a shared JSON sub-editor buffer and return it.
BUFFER-NAME is the preferred name of the new draft.
INITIAL-TEXT seeds the editor contents.
FIELD-NAME is shown in the header line.
FINISH-FN and CANCEL-FN become the local save and cancel bindings."
  (let ((buf (generate-new-buffer buffer-name)))
    (with-current-buffer buf
      (insert initial-text)
      (goto-char (point-min))
      (condition-case nil
          (unless (string-empty-p initial-text)
            (json-pretty-print-buffer))
        (error nil))
      (clutch-result-insert--json-editor-mode)
      (font-lock-ensure (point-min) (point-max))
      (let ((map (copy-keymap (or (current-local-map) (make-sparse-keymap)))))
        (define-key map (kbd "C-c C-c") finish-fn)
        (define-key map (kbd "C-c C-k") cancel-fn)
        (use-local-map map))
      (setq-local header-line-format
                  (concat
                   (format " JSON field %s" field-name)
                   (clutch--status-separator)
                   (clutch--key-hints '(("C-c C-c" "Save JSON")
                                        ("C-c C-k" "Cancel"))))))
    (pop-to-buffer buf)))

(defun clutch-result-insert--current-field-or-error ()
  "Return the structured field at point or signal a user error."
  (or (clutch-result-insert--field-state-at-position)
      (user-error "Point is not on an insert field")))

(defun clutch-result-insert--adjacent-field-value-position (&optional backward)
  "Return point for the adjacent insert field value.
When BACKWARD is non-nil, move to the previous field; otherwise move to the
next field.  Returns nil when no matching field exists."
  (when-let* ((current (clutch-result-insert--field-state-at-position))
              (fields clutch-result-insert--fields)
              (idx (cl-position current fields :test #'eq))
              (next-idx (+ idx (if backward -1 1)))
              ((<= 0 next-idx))
              ((< next-idx (length fields)))
              (field (nth next-idx fields))
              (bounds (clutch-result-insert--field-value-bounds field)))
    (cdr bounds)))

(defun clutch-result-insert--current-field-name ()
  "Return the current insert field name, or nil."
  (plist-get (clutch-result-insert--field-state-at-position) :name))

(defun clutch-result-insert--current-field-value-bounds ()
  "Return value bounds of the current insert field, or nil."
  (when-let* ((field (clutch-result-insert--field-state-at-position)))
    (clutch-result-insert--field-value-bounds field)))

(defun clutch-result-insert--column-def (field-name)
  "Return the captured result column plist for FIELD-NAME."
  (plist-get (clutch-result-insert--field-state field-name) :column-def))

(defun clutch-result-insert--column-detail (field-name)
  "Return the captured detailed column plist for FIELD-NAME."
  (plist-get (clutch-result-insert--field-state field-name) :detail))

(defun clutch-result-insert--enum-candidates (type)
  "Return enum candidates parsed from SQL TYPE, or nil."
  (when (string-match-p "\\`enum(" type)
    (let ((start 0)
          vals)
      (while (string-match "'\\([^']*\\(?:''[^']*\\)*\\)'" type start)
        (push (replace-regexp-in-string "''" "'" (match-string 1 type)) vals)
        (setq start (match-end 0)))
      (nreverse vals))))

(defun clutch-result-insert--field-candidates (field-name)
  "Return completion candidates for FIELD-NAME, or nil."
  (clutch-result--field-candidates-from-detail
   (clutch-result-insert--column-detail field-name)))

(defun clutch-result-insert-completion-at-point ()
  "Return CAPF data for the current insert field, or nil."
  (when-let* ((field-name (clutch-result-insert--current-field-name))
              (candidates (clutch-result-insert--field-candidates field-name))
              (bounds (clutch-result-insert--current-field-value-bounds)))
    (let ((beg (car bounds))
          (end (cdr bounds)))
      (list beg end candidates :exclusive 'no))))

(defun clutch-result-insert--current-time-value (type-category)
  "Return a formatted current time string for TYPE-CATEGORY."
  (let ((ts (current-time)))
    (pcase type-category
      ('date (format-time-string "%F" ts))
      ('time (format-time-string "%T" ts))
      ('datetime (format-time-string "%F %T" ts))
      (_ nil))))

(defun clutch-result-insert--required-p (detail)
  "Return non-nil when DETAIL describes a non-null column with no default."
  (and (plist-member detail :nullable) (not (plist-get detail :nullable))
       (not (plist-get detail :generated)) (not (plist-get detail :default))))

(defun clutch-result-insert--field-tag-list (col-name)
  "Return display tags for insert field COL-NAME."
  (let* ((detail (clutch-result-insert--column-detail col-name))
         (col-def (clutch-result-insert--column-def col-name))
         tags)
    (when (plist-get detail :generated)
      (push "generated" tags))
    (when-let* ((default (plist-get detail :default))
                (text (format "%s" default)))
      (push (propertize (concat "default=" (car (clutch--cell-visible-prefix text 24)))
                        'help-echo text)
            tags))
    (setq tags (append (nreverse (clutch-result--field-metadata-tags col-def detail))
                       tags))
    (when (clutch-result-insert--required-p detail)
      (push "required" tags))
    (nreverse tags)))

(defun clutch-result-insert--header-line ()
  "Return the insert form header line."
  (concat
   " Insert into " (clutch--table-key-label clutch-result-insert--table)
   (clutch--status-separator)
   (clutch--key-hints
    '(("C-c C-c" "Stage") ("C-c C-k" "Cancel") ("C-h m" "Keys")))))

(defun clutch-result-insert--refresh-header-line ()
  "Refresh the insert form header line."
  (setq-local header-line-format (clutch-result-insert--header-line)))

(defun clutch-result-insert--normalize-point ()
  "Keep point out of the read-only insert field prefix."
  (when-let* ((field (clutch-result-insert--field-state-at-position))
              (bounds (clutch-result-insert--field-value-bounds field)))
    (when (> (point) (cdr bounds))
      (goto-char (cdr bounds)))
    (when (< (point) (car bounds))
      (goto-char (car bounds)))
    (let* ((line-start (save-excursion
                         (goto-char (car bounds))
                         (line-beginning-position)))
           (prefix-end (+ line-start (length (plist-get field :name))))
           (line-end (cdr bounds)))
      (unless (overlayp clutch-result-insert--active-field-overlay)
        (setq-local clutch-result-insert--active-field-overlay
                    (make-overlay line-start line-end nil t t))
        (overlay-put clutch-result-insert--active-field-overlay
                     'face 'clutch-insert-active-field-face)
        (overlay-put clutch-result-insert--active-field-overlay 'priority -1)
        (overlay-put clutch-result-insert--active-field-overlay 'evaporate t))
      (move-overlay clutch-result-insert--active-field-overlay line-start line-end)
      (unless (overlayp clutch-result-insert--active-prefix-overlay)
        (setq-local clutch-result-insert--active-prefix-overlay
                    (make-overlay line-start prefix-end nil t t))
        (overlay-put clutch-result-insert--active-prefix-overlay
                     'face 'clutch-insert-active-field-name-face)
        (overlay-put clutch-result-insert--active-prefix-overlay 'priority 101)
        (overlay-put clutch-result-insert--active-prefix-overlay 'evaporate t))
      (move-overlay clutch-result-insert--active-prefix-overlay line-start prefix-end))))

;;;###autoload
(defun clutch-result-insert-next-field ()
  "Move point to the next insert field value."
  (interactive)
  (if-let* ((pos (clutch-result-insert--adjacent-field-value-position)))
      (progn
        (goto-char pos)
        (clutch-result-insert--normalize-point))
    (user-error "No next insert field")))

;;;###autoload
(defun clutch-result-insert-prev-field ()
  "Move point to the previous insert field value."
  (interactive)
  (if-let* ((pos (clutch-result-insert--adjacent-field-value-position 'backward)))
      (progn
        (goto-char pos)
        (clutch-result-insert--normalize-point))
    (user-error "No previous insert field")))

;;;###autoload
(defun clutch-result-insert-submit-field ()
  "Accept the current field value and move to the next field."
  (interactive)
  (clutch-result-insert-next-field))

;;;###autoload
(defun clutch-result-insert-complete-field ()
  "Complete the current insert field.
First try standard `completion-at-point' so Corfu/Company can integrate.
If nothing handles the completion, fall back to `completing-read'."
  (interactive)
  (let ((handled (completion-at-point)))
    (unless handled
      (let* ((field-name (or (clutch-result-insert--current-field-name)
                             (user-error "Point is not on an insert field")))
             (candidates (or (clutch-result-insert--field-candidates field-name)
                             (user-error "No completion candidates for %s" field-name)))
             (bounds (or (clutch-result-insert--current-field-value-bounds)
                         (user-error "Cannot edit field %s" field-name)))
             (current (buffer-substring-no-properties (car bounds) (cdr bounds)))
             (choice (completing-read (format "%s: " field-name)
                                      candidates nil t current nil current)))
        (delete-region (car bounds) (cdr bounds))
        (goto-char (car bounds))
        (insert choice)))))

;;;###autoload
(defun clutch-result-insert-fill-current-time ()
  "Replace the current insert field with a current date/time value."
  (interactive)
  (let* ((field-name (or (clutch-result-insert--current-field-name)
                         (user-error "Point is not on an insert field")))
         (col-def (or (clutch-result-insert--column-def field-name)
                      (user-error "No column metadata for %s" field-name)))
         (type-category (plist-get col-def :type-category))
         (value (or (clutch-result-insert--current-time-value type-category)
                    (user-error "Field %s is not a date/time column" field-name))))
    (pcase-let ((`(,beg . ,end)
                 (or (clutch-result-insert--current-field-value-bounds)
                     (user-error "Cannot edit field %s" field-name))))
      (delete-region beg end)
      (goto-char beg)
      (insert value))))

;;;###autoload
(defun clutch-result-insert-edit-json-field ()
  "Open a dedicated editor for the JSON field at point."
  (interactive)
  (let* ((field (clutch-result-insert--current-field-or-error))
         (field-name (plist-get field :name))
         (raw (clutch-result-insert--field-value field))
         (parent-buf (current-buffer)))
    (unless (clutch-result-insert--json-field-p field)
      (user-error "Field %s is not a JSON column" field-name))
    (let ((buf (clutch--open-json-sub-editor
                (format "*clutch-insert-json: %s.%s*"
                        (clutch--table-key-name clutch-result-insert--table) field-name)
                raw field-name
                #'clutch-result-insert-json-finish #'clutch-result-insert-json-cancel)))
      (with-current-buffer buf
        (setq-local clutch-result-insert-json--parent-buffer parent-buf
                    clutch-result-insert-json--field-name field-name))
      buf)))

;;;###autoload
(defun clutch-result-insert-json-finish ()
  "Save the JSON editor contents back to the parent insert buffer."
  (interactive)
  (let* ((parent clutch-result-insert-json--parent-buffer)
         (field-name clutch-result-insert-json--field-name)
         (raw (string-trim (buffer-substring-no-properties (point-min) (point-max))))
         (value (clutch-result--json-normalize-string raw field-name)))
    (clutch--finish-json-sub-editor
     parent "Insert buffer no longer exists"
     (lambda ()
       (when-let* ((field (clutch-result-insert--field-state field-name))
                   (bounds (clutch-result-insert--field-value-bounds field)))
         (let ((inhibit-modification-hooks nil))
           (delete-region (car bounds) (cdr bounds))
           (goto-char (car bounds))
           (insert value)
           (clutch-result-insert--validate-field-live field)
           (clutch-result-insert--normalize-point)))))))

;;;###autoload
(defun clutch-result-insert-json-cancel ()
  "Cancel JSON field editing and return to the insert buffer."
  (interactive)
  (clutch--cancel-json-sub-editor
   clutch-result-insert-json--parent-buffer
   #'clutch-result-insert--normalize-point))

(defun clutch-result-insert--populate-buffer (&optional initial-field)
  "Render the insert fields and move to INITIAL-FIELD or the first field."
  (let ((label-width
         (clutch-result-insert--field-label-width
          (clutch-result-insert--all-column-names))))
    (let ((inhibit-read-only t)
          (inhibit-modification-hooks t))
      (clutch-result-insert--cleanup)
      (setq-local clutch-result-insert--label-width label-width)
      (erase-buffer)
      (dolist (field clutch-result-insert--fields)
        (let ((col (plist-get field :name))
              (prefix-start (point)))
          (insert (clutch-result-insert--field-label-padded col)
                  ": ")
          (add-text-properties prefix-start (point)
                               '(read-only t front-sticky t rear-nonsticky t))
          (let ((value (clutch-result-insert--field-value field))
                (value-marker (copy-marker (point))))
            (insert value (propertize "\n" 'read-only t 'rear-nonsticky t))
            (setf (plist-get field :value-marker) value-marker
                  (plist-get field :end-marker) (copy-marker (1- (point)) t))
            (clutch-result-insert--refresh-field-placeholder field))))))
  (clutch-result-insert--refresh-header-line)
  (goto-char (cdr (clutch-result-insert--field-value-bounds
                   (or initial-field (car clutch-result-insert--fields)))))
  (clutch-result-insert--normalize-point))

(defun clutch-result-insert--clone-copy-column-p (detail cidx)
  "Return non-nil when clone-to-insert should copy column at CIDX.
DETAIL is the column detail plist when available."
  (let ((identity-indices
         (and (eq (plist-get clutch--row-identity :kind) 'primary-key)
              (or (plist-get clutch--row-identity :source-indices)
                  (plist-get clutch--row-identity :indices)))))
    (and (not (plist-get detail :generated))
         (not (plist-get detail :primary-key))
         (not (memq cidx identity-indices)))))

(defun clutch-result-insert--form-fields (table fields clone-index)
  "Build the visible insert fields for TABLE from FIELDS or row CLONE-INDEX.
FIELDS and staged inserts use source column names.  The form keeps the
projection labels for editing and importing."
  (let* ((details (when clutch-connection
                    (clutch--ensure-column-details clutch-connection table)))
         (rows (and clone-index (clutch--result-display-rows)))
         (row (and clone-index (nth clone-index rows)))
         (staged (if (and clone-index (not row))
                     (or (nth (- clone-index (length rows)) clutch--pending-inserts)
                         (user-error "No staged insert at this row"))
                   fields))
         labels columns)
    (when details
      (clutch-result--bind-source-columns clutch--result-column-defs
                                         (clutch-result--insert-target clutch-connection table clutch--last-query)
                                         details))
    (cl-loop for idx in (clutch--visible-columns)
             for def = (nth idx clutch--result-column-defs)
             for label = (nth idx clutch--result-columns)
             for source = (plist-get def :source-column)
             for detail = (and source details (clutch-result--writable-source-detail table idx "insert" details))
             for name = (or (plist-get detail :name) source)
             when (and name (not (assoc name columns)))
             do (when (member label labels)
                  (user-error "Cannot insert: result label %s names two source columns" label))
                (push label labels)
                (let ((copy-index (and clone-index
                                       (clutch-result-insert--clone-copy-column-p detail idx)
                                       idx)))
                  (push (list name copy-index label def detail) columns)))
    (let ((edits (when-let* (row clutch--pending-edits (copied (seq-filter #'cadr columns)))
                   (clutch-result--field-edits
                    row (mapcar (lambda (def) (plist-get def :source-column))
                                clutch--result-column-defs)
                    copied))))
      (cl-loop for (name idx label def detail) in (nreverse columns)
               for cell = (cond
                           ((and clone-index (null idx)) nil)
                           (row
                            (let* ((edit (nth idx edits))
                                   (v (if edit (cdr edit) (nth idx row))))
                              (unless (eq v clutch--cell-default-placeholder)
                                (cons name (and v (clutch-result--editable-field-string
                                                  v def detail))))))
                           (t (assoc name staged)))
               collect (list :name label :source-column name :column-def def :detail detail
                             :value (or (cdr cell) "") :provided (and cell t)
                             :special-value (and cell (null (cdr cell)) 'null)
                             :special-overlay nil :value-marker nil :end-marker nil
                             :error-overlay nil :error-message nil)))))

(defun clutch-result-insert--open-buffer
    (table result-buf &optional fields reedit clone-index)
  "Open an insert buffer for TABLE backed by RESULT-BUF.
FIELDS prefill the form by source column.  REEDIT identifies FIELDS as a
staged insert to update.  CLONE-INDEX prefills from a result or staged row."
  (let* ((field-state (or (with-current-buffer result-buf
                            (clutch-result-insert--form-fields table fields clone-index))
                          (user-error "No direct source columns to insert")))
         (buf (generate-new-buffer (format "*clutch-insert: %s*"
                                           (clutch--table-key-name table)))))
    (with-current-buffer buf
      (clutch--result-insert-major-mode)
      (setq-local clutch-result-insert--result-buffer result-buf
                  clutch-result-insert--table table
                  clutch--result-resolution-context
                  (buffer-local-value 'clutch--result-resolution-context result-buf)
                  clutch-result-insert--fields field-state
                  clutch-result-insert--pending-entry (and reedit fields)
                  completion-at-point-functions
                  '(clutch-result-insert-completion-at-point))
      (clutch-result-insert--populate-buffer
       (unless (or fields reedit)
         (or (and (not clone-index)
                  (seq-find (lambda (f) (clutch-result-insert--required-p (plist-get f :detail)))
                            field-state))
             (seq-find (lambda (f) (not (plist-get (plist-get f :detail) :generated)))
                       field-state)))))
    (pop-to-buffer buf)))

(defun clutch-result-insert--ensure-live-result-context ()
  "Signal when the parent result buffer no longer matches this insert form.
Staging is also refused while a statement runs on its connection, and
once the connection moved from where the result's query ran."
  (let ((result-buf clutch-result-insert--result-buffer)
        (source-table clutch-result-insert--table)
        (context clutch--result-resolution-context))
    (unless (buffer-live-p result-buf)
      (user-error "Result buffer no longer exists"))
    (with-current-buffer result-buf
      (unless (and (equal (clutch--result-source-key) source-table)
                   (equal clutch--result-resolution-context context))
        (user-error "Result table or schema changed; switch back or reopen the insert buffer"))
      (clutch--refuse-while-running clutch-connection)
      (clutch-result--refuse-if-moved))))

;;;###autoload
(defun clutch-result-insert-row ()
  "Open an edit buffer to INSERT a new row into the current table."
  (interactive)
  (clutch-edit--require-sql-staged-mutation "Stage insert")
  (let* ((table (or (clutch--result-source-key)
                    (user-error "Cannot detect source table")))
         (result-buf (current-buffer)))
    (clutch-result-insert--open-buffer table result-buf)))

;;;###autoload
(defun clutch-clone-row-to-insert ()
  "Open a prefilled insert buffer cloned from the current result or record row."
  (interactive)
  (let* ((record-source-p (derived-mode-p 'clutch-record-mode))
         (source (cond
                  (record-source-p
                   (list clutch-record--result-buffer
                         (clutch-record--resolve-row-index)))
                  ((derived-mode-p 'clutch-result-mode)
                   (list (current-buffer)
                         (or (clutch--row-idx-at-line)
                             (user-error "No row at point"))))
                  (t
                   (user-error "Clone row is only available from result or record buffers"))))
         (result-buf (nth 0 source))
         (ridx (nth 1 source)))
    (let ((table (with-current-buffer result-buf
                   (clutch-edit--require-sql-staged-mutation "Clone row to insert")
                   (or (clutch--result-source-key)
                       (user-error "Cannot detect source table")))))
      (clutch-result-insert--open-buffer table result-buf nil nil ridx))))

(defun clutch-result-insert--read-import-text ()
  "Return import text from the active region or the current kill."
  (if (use-region-p)
      (buffer-substring-no-properties (region-beginning) (region-end))
    (current-kill 0 t)))

(defun clutch-result-insert--parse-delimited-text (text)
  "Parse delimited TEXT as TSV or CSV.
Returns a cons cell (DELIMITER . ROWS), where DELIMITER is a character and
ROWS is a list of string lists."
  (let ((delim (if (string-match-p "\t" text) ?\t ?,))
        (rows nil)
        (row nil)
        (field nil)
        (quoted nil)
        (i 0)
        (len (length text)))
    (while (< i len)
      (let ((ch (aref text i)))
        (cond
         (quoted
          (cond
           ((eq ch ?\")
            (if (and (< (1+ i) len)
                     (eq (aref text (1+ i)) ?\"))
                (progn
                  (push ?\" field)
                  (setq i (1+ i)))
              (setq quoted nil)))
           (t
            (push ch field))))
         ((eq ch ?\")
          (setq quoted t))
         ((eq ch delim)
          (push (concat (nreverse field)) row)
          (setq field nil))
         ((eq ch ?\r))
         ((eq ch ?\n)
          (push (concat (nreverse field)) row)
          (push (nreverse row) rows)
          (setq field nil
                row nil))
         (t
          (push ch field))))
      (setq i (1+ i)))
    (when quoted
      (user-error "Import text has an unterminated quoted field"))
    (push (concat (nreverse field)) row)
    (push (nreverse row) rows)
    (cons delim
          (cl-remove-if
           (lambda (cells)
             (cl-every #'string-empty-p cells))
           (nreverse rows)))))

(defun clutch-result-insert--header-row-p (row row-count)
  "Return non-nil for ROW as a column-name header among ROW-COUNT rows."
  (let ((all-cols (clutch-result-insert--all-column-names)))
    (and (> row-count 1)
         row
         (cl-every (lambda (cell) (member cell all-cols)) row)
         (= (length row)
            (length (cl-remove-duplicates row :test #'string=))))))

(defun clutch-result-insert--import-target-columns (rows)
  "Return (COLUMNS . DATA-ROWS) for imported ROWS."
  (let* ((row-count (length rows))
         (header (car rows))
         (columns (if (clutch-result-insert--header-row-p header row-count)
                      header
                    (clutch-result-insert--all-column-names)))
         (data-rows (if (clutch-result-insert--header-row-p header row-count)
                        (cdr rows)
                      rows)))
    (unless data-rows
      (user-error "Import text contains no data rows"))
    (dolist (row data-rows)
      (when (> (length row) (length columns))
        (user-error "Import row has %d values but only %d target columns"
                    (length row) (length columns))))
    (cons columns data-rows)))

(defun clutch-result-insert--fields-from-import-row (columns values)
  "Return staged insert fields mapping COLUMNS to VALUES."
  (cl-loop for col in columns
           for value in values
           unless (string-empty-p value)
           collect (cons col value)))

(defun clutch-result-insert--clear-fields ()
  "Reset all canonical insert values to empty strings."
  (dolist (field clutch-result-insert--fields)
    (setf (plist-get field :value) ""
          (plist-get field :provided) nil
          (plist-get field :special-value) nil)))

(defun clutch-result-insert--stage-imported-rows (rows)
  "Stage imported ROWS as INSERT operations in the parent result buffer."
  (clutch-result-insert--ensure-live-result-context)
  (with-current-buffer clutch-result-insert--result-buffer
    (setq clutch--pending-inserts
          (append clutch--pending-inserts rows))
    (clutch--refresh-display)))

(defun clutch-result-insert--delimiter-name (delim)
  "Return a user-facing delimiter name for DELIM."
  (if (eq delim ?\t) "TSV" "CSV"))

;;;###autoload
(defun clutch-result-insert-import-delimited (&optional text)
  "Import TSV or CSV into the current insert buffer.
Uses TEXT when non-nil.
  Otherwise reads from the active region or the current kill.
Single-row imports prefill the current form.  Multi-row imports stage inserts
immediately."
  (interactive)
  (pcase-let* ((raw (or text (clutch-result-insert--read-import-text)))
               (`(,delim . ,rows) (clutch-result-insert--parse-delimited-text raw))
               (`(,columns . ,data-rows) (clutch-result-insert--import-target-columns rows))
               (row-count (length data-rows)))
    (cond
     ((= row-count 1)
      (cl-loop for col in columns
               for value in (car data-rows)
               for field = (clutch-result-insert--field-state col)
               when field do (clutch-result-insert--set-field-prop field :value value))
      (clutch-result-insert--populate-buffer)
      (message "Imported %s row from %s into the insert form"
               (clutch--message-count 1)
               (clutch--message-keyword
                (clutch-result-insert--delimiter-name delim))))
     (clutch-result-insert--pending-entry
      (user-error "Cannot bulk import multiple rows while editing a staged insert"))
     (t
      (let ((field-rows (mapcar (lambda (row)
                                  (clutch-result-insert--fields-from-import-row
                                   columns row))
                                data-rows)))
        (when (memq nil field-rows)
          (user-error "Cannot stage an empty imported row"))
        (clutch-result-insert--stage-imported-rows
         (mapcar #'clutch-result-insert--validated-source-fields field-rows))
        (clutch-result-insert--clear-fields)
        (clutch-result-insert--populate-buffer)
        (message "%s rows staged from %s import — C-c C-c to submit%s"
                 (clutch--message-count row-count)
                 (clutch--message-keyword (clutch-result-insert--delimiter-name delim))
                 (clutch-result-insert--omission-hint field-rows)))))))

(defun clutch-result-insert--parse-fields ()
  "Parse the insert buffer into an alist of (COLUMN . VALUE).
Omit untouched blank fields; retain explicit empty strings and SQL NULL."
  (cl-loop for field in clutch-result-insert--fields
           for col = (plist-get field :name)
           for value = (clutch-result-insert--field-value field)
           when (or (plist-get field :provided)
                    (not (string-empty-p value)))
           collect (cons col (unless (eq (plist-get field :special-value) 'null)
                               value))))

(defun clutch-result-insert--validate-json (field-name value)
  "Signal `user-error' when VALUE is not valid JSON for FIELD-NAME."
  (condition-case nil
      (progn
        (ignore (json-parse-string value :object-type 'alist
                                   :array-type 'list
                                   :null-object nil))
        t)
    (error
     (user-error "Field %s expects valid JSON" field-name))))

(defun clutch-result-insert--valid-date-value-p (value)
  "Return non-nil when VALUE is a valid YYYY-MM-DD date."
  (when (string-match
         "\\`\\([0-9]\\{4\\}\\)-\\([0-9]\\{2\\}\\)-\\([0-9]\\{2\\}\\)\\'"
         value)
    (let ((year (string-to-number (match-string 1 value)))
          (month (string-to-number (match-string 2 value)))
          (day (string-to-number (match-string 3 value))))
      (condition-case nil
          (pcase-let ((`(,_sec ,_min ,_hour ,parsed-day ,parsed-month ,parsed-year . ,_)
                       (decode-time (encode-time 0 0 0 day month year))))
            (and (= parsed-year year)
                 (= parsed-month month)
                 (= parsed-day day)))
        (error nil)))))

(defun clutch-result-insert--valid-time-value-p (value)
  "Check time VALUE, including optional fractional seconds and UTC offset."
  (when (string-match
         (rx string-start (group (= 2 digit)) ":" (group (= 2 digit))
             (optional ":" (group (= 2 digit)) (optional "." (+ digit)))
             (optional (or "Z" (seq (in "+-") (or (seq (in "01") digit) (seq "2" (in "0-3")))
                                    (optional (optional ":") (in "0-5") digit))))
             string-end)
         value)
    (let ((hour (string-to-number (match-string 1 value)))
          (minute (string-to-number (match-string 2 value)))
          (second (if (match-string 3 value)
                      (string-to-number (match-string 3 value))
                    0)))
      (and (<= 0 hour 23)
           (<= 0 minute 59)
           (<= 0 second 59)))))

(defun clutch-result-insert--valid-datetime-value-p (value)
  "Check datetime VALUE with a space or ISO T separator."
  (when (string-match (rx string-start (group (+ (in "0-9-"))) (in " T")
                          (group (+ nonl)) string-end)
                      value)
    (let ((date-part (match-string 1 value))
          (time-part (match-string 2 value)))
      (and (clutch-result-insert--valid-date-value-p date-part)
           (clutch-result-insert--valid-time-value-p time-part)))))

(defun clutch-result-insert--valid-numeric-value-p (value)
  "Return non-nil for VALUE matching a numeric literal."
  (string-match-p clutch-db-number-regexp value))

(defun clutch-result--validate-field-value (field-name value col-def detail)
  "Validate VALUE for FIELD-NAME using COL-DEF and schema DETAIL."
  (when (and detail value)
    (let* ((type-category (plist-get col-def :type-category))
           (type (downcase (or (plist-get detail :type) "")))
           (enum-candidates (clutch-result-insert--enum-candidates type)))
      (cond
       (enum-candidates
        (unless (member value enum-candidates)
          (user-error "Field %s must be one of: %s"
                      field-name
                      (string-join enum-candidates ", "))))
       ((member type '("boolean" "bool"))
        (unless (member (downcase value) '("true" "false"))
          (user-error "Field %s expects true/false" field-name)))
       ((member type '("tinyint(1)" "bit(1)"))
        (unless (member value '("0" "1"))
          (user-error "Field %s expects 0/1" field-name)))
       ((and (eq type-category 'numeric)
             (not (clutch-result-insert--valid-numeric-value-p value)))
        (user-error "Field %s expects a numeric value" field-name))
       ((and (eq type-category 'date)
             (not (clutch-result-insert--valid-date-value-p value)))
        (user-error "Field %s expects YYYY-MM-DD" field-name))
       ((and (eq type-category 'time)
             (not (clutch-result-insert--valid-time-value-p value)))
        (user-error "Field %s expects HH:MM[:SS], optionally with fractional seconds and an offset" field-name))
       ((and (eq type-category 'datetime)
             (not (clutch-result-insert--valid-datetime-value-p value)))
        (user-error "Field %s expects YYYY-MM-DD HH:MM[:SS] or ISO datetime with optional fraction and offset" field-name))
       ((or (eq type-category 'json)
            (string= type "json"))
        (clutch-result-insert--validate-json field-name value))))))

(defun clutch-result-insert--validate-field (field-name value)
  "Validate VALUE for FIELD-NAME in the current insert buffer."
  (when-let* ((detail (clutch-result-insert--column-detail field-name)))
    (when (and (null value) (not (plist-get detail :nullable)))
      (user-error "Column %s does not allow NULL" field-name))
    (clutch-result--validate-field-value
     field-name value (clutch-result-insert--column-def field-name) detail)))

(defun clutch-result-insert--validated-source-fields (fields &optional show-inline-error)
  "Validate FIELDS and return values keyed by their target columns.
With SHOW-INLINE-ERROR, mark the invalid value in the current form."
  (cl-loop for (label . value) in fields
           for field = (clutch-result-insert--field-state label)
           do (condition-case err
                  (clutch-result-insert--validate-field label value)
                (user-error
                 (goto-char (plist-get field :value-marker))
                 (clutch-result-insert--normalize-point)
                 (when show-inline-error
                   (clutch-result-insert--show-field-error field (error-message-string err)))
                 (signal (car err) (cdr err))))
           collect (cons (plist-get field :source-column) value)))

(defun clutch-result-insert--omission-hint (rows)
  "Describe required form fields omitted by any of the label-keyed ROWS."
  (let ((names (cl-loop for field in clutch-result-insert--fields
                        for name = (plist-get field :name)
                        when (and (clutch-result-insert--required-p (plist-get field :detail))
                                  (seq-some (lambda (row) (not (assoc name row))) rows))
                        collect name)))
    (if names (concat " — required fields omitted: " (string-join names ", ")) "")))

(defun clutch-result--insert-target (conn key sql)
  "Return how an INSERT names the table of metadata KEY on CONN.
That is the source token of the current result's row identity, which
UPDATE and DELETE use and which a server-side filter keeps.  Without
one, it is the relation of SQL, the result's query, when that is a
simple query of the table, compared as CONN reads names; else the
table, quoted and qualified as KEY records it."
  (or (plist-get clutch--row-identity :source-token)
      (when-let* ((token (and sql
                              (clutch-db-sql-simple-source-token
                               sql (clutch-db-connection-sql-dialect conn))))
                  ((equal (clutch--table-key-name key)
                          (clutch-db--source-table-name conn token))))
        token)
      (mapconcat (lambda (part) (clutch-db-escape-identifier conn part))
                 (nreverse (delq nil (clutch--table-key-arguments key)))
                 ".")))

(defun clutch-result-insert--build-sql (conn table fields)
  "Build an INSERT statement spec for TABLE with FIELDS using CONN.
TABLE is a metadata key from `clutch--table-key'.  FIELDS is an alist of
\(column-name . value), with nil for SQL NULL.  The statement names the
table as `clutch-result--insert-target' does."
  (let ((cols (mapconcat (lambda (field)
                           (clutch-db-escape-identifier conn (car field)))
                         fields ", "))
        (placeholders (mapconcat (lambda (_field) "?") fields ", "))
        (params (mapcar (lambda (field)
                          (clutch-result--typed-param-for-column
                           table (car field) (cdr field)))
                        fields)))
    (cons (format "INSERT INTO %s (%s) VALUES (%s)"
                  (clutch-result--insert-target conn table clutch--last-query)
                  cols
                  placeholders)
          params)))

;;;###autoload
(defun clutch-result-insert-stage ()
  "Stage the new row for insertion and return to the result buffer.
Use \\[clutch-result-submit] in the result buffer to submit."
  (interactive)
  (let* ((fields (clutch-result-insert--parse-fields))
         (hint (clutch-result-insert--omission-hint (list fields)))
         (result-buf clutch-result-insert--result-buffer)
         (entry clutch-result-insert--pending-entry))
    (unless fields (user-error "No values entered"))
    (clutch-result-insert--ensure-live-result-context)
    (setq fields (clutch-result-insert--validated-source-fields fields t))
    (with-current-buffer result-buf
      (if entry
          (let ((index (or (cl-position entry clutch--pending-inserts :test #'eq)
                           (user-error "Staged insert no longer exists"))))
            (setcar (nthcdr index clutch--pending-inserts) fields)
            (clutch--replace-row-at-index (+ (length (clutch--result-display-rows)) index))
            (message "Staged insert updated — C-c C-c to submit%s" hint))
        (let ((index (length clutch--pending-inserts)))
          (setq clutch--pending-inserts (append clutch--pending-inserts (list fields)))
          (clutch--append-pending-insert-row index))
        (message "%s insertion%s staged — C-c C-c to submit%s"
                 (clutch--message-count (length clutch--pending-inserts))
                 (if (= (length clutch--pending-inserts) 1) "" "s") hint))
      (clutch--refresh-footer-line)
      (force-mode-line-update))
    (quit-window 'kill)))

;;;###autoload
(defun clutch-result-insert-cancel ()
  "Cancel the INSERT and close the edit buffer."
  (interactive)
  (quit-window 'kill))


(provide 'clutch-edit)
;;; clutch-edit.el ends here
