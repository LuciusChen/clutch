;;; clutch-result.el --- Result buffer workflows -*- lexical-binding: t; -*-

;; SPDX-License-Identifier: GPL-3.0-or-later

;;; Commentary:

;; Result buffer navigation, selection, copy/export, value viewing,
;; and record-buffer workflows for Clutch.

;;; Code:

(require 'cl-lib)
(require 'color)
(require 'clutch-backend)
(require 'clutch-connection)
(require 'clutch-diagnostics)
(require 'clutch-query)
(require 'clutch-object)
(require 'clutch-er)
(require 'clutch-schema)
(require 'clutch-sql)
(require 'clutch-ui)
(require 'clutch-edit)
(require 'clutch-viz)
(require 'json)
(require 'ring)
(require 'subr-x)
(require 'text-property-search)
(require 'transient)

;;;; Configuration

(defcustom clutch-result-window-height 0.33
  "Height of the result window as a fraction of the frame height.
A float between 0.0 and 1.0.  Only applies when creating a new result
window; an existing result window is reused at its current height."
  :type 'float
  :group 'clutch)

(defcustom clutch-cell-preview-style nil
  "Automatic preview style for the cell at point.
Nil disables automatic previews.  `child-frame' shows a non-focusable child
frame while point is on a visibly truncated result or record cell.  Unsupported
displays silently leave previews disabled; `v' remains available as the
full value viewer."
  :type '(choice (const :tag "Disabled" nil)
                 (const :tag "Child frame" child-frame))
  :group 'clutch)

(defcustom clutch-cell-preview-delay 0.25
  "Idle seconds before showing a child-frame cell preview.
Moving to another cell hides the previous preview immediately, then starts
this delay for the new cell."
  :type 'float
  :group 'clutch)

(defcustom clutch-cell-preview-max-size '(0.65 . 0.45)
  "Maximum child-frame cell preview size relative to its parent frame.
The car is the maximum width fraction and the cdr is the maximum height
fraction.  Values must be greater than zero and no greater than one."
  :type '(cons (float :tag "Width fraction")
               (float :tag "Height fraction"))
  :group 'clutch)

(defcustom clutch-agent-context-max-result-rows 20
  "Maximum number of current result rows copied for external agent context."
  :type 'natnum
  :group 'clutch)

(defcustom clutch-agent-context-max-cell-width 200
  "Maximum width of a single copied cell in external agent context."
  :type 'natnum
  :group 'clutch)

(defcustom clutch-column-width-step 2
  "Step size for widening/narrowing columns with +/-."
  :type 'natnum
  :group 'clutch)

(defcustom clutch-export-page-size 2000
  "Positive number of rows per SQL export page and formatting batch.
Used by query export and all-row result export, independently of
`clutch-result-max-rows'.  Larger pages reduce repeated query work but
use more memory and can prolong synchronous JDBC remaining-row fetches.
Explicit SQL row limits are preserved."
  :type 'natnum
  :group 'clutch)

(defcustom clutch-csv-export-default-coding-system 'utf-8-with-signature
  "Default coding system when exporting CSV or TSV files."
  :type '(choice (const :tag "UTF-8 (with BOM)" utf-8-with-signature)
                 (const :tag "UTF-8" utf-8)
                 (const :tag "GBK" gbk)
                 (coding-system :tag "Other coding system"))
  :group 'clutch)

(defcustom clutch-export-default-format 'csv
  "Default format offered by `clutch-export-query'."
  :type '(choice (const :tag "CSV" csv) (const :tag "TSV" tsv))
  :group 'clutch)

(defcustom clutch-export-null-value-text ""
  "Text written for SQL NULL in CSV/TSV copy and export.
This text is never quoted.  Choose a marker without delimiters, double
quotes or line breaks, and configure the importer to recognize it."
  :type 'string
  :group 'clutch)

(defcustom clutch-csv-delimiter ?,
  "Character that separates fields in CSV copy and export.
Fields that contain it are quoted.  Use a single ASCII character other
than a double quote or a line break, such as a semicolon for spreadsheets
that expect one."
  :type 'character
  :group 'clutch)

(defcustom clutch-export-default-directory nil
  "Default directory offered for file exports.
When nil, use the current buffer's `default-directory'."
  :type '(choice (const :tag "Current buffer directory" nil) directory)
  :group 'clutch)

(defcustom clutch-export-default-file-name nil
  "Default file name offered for CSV and TSV file exports.
When nil, use the selected format's name, export.csv or export.tsv.
The name is relative to `clutch-export-default-directory' unless absolute."
  :type '(choice (const :tag "Format default" nil) string)
  :group 'clutch)

(defvar-local clutch--base-query nil
  "The original unfiltered SQL query, used by WHERE filtering.")

(defvar-local clutch--result-query-prep nil
  "Unfiltered query preparation that produced this result's columns.")

(defvar-local clutch--aggregate-summary nil
  "Last aggregate summary plist for result footer, or nil.
Plist keys: :label, :rows, :cells, :skipped, :sum, :avg, :min, :max, :count.")
(defvar-local clutch--dml-result nil
  "Non-nil when this result buffer shows a DML result.")
(defvar-local clutch--filter-pattern nil
  "Current client-side filter string, or nil.")
(defvar-local clutch--filtered-rows nil
  "Filtered subset of `clutch--result-rows', or nil when unfiltered.")
(defvar-local clutch--order-by nil
  "Current ORDER BY state as (COL-NAME . DIRECTION) or nil.")
(defvar-local clutch--local-sort-original-rows nil
  "Current page rows in database-returned order during a local sort.")
(defvar-local clutch--local-sort-column-index nil
  "Actual result column index used by the active local sort.")
(defvar-local clutch--page-current 0
  "Current data page number (0-based).")
(defvar-local clutch--page-has-more nil
  "Non-nil when one-row lookahead found rows after the current page.")
(defvar-local clutch--page-offset nil
  "Zero-based SQL offset for the first row in the current result page.
Nil means derive the offset from `clutch--page-current'.")
(defvar-local clutch--page-total-rows nil
  "Total row count from COUNT(*), or nil if not yet queried.")
(defvar-local clutch--query-elapsed nil
  "Elapsed time in seconds for the last query execution.")
(defvar-local clutch--result-source-table nil
  "Detected source table name for the current result buffer, or nil.")
(defvar-local clutch--result-source-schema nil
  "Schema that qualifies the source table in the query, or nil.")
(defvar-local clutch--result-source-catalog nil
  "Catalog that qualifies the source table in the query, or nil.")
(defvar-local clutch--result-resolution-context nil
  "The `clutch-db-resolution-context' the result's query ran in.
It is `unknown' when it could not be read, and nil for a result that
recorded none.")
(defvar-local clutch--result-metadata-scope nil
  "Connection namespace whose table metadata belongs to this result.")
(defvar-local clutch--result-server-pageable nil
  "Non-nil when server-side page navigation is safe for this result.")
(defvar-local clutch--result-server-rewritable nil
  "Non-nil when server-side sorting and filtering are available.")
(defvar-local clutch--result-column-defs nil
  "Full column definition plists from the last result.")
(defvar-local clutch--result-columns nil
  "Column names from the last result.")
(defvar-local clutch--result-rows nil
  "Row data from the last result.")
(defvar-local clutch--result-column-details nil
  "Column detail plists aligned with `clutch--result-columns'.
Each element corresponds to the same-index column.  Nil when unavailable.")
(defvar-local clutch--active-edit-cell nil
  "Cons cell (ROW-IDX . COL-IDX) currently open in a cell edit buffer.")
(defvar-local clutch--row-identity nil
  "Row identity metadata for staging edits and deletes in the current result.")
(defvar-local clutch--row-identity-status nil
  "Row identity capability status for the current result buffer.")
(defvar-local clutch--row-identity-error-message nil
  "Row identity metadata error message for the current result buffer.")
(defvar-local clutch--sort-column nil
  "Column name currently sorted by, or nil.")
(defvar-local clutch--sort-descending nil
  "Non-nil if the current sort is descending.")
(defvar-local clutch--where-filter nil
  "Current WHERE filter string, or nil if no filter is active.")
(defvar-local clutch--refine-rect nil
  "Rectangle (ROW-INDICES . COL-INDICES) being refined, or nil.")
(defvar-local clutch--refine-excluded-rows nil
  "Row indices (0-based) excluded during refine mode.")
(defvar-local clutch--refine-excluded-cols nil
  "Column indices (0-based) excluded during refine mode.")
(defvar-local clutch--refine-overlays nil
  "Overlays created during refine mode.")
(defvar-local clutch--refine-callback nil
  "Callback called with final rect when refine is confirmed.")
(defvar-local clutch--refine-saved-mode-line nil
  "Saved `mode-line-format' to restore after refine mode exits.")

(defvar clutch--cell-preview-state nil
  "Active child-frame cell preview state, or nil.")

(defvar-local clutch--cell-preview-timer nil
  "Idle timer waiting to render the cell preview in this buffer.")

(defvar-local clutch-record--result-buffer nil
  "Reference to the parent result buffer for record display.")
(defvar-local clutch-record--row-idx nil
  "Current row index being displayed in a record buffer.")
(defvar-local clutch-record--row nil
  "The result row shown by this Record, before applying staged edits.")
(defvar-local clutch-record--expanded-fields nil
  "List of expanded long field column indices in a record buffer.")
(defvar-local clutch-record--header-base nil
  "Cached record header string, set during render.")

;;;; Result buffer lifecycle

(defun clutch--result-unbound-star ()
  "Return the mixed projection when the driver did not identify every field."
  (and-let* ((items (plist-get clutch--result-query-prep :mixed-star))
             ((cl-some (lambda (def) (not (or (plist-get def :hidden)
                                              (plist-member def :read-source))))
                       clutch--result-column-defs)))
    items))

(defun clutch--result-source-column-names (&optional unverified)
  "Return each result field's source name, using the catalog spelling if known.
Expressions have no source name.  With UNVERIFIED, return only spellings
needing a database lookup, leaving nil at other positions."
  (let* ((metadata (clutch--table-metadata clutch-connection (clutch--result-source-key)))
         (bindings (plist-get metadata :catalog-columns))
         (projection (clutch--result-unbound-star))
         (details (mapcar (lambda (col) (plist-get col :name))
                          (and (or projection unverified) (plist-get metadata :column-details))))
         (known (when unverified
                  (append (mapcar #'car (plist-get metadata :foreign-keys))
                          (plist-get metadata :columns) details)))
         (verify-mixed (and projection unverified (not (clutch-db-identifier-case clutch-connection))))
         (defs clutch--result-column-defs)
         (verified-star (if bindings (gethash 'star bindings 'missing) 'missing))
         (star-columns (if (eq verified-star 'missing) details verified-star))
         (sources
          (when-let* (projection star-columns
                      (star (memq 'star projection))
                      (start (- (length projection) (length star)))
                      (labels (cl-loop for def in defs unless (plist-get def :hidden)
                                       collect (plist-get def :name)))
                      ((= (length labels) (+ (length star-columns) (length projection) -1)))
                      ((equal star-columns (seq-subseq labels start (+ start (length star-columns))))))
            ;; Other expressions can expand too.  Match the star to its catalog
            ;; columns before assigning a source to any part of this projection.
            (clutch--expand-projection-star projection (length labels))))
         ;; Catalogs can include invisible columns that SELECT * omits.
         (need-star (and unverified projection details (not sources)
                         (eq verified-star 'missing))))
    (cl-loop for label in clutch--result-columns for def = (pop defs)
             for item = (and projection (not (plist-get def :hidden)) (pop sources))
             for source = (cond (projection (if (eq item 'star) label item))
                                ((plist-member def :source-column) (plist-get def :source-column))
                                (t label))
             collect (cond
                      ((plist-member def :read-source)
                       (unless unverified (plist-get def :read-source)))
                      ((and need-star (not (plist-get def :hidden))) 'star)
                      (unverified
                       (and (or (and verify-mixed (stringp item)) (plist-get def :unresolved-source))
                            source (not (member source known))
                            (or (not bindings) (eq (gethash source bindings 'missing) 'missing))
                            source))
                      (bindings (gethash source bindings source))
                      (t source)))))

(defun clutch--result-column-details (conn table)
  "Return cached CONN/TABLE details in result order, with nil for expressions."
  (when-let* ((details (clutch--cached-column-details conn table)))
    (let ((by-name (make-hash-table :test 'equal))
          (defs clutch--result-column-defs))
      (dolist (detail details)
        (let ((name (plist-get detail :name)))
          (push (cons name detail) (gethash (downcase name) by-name))))
      (cl-loop for name in (clutch--result-source-column-names) for def = (pop defs)
               for matches = (and name (gethash (downcase name) by-name))
               collect (or (cdr (clutch-db-assoc-column conn name matches))
                           ;; Older result definitions have only a display label.
                           (and (not (plist-member def :source-column))
                                (not (cdr matches)) (cdar matches)))))))

(defun clutch--foreign-key-column-info (conn table col-names)
  "Index CONN's cached TABLE relations by the result fields in COL-NAMES."
  (when-let* ((keys (clutch--cached-foreign-keys conn table)))
    (let ((by-column
           (cl-loop for relation in (clutch-er--relations keys nil)
                    append (cl-loop for (column . target) in (plist-get relation :pairs)
                                    collect (cons column (cons :ref-column (cons target relation)))))))
      (cl-loop for name in col-names for idx from 0
               for link = (cdr (clutch-db-assoc-column conn name by-column))
               when link collect (cons idx link)))))

(defun clutch--update-fk-info (conn table refresh)
  "Show CONN's cached foreign keys for TABLE, redrawing the grid if REFRESH."
  (let ((links (clutch--foreign-key-column-info conn table (clutch--result-source-column-names))))
    (unless (equal links clutch--fk-info)
      (setq-local clutch--fk-info links)
      (when refresh
        (clutch--refresh-display)
        (clutch-result--refresh-record (clutch--result-display-rows))))))

(cl-defun clutch--resolve-result-column-names (conn table names callback &optional sync)
  "Resolve NAMES for this result, sharing outstanding lookups for TABLE on CONN.
Skip empty and repeated names.  Call CALLBACK if this result is still current.
With SYNC, wait for an outstanding lookup or use the primary connection."
  (unless (setq names (delq nil names))
    (cl-return-from clutch--resolve-result-column-names nil))
  (let* ((buffer (current-buffer))
         (prep clutch--result-query-prep)
         (names (delete-dups
                 (if (memq 'star names)
                     (append (seq-filter #'stringp (plist-get prep :mixed-star)) '(star))
                   names)))
         (target (clutch-result--insert-target conn table clutch--last-query))
         (bindings (or (plist-get (clutch--table-metadata conn table) :catalog-columns)
                       (let ((index (make-hash-table :test 'equal)))
                         (clutch--set-table-metadata conn table :catalog-columns index)
                         index)))
         (pending (gethash :pending bindings))
         (request (cl-find-if (lambda (r) (seq-every-p (lambda (n) (member n (car r))) names))
                              pending))
         (notify (and callback
                      (lambda ()
                        (when (buffer-live-p buffer)
                          (with-current-buffer buffer
                            (when (and (eq conn clutch-connection) (eq prep clutch--result-query-prep)
                                       (clutch--result-metadata-current-p))
                              (funcall callback))))))))
    (cl-labels
        ((install (pairs)
           (dolist (pair pairs) (puthash (car pair) (cdr pair) bindings))
           (when pairs
             (run-hook-with-args 'clutch--table-metadata-updated-hook conn table 'source-columns))))
      (cond
       (request
        (when notify (push notify (cdr request)))
        (when sync
          (with-timeout (clutch-read-idle-timeout-seconds
                         (signal 'clutch-db-error '("Timed out waiting for source columns")))
            (while (and (memq request (gethash :pending bindings))
                        (eq bindings (plist-get (clutch--table-metadata conn table) :catalog-columns)))
              (unless (clutch-db-live-p conn) (signal 'clutch-db-error '("Connection closed")))
              (accept-process-output nil 0.05)))
          (unless (and (eq conn clutch-connection) (eq prep clutch--result-query-prep)
                       (eq bindings (plist-get (clutch--table-metadata conn table) :catalog-columns)))
            (user-error "The result or its source columns changed; retry the command"))
          (clutch-result--refuse-if-moved)
          (when (stringp (car request)) (signal 'clutch-db-error (list (car request)))))
        t)
       (sync
        (clutch-result--refuse-if-moved)
        (install (clutch-db-resolve-column-names conn names target))
        (when notify (funcall notify)))
       (t
        (setq request (cons names (and notify (list notify))))
        (push request (gethash :pending bindings))
        (let (started)
          (unwind-protect
              (setq started
                    (clutch-db-resolve-column-names-async
                     conn names target
                     (lambda (pairs &optional error-message)
                       (puthash :pending (delq request (gethash :pending bindings)) bindings)
                       (when (eq bindings (plist-get (clutch--table-metadata conn table) :catalog-columns))
                         (if error-message
                             (progn (setcar request error-message)
                                    (message "Could not resolve source columns: %s" error-message))
                           (install pairs)
                           (dolist (fn (cdr request)) (funcall fn)))))))
            (unless started
              (puthash :pending (delq request (gethash :pending bindings)) bindings)))))))))

(defun clutch--result-metadata-current-p ()
  "Return whether the connection's metadata still belongs to this result."
  (and (not (eq clutch--result-resolution-context 'unknown))
       (or (null clutch--result-metadata-scope)
           (equal clutch--result-metadata-scope (clutch--namespace-before clutch-connection)))))

(defun clutch--load-fk-info (&optional refresh)
  "Show known foreign keys, optionally REFRESH, and request missing spellings."
  (when-let* ((conn clutch-connection)
              ((clutch--result-metadata-current-p))
              (table (and clutch--result-columns (clutch--result-source-key))))
    (if (not (clutch--foreign-keys-cached-p conn table))
        (clutch--ensure-foreign-keys-async conn table)
      (clutch--update-fk-info conn table refresh)
      (when (clutch--cached-foreign-keys conn table)
        (if (and (clutch--result-unbound-star)
                 (not (clutch--column-details-cached-p conn table)))
            (clutch--ensure-column-details-async conn table)
          (clutch--resolve-result-column-names conn table (clutch--result-source-column-names t) nil))))))

(defun clutch--reload-result-links-on-display (_window)
  "Load invalidated links when this result is displayed again."
  (remove-hook 'window-buffer-change-functions #'clutch--reload-result-links-on-display t)
  (when (clutch-db-live-p clutch-connection)
    (clutch--load-fk-info t)))

(defun clutch--handle-table-metadata-updated (conn table kind)
  "Refresh result UI for CONN/TABLE metadata KIND.
TABLE is a metadata key, or nil when the current scope is invalidated."
  (dolist (buf (buffer-list))
    (with-current-buffer buf
      (when-let* (((derived-mode-p 'clutch-result-mode))
                  ((eq clutch-connection conn))
                  (clutch--result-columns)
                  (source (clutch--result-source-key))
                  ((or (null table) (equal source table)))
                  ((clutch--result-metadata-current-p)))
        (pcase kind
          ('invalidated
           (setq-local clutch--result-column-details nil)
           (clutch--update-fk-info conn source t)
           (let ((record (get-buffer "*clutch-record*")))
             (if (or (get-buffer-window buf t)
                     (and record
                          (eq buf (buffer-local-value 'clutch-record--result-buffer record))))
                 (clutch--load-fk-info t)
               (add-hook 'window-buffer-change-functions
                         #'clutch--reload-result-links-on-display nil t))))
          ((or 'column-details 'source-columns)
           (setq-local clutch--result-column-details (clutch--result-column-details conn table))
           (if (eq kind 'source-columns)
               (clutch--update-fk-info conn table t)
             (when (clutch--result-unbound-star) (clutch--load-fk-info t))
             (when clutch--pending-inserts (clutch--refresh-display))))
          ('foreign-keys (clutch--load-fk-info t)))))))

(add-hook 'clutch--table-metadata-updated-hook
          #'clutch--handle-table-metadata-updated)

(defun clutch-result--show-buffer (buf)
  "Display BUF in the result window slot.
Reuses the existing result window when one is visible, replacing its
buffer in place.  Creates a new window below `clutch--source-window'
when no result window exists yet."
  (let ((result-win
         (cl-find-if (lambda (w)
                       (string-prefix-p "*clutch-result:"
                                        (buffer-name (window-buffer w))))
                     (window-list nil 'no-minibuf))))
    (if result-win
        (progn
          (set-window-buffer result-win buf)
          (select-window result-win))
      (pop-to-buffer buf `(display-buffer-in-direction
                           (window . ,(or clutch--source-window
                                          (selected-window)))
                           (direction . below)
                           (window-height . ,clutch-result-window-height))))))

(defun clutch-result--buffer-name ()
  "Return the result buffer name based on current connection.
Sessions with the same label use the same base name."
  (if (clutch--connection-alive-p clutch-connection)
      (format "*clutch-result: %s*" (clutch--connection-key clutch-connection))
    "*clutch-result: results*"))

(defun clutch-result--server-pageable-p ()
  "Return non-nil when server-side page navigation is safe here."
  clutch--result-server-pageable)

(defun clutch-result--server-rewritable-p ()
  "Return non-nil when server-side sorting and filtering are available here."
  clutch--result-server-rewritable)

(defun clutch-result--server-countable-p ()
  "Return non-nil when counting this result will not replay a row lock."
  (and clutch--result-server-pageable
       (not (clutch-db-sql-locks-rows-p
             (or (clutch-result--effective-query) "")
             (clutch-db-connection-sql-dialect clutch-connection)))))

(defconst clutch-result--action-requirements
  '((sql-mutation . (:surface sql))
    (copy-insert . (:surface sql))
    (copy-update . (:surface sql))
    (export-insert . (:surface sql))
    (export-update . (:surface sql))
    (document-insert-one . (:surface document :mutation insert-one))
    (document-insert-many . (:surface document :mutation insert-many))
    (document-replace-one . (:surface document :mutation replace-one))
    (document-delete-one . (:surface document :mutation delete-one))
    (document-update-one-set . (:surface document :mutation update-one-set))
    (export-document-insert-many . (:surface document :mutation insert-many)))
  "Result action requirements keyed by logical action symbol.")

(defun clutch-result--action-requirement (action)
  "Return requirement plist for result ACTION."
  (or (alist-get action clutch-result--action-requirements)
      (error "Unknown result action: %s" action)))

(defun clutch-result--action-supported-p (action)
  "Return non-nil when result ACTION is available in the current buffer."
  (let* ((req (clutch-result--action-requirement action))
         (surface (plist-get req :surface))
         (mutation (plist-get req :mutation)))
    (pcase surface
      ('sql
       (clutch-db-sql-surface-p clutch-connection clutch--connection-params))
      ('document
       (and (clutch-db-native-document-surface-p
             clutch-connection clutch--connection-params)
            (or (null mutation)
                (clutch-db-document-mutation-supported-p
                 clutch-connection mutation))))
      (_
       (error "Unknown result action surface: %s" surface)))))

(defun clutch-result--require-action (action op)
  "Signal unless result ACTION is available for OP."
  (unless (clutch-result--action-supported-p action)
    (pcase (plist-get (clutch-result--action-requirement action) :surface)
      ('sql
       (user-error "%s is SQL-only and is not available for non-SQL results"
                   op))
      (_
       (user-error "%s is not available for this result" op)))))

(defun clutch-result--document-source-collection (op)
  "Return source collection for document OP, or signal a user error."
  (or clutch--result-source-table
      (user-error "Cannot %s: result has no source collection" op)))

(defun clutch-result--document-source-column-index ()
  "Return the hidden source-document column index, or nil."
  (cl-position-if (lambda (col)
                    (plist-get col :document-source))
                  clutch--result-column-defs))

(defun clutch-result--document-source-documents (rows op)
  "Return original backend documents from ROWS for document OP."
  (let ((idx (or (clutch-result--document-source-column-index)
                 (user-error
                  "Cannot %s: result has no source document metadata" op))))
    (cl-loop for row in rows
             collect (nth idx row))))

(defun clutch-result--effective-query (&optional prepared-sql)
  "Return the result's query under its current filter.
Use PREPARED-SQL to include the hidden identity columns for a fetch."
  (let ((base (or prepared-sql clutch--base-query clutch--last-query)))
    (if (and clutch--base-query clutch--where-filter)
        (clutch-db-apply-where clutch-connection base clutch--where-filter)
      base)))

(defun clutch-result--pending-changes-p ()
  "Return non-nil for staged row mutations in the current result buffer."
  (or clutch--pending-edits
      clutch--pending-deletes
      clutch--pending-inserts))

(defun clutch-result--pending-snapshot ()
  "Return a snapshot of staged row mutations in the current result buffer."
  (list (copy-tree clutch--pending-edits)
        (copy-tree clutch--pending-deletes)
        (copy-tree clutch--pending-inserts)))

(defun clutch-result--edit-transient-heading ()
  "Return the transient heading for result editing."
  (let ((count (+ (length clutch--pending-edits)
                  (length clutch--pending-deletes)
                  (length clutch--pending-inserts))))
    (if (zerop count)
        "Edit"
      (concat "Edit ("
              (propertize (format "%d staged" count) 'face 'warning)
              ")"))))

(defun clutch-result--confirm-discard-pending (prompt cancel-message)
  "Ask before discarding staged result mutations.
PROMPT is passed to `yes-or-no-p'.  Signal `user-error' with CANCEL-MESSAGE
when the user declines."
  (when (and (clutch-result--pending-changes-p)
             (not (yes-or-no-p prompt)))
    (user-error "%s" cancel-message)))

(defun clutch-result--confirm-kill ()
  "Confirm discarding staged mutations before killing the result buffer."
  (or (not (clutch-result--pending-changes-p))
      (yes-or-no-p "Discard staged changes and kill result buffer? ")))

(defun clutch-result--check-pending-changes ()
  "Prompt to discard staged row mutations in the current connection result buffer.
Signal `user-error' if the user declines."
  (when-let* ((result-buf (clutch--connection-view-buffer
                          clutch-connection (clutch-result--buffer-name))))
    (with-current-buffer result-buf
      (clutch-result--confirm-discard-pending
       "Discard staged changes and re-run query? " "Execution cancelled"))))

(defun clutch--preview-sql-buffer (sql product)
  "Display SQL using PRODUCT without selecting the preview window."
  (let ((buf (get-buffer-create "*clutch-preview*")))
    (with-current-buffer buf
      (let ((inhibit-read-only t))
        (unless (derived-mode-p 'sql-mode)
          (sql-mode))
        (when (and product
                   (not (and (local-variable-p 'sql-product)
                             (eq sql-product product))))
          (setq-local sql-product product)
          (sql-set-product product))
        (erase-buffer)
        (insert sql)
        (goto-char (point-min))
        (setq buffer-read-only t)))
    (display-buffer buf)))

(defun clutch-result--preview-sql ()
  "Show the SQL for the current result or its staged batch."
  (interactive)
  (clutch-result--require-connection)
  (let ((sql (if (clutch-result--pending-changes-p)
                 (string-trim-right (clutch-result--pending-sql-content))
               (clutch-result--effective-query))))
    (when (or (null sql) (string-empty-p sql))
      (user-error "No SQL to preview"))
    (clutch--preview-sql-buffer sql (or clutch--conn-sql-product sql-product))))

(defun clutch-result--clear-staged-state ()
  "Clear staged mutation state in the current result buffer."
  (setq-local clutch--pending-edits nil
              clutch--pending-deletes nil
              clutch--pending-inserts nil))

(defun clutch-result--split-page-lookahead-rows (rows page-size)
  "Return (VISIBLE-ROWS . HAS-MORE) from ROWS after PAGE-SIZE lookahead trimming."
  (let ((has-more (> (length rows) page-size)))
    (cons (if has-more
              (cl-subseq rows 0 page-size)
            rows)
          has-more)))

(cl-defun clutch-result--install-page-state
    (columns rows elapsed page-num
             &key row-identity-prep page-offset page-has-more)
  "Install buffer-local state for a rendered result page.
COLUMNS, ROWS, ELAPSED, and PAGE-NUM describe the page.  ROW-IDENTITY-PREP
describes hidden row identity columns, PAGE-OFFSET overrides the derived SQL
offset, and PAGE-HAS-MORE records one-row lookahead.  Return column names."
  (let* ((column-defs (clutch--apply-row-identity-column-metadata
                       columns row-identity-prep clutch-connection))
         (row-identity (clutch--finalize-row-identity
                        row-identity-prep column-defs))
         (prep-identity-status (plist-get row-identity-prep :identity-status))
         (row-identity-status
          (cond
           (row-identity 'available)
           ((eq prep-identity-status 'error) 'error)
           ((or (plist-get row-identity-prep :table)
                clutch--result-source-table)
            'unsupported)))
         (column-names (clutch-db-result-column-names column-defs))
         (existing-widths clutch--column-widths)
         (offset (or page-offset (* page-num clutch-result-max-rows)))
         (same-columns (and (vectorp existing-widths)
                            (equal column-names clutch--result-columns)
                            (= (length existing-widths)
                               (length column-names))))
         (same-render-shape
          (and same-columns
               (equal column-defs clutch--result-column-defs)))
         (column-widths
          (if same-columns
              existing-widths
            (clutch--compute-column-widths column-names rows column-defs))))
    (setq-local clutch--dml-result nil
                clutch--result-columns column-names
                clutch--result-column-defs column-defs
                clutch--row-identity row-identity
                clutch--row-identity-status row-identity-status
                clutch--row-identity-error-message
                (and (eq row-identity-status 'error)
                     (plist-get row-identity-prep :identity-error-message))
                clutch--result-rows rows
                clutch--page-current page-num
                clutch--page-offset offset
                clutch--page-has-more page-has-more
                clutch--query-elapsed elapsed
                clutch--filter-pattern nil
                clutch--filtered-rows nil
                clutch--column-widths column-widths
                clutch--column-pixel-widths nil
                clutch--column-pixel-metric nil
                clutch--column-pixel-logical-widths nil
                clutch--cell-render-cache nil
                clutch--cell-render-cache-signature nil
                clutch--char-pixel-width-cache
                (and same-render-shape clutch--char-pixel-width-cache)
                clutch--char-pixel-width-cache-signature
                (and same-render-shape clutch--char-pixel-width-cache-signature))
    (clutch-result--clear-staged-state)
    column-names))

(cl-defun clutch-result--init-state
    (sql columns rows elapsed
         &key row-identity-prep page-offset page-has-more
         server-pageable server-rewritable source-table source-schema
         source-catalog resolution-context)
  "Initialize buffer-local state for a fresh query result.
SQL is the original query, COLUMNS and ROWS the result data, ELAPSED the
query time.  ROW-IDENTITY-PREP describes any hidden row identity columns in
COLUMNS.  PAGE-OFFSET is the zero-based row offset for ROWS, and
PAGE-HAS-MORE records one-row lookahead.
SERVER-PAGEABLE, SERVER-REWRITABLE, and SOURCE-TABLE describe whether clutch
may treat the result as a re-executable relation source, and SOURCE-SCHEMA
and SOURCE-CATALOG qualify SOURCE-TABLE as the query does.
RESOLUTION-CONTEXT is the `clutch-db-resolution-context' SQL ran in.
Returns column names."
  (setq-local clutch--last-query sql
              clutch--base-query sql
              clutch--result-query-prep row-identity-prep
              clutch--result-source-table source-table
              clutch--result-source-schema source-schema
              clutch--result-source-catalog source-catalog
              clutch--result-resolution-context resolution-context
              clutch--result-metadata-scope (and clutch-connection (clutch--namespace-before clutch-connection))
              clutch--result-server-pageable server-pageable
              clutch--result-server-rewritable server-rewritable
              clutch--page-total-rows (and (not server-pageable)
                                           (length rows)))
  (clutch-result--install-page-state
   columns rows elapsed 0
   :row-identity-prep row-identity-prep
   :page-offset page-offset
   :page-has-more page-has-more))

(defun clutch-result--reset-view (buffer)
  "Show BUFFER from its first row and column in every window displaying it.
A result for another query must not inherit where the previous one was
scrolled to."
  (with-current-buffer buffer
    (goto-char (point-min)))
  (dolist (window (get-buffer-window-list buffer nil t))
    (set-window-point window (point-min))
    (set-window-start window (point-min))
    (set-window-hscroll window 0)))

(cl-defun clutch-result--display-select
    (connection sql result elapsed
                &key row-identity-prep server-pageable
                result-context resolution-context source-buffer)
  "Display SELECT RESULT for SQL on CONNECTION in a result buffer.
ROW-IDENTITY-PREP, SERVER-PAGEABLE, RESULT-CONTEXT, RESOLUTION-CONTEXT,
SOURCE-BUFFER, and ELAPSED are produced by the query execution layer."
  (let* ((page-size clutch-result-max-rows)
         (buf (clutch--connection-view-buffer connection (clutch-result--buffer-name) t))
         (same-query (with-current-buffer buf
                       (and (derived-mode-p 'clutch-result-mode)
                            (equal clutch--last-query sql))))
         (params clutch--connection-params)
         (product clutch--conn-sql-product)
         (analysis-sql (clutch-db-sql-normalize
                        (or (plist-get result-context :base-query) sql)))
         (raw-columns (clutch-db-result-columns result))
         (prepared-source-table (plist-get row-identity-prep :table))
         (source-table
          (or (plist-get result-context :source-table)
              (and (or (plist-get row-identity-prep :cte)
                       (clutch--row-identity-augmentable-sql-p
                        analysis-sql prepared-source-table))
                   prepared-source-table)))
         (page (if server-pageable
                   (clutch-result--split-page-lookahead-rows
                    (clutch-db-result-rows result) page-size)
                 (cons (clutch-db-result-rows result) nil)))
         (rows (car page))
         (has-more (cdr page))
         col-names)
    (with-current-buffer buf
      (clutch-result-mode)
      (clutch--bind-connection-context connection params product)
      (setq col-names
            (clutch-result--init-state
             sql raw-columns rows elapsed
             :row-identity-prep row-identity-prep
             :page-offset 0
             :page-has-more has-more
             :server-pageable server-pageable
             :server-rewritable (plist-get result-context :server-rewritable)
             :source-table source-table
             :source-schema (plist-get row-identity-prep :source-schema)
             :source-catalog (plist-get row-identity-prep :source-catalog)
             :resolution-context resolution-context))
      (when (and server-pageable (not (plist-member result-context :server-rewritable)))
        (setq-local clutch--result-server-rewritable
                    (clutch--server-rewritable-result-p
                     sql clutch--result-column-defs
                     (clutch-db-connection-sql-dialect connection))))
      ;; A server-side filter result restores the query it filters.
      (when (plist-member result-context :where-filter)
        (setq-local clutch--base-query (plist-get result-context :base-query)
                    clutch--where-filter (plist-get result-context :where-filter)))
      (if-let* ((identity-error
                 (plist-get row-identity-prep :identity-error)))
        (clutch--remember-buffer-query-error-details
         buf connection sql identity-error)
        (clutch--forget-problem-record buf connection))
      (clutch--load-fk-info))
    (when (buffer-live-p source-buffer)
      (with-current-buffer source-buffer
        (setq-local clutch--last-result-buffer buf)))
    (clutch-result--show-buffer buf)
    (unless same-query
      (clutch-result--reset-view buf))
    (when col-names
      (with-current-buffer buf
        (clutch--refresh-display)))
    (when-let* ((text (or (plist-get result-context :success-message)
                         (when (plist-get (clutch-db-connection-sql-dialect connection)
                                          :cql)
                           (car (clutch-db-result-messages result))))))
      (message "%s" text))
    buf))

(defun clutch-result--run-query (sql query on-result &optional window)
  "Run QUERY for the current result without blocking, as statements run.
SQL is the statement the user sees, which a failure reports.  ON-RESULT
gets QUERY's result and its elapsed seconds in this buffer.  WINDOW,
when non-nil, is (OFFSET . LIMIT) to stream QUERY without pagination
wrappers.  While QUERY runs, \\[clutch-cancel-query-or-quit] cancels it.
The result stays as it was unless QUERY succeeds before any cancel.  A
buffer that holds another connection by the time QUERY ends shows nothing
of it, not even its failure."
  (let ((conn clutch-connection)
        (buffer (current-buffer))
        (start (float-time))
        (activity (clutch--begin-query-activity clutch-connection))
        (dispatching t))
    (clutch--dispatch-query-activity
     activity
     (lambda ()
       (let ((handle
              (lambda (result error &optional cancelled)
                (let ((async (not dispatching)))
                  (clutch--query-activity-reply
                   activity conn
                   (lambda ()
                     (clutch--finish-query-activity
                      activity
                      (lambda ()
                        (cond
                         (error
                          (clutch--present-statement-outcome
                           sql conn (list :error error
                                          :source-buffer buffer
                                          :result-context '(:keep-result-on-error t))))
                         ((eq cancelled 'confirmed) (message "Query cancelled"))
                         (cancelled (message "Query cancelled (result unchanged)")))))
                     ;; After the activity ends, so a query that ON-RESULT starts
                     ;; counts its own time.
                     (unless (or error cancelled)
                       (with-current-buffer buffer
                         (condition-case err
                             (funcall on-result result (- (float-time) start))
                           (user-error
                            (if async
                                (message "%s" (error-message-string err))
                              (signal (car err) (cdr err)))))))))))))
         (unwind-protect
             (if window
                 (unless (clutch--stream-page-window-async
                          conn query (car window) (cdr window) nil handle)
                   (clutch--run-db-query-async conn query nil handle))
               (clutch--run-db-query-async conn query nil handle))
           (setq dispatching nil)))))))

(cl-defun clutch-result--execute-page
    (page-num &optional page-offset &key (sort nil sort-p) success-message discard-confirmed)
  "Load PAGE-NUM into the current result buffer without blocking.
PAGE-OFFSET, when non-nil, overrides PAGE-NUM for last-window pagination.
SORT, when given, is the server-side sort to load the page with, as
\(COLUMN . DESCENDING), or nil for none, and it becomes the result's sort
with the page.  SUCCESS-MESSAGE replaces the message about the rows
loaded.  When DISCARD-CONFIRMED is non-nil, skip prompting again before
discarding staged changes."
  (unless (clutch-result--server-pageable-p)
    (user-error "Server-side pagination is not available for this query result"))
  (clutch-result--require-connection)
  (let* ((effective-sql (clutch-result--effective-query))
         (row-identity-prep clutch--result-query-prep)
         (page-size clutch-result-max-rows)
         (offset (or page-offset (* page-num page-size)))
         (order-by (if sort-p
                       (and sort (cons (car sort) (if (cdr sort) "DESC" "ASC")))
                     clutch--order-by)))
    (unless effective-sql
      (user-error "Pagination not available for this query"))
    (clutch--ensure-connection)
    (clutch-result--refuse-if-moved)
    (unless discard-confirmed
      (clutch-result--confirm-discard-pending
       "Discard staged changes and change page? " "Page change cancelled"))
    (let* ((identity-sql (clutch-result--effective-query (plist-get row-identity-prep :sql)))
           (stream-window (and (not order-by)
                               (not (clutch--unique-result-labels-p clutch--result-column-defs))
                               (clutch-db-paged-sql-requires-unique-labels-p clutch-connection)
                               (cons offset (1+ page-size)))))
      (clutch-result--run-query
       effective-sql
       (if stream-window
           identity-sql
         (clutch-db-build-paged-sql
          clutch-connection identity-sql page-num (1+ page-size) order-by offset))
       (lambda (result elapsed)
         (pcase-let ((`(,rows . ,has-more)
                      (clutch-result--split-page-lookahead-rows
                       (clutch-db-result-rows result) page-size)))
           (when sort-p
             (setq clutch--sort-column (car sort)
                   clutch--sort-descending (cdr sort)
                   clutch--order-by order-by
                   clutch--local-sort-original-rows nil
                   clutch--local-sort-column-index nil))
           (clutch-result--show-page (clutch-db-result-columns result) rows elapsed
                                     page-num offset has-more success-message)))
       stream-window))))

(defun clutch-result--show-page (columns rows elapsed page-num offset has-more
                                         &optional success-message)
  "Show COLUMNS and ROWS for PAGE-NUM at OFFSET, preserving local sorting.
ELAPSED is the fetch time and HAS-MORE records the lookahead.
SUCCESS-MESSAGE overrides the row range announcement."
  (clutch-result--install-page-state
   columns rows elapsed
   page-num
   :row-identity-prep clutch--result-query-prep
   :page-offset offset
   :page-has-more has-more)
  (when (and clutch--sort-column (null clutch--order-by))
    (setq clutch--local-sort-original-rows
          (copy-sequence clutch--result-rows))
    (clutch-result--sort-local-page
     clutch--sort-column clutch--sort-descending
     clutch--local-sort-column-index))
  (clutch--refresh-display)
  (message "%s"
           (or success-message
               (format "Rows %s loaded (%s, %s row%s)"
                       (clutch--message-count
                        (format "%d-%d" (if rows (1+ offset) 0)
                                (+ offset (length rows))))
                       (clutch--message-literal
                        (clutch--format-elapsed elapsed))
                       (clutch--message-count (length rows))
                       (if (= (length rows) 1) "" "s")))))

(defun clutch-result--display-dml (result sql elapsed)
  "Render a DML RESULT (INSERT/UPDATE/DELETE) with SQL and ELAPSED time."
  (let ((inhibit-read-only t))
    (erase-buffer)
    (setq-local clutch--dml-result t)
    (insert (propertize (format "-- %s\n" (string-trim sql))
                        'face 'font-lock-comment-face))
    (dolist (message (clutch-db-result-messages result))
      (insert message "\n"))
    (insert (format "Affected rows: %s\n"
                    (or (clutch-db-result-affected-rows result) 0)))
    (when-let* ((id (clutch-db-result-last-insert-id result))
                ((> id 0)))
      (insert (format "Last insert ID: %s\n" id)))
    (when-let* ((w (clutch-db-result-warnings result))
                ((> w 0)))
      (insert (format "Warnings: %s\n" w)))
    (insert (propertize (format "\nCompleted in %s\n"
                                (clutch--format-elapsed elapsed))
                        'face 'font-lock-comment-face))
    (goto-char (point-min))))

(defun clutch-result--display-error (connection sql summary message
                                                &optional elapsed hint)
  "Render a SQL execution error for CONNECTION.
SQL is the user-visible statement, SUMMARY is the humanized message,
MESSAGE is the raw backend message, ELAPSED is the failed duration, and HINT
is an optional actionable hint."
  (let* ((buf (clutch--connection-view-buffer connection (clutch-result--buffer-name) t))
         (params clutch--connection-params)
         (product clutch--conn-sql-product)
         (summary (string-trim summary))
         (message (string-trim message))
         (hint (string-trim (or hint "")))
         (headline (cond
                    ((not (string-empty-p summary)) summary)
                    ((not (string-empty-p message)) message)
                    (t "SQL execution failed")))
         (sql (string-trim sql)))
    (with-current-buffer buf
      (clutch-result-mode)
      (clutch--bind-connection-context connection params product)
      (setq-local clutch--last-query sql)
      (let ((inhibit-read-only t))
        (erase-buffer)
        (setq-local clutch--dml-result t
                    truncate-lines nil
                    word-wrap t)
        (insert (propertize headline 'face 'clutch-error-summary-face)
                "\n")
        (unless (string-empty-p hint)
          (insert "\n"
                  (propertize "Hint: " 'face 'shadow)
                  hint
                  "\n"))
        (when elapsed
          (insert "\n"
                  (propertize "Failed in " 'face 'shadow)
                  (clutch--format-elapsed elapsed)
                  "\n"))
        (goto-char (point-min))))
    (clutch-result--show-buffer buf)
    buf))

(defun clutch-result--display (result sql elapsed)
  "Display RESULT in the result buffer.
SQL is the query text, ELAPSED the time in seconds.
If the result has columns, shows a table; otherwise shows DML summary."
  (let ((conn (clutch-db-result-connection result)))
    (if (clutch-db-result-columns result)
        (clutch-result--display-select conn sql result elapsed
                                      :source-buffer (current-buffer))
      (let ((buf (clutch--connection-view-buffer conn (clutch-result--buffer-name) t))
            (params clutch--connection-params)
            (product clutch--conn-sql-product))
        (setq-local clutch--last-result-buffer buf)
        (with-current-buffer buf
          (clutch-result-mode)
          (setq-local clutch--last-query sql)
          (clutch--bind-connection-context conn params product)
          (clutch-result--display-dml result sql elapsed))
        (clutch-result--show-buffer buf)))))

;;;; Cell navigation

(defun clutch--previous-property-run-beginning (prop)
  "Return the beginning of the previous non-nil PROP run before point."
  (let ((pos (point))
        found)
    (while (and (not found) (> pos (point-min)))
      (setq pos (previous-single-property-change pos prop nil (point-min)))
      (when (get-text-property (max (point-min) (1- pos)) prop)
        (setq found
              (previous-single-property-change (1- pos) prop nil
                                               (point-min)))))
    found))

;;;###autoload
(defun clutch-result-next-cell ()
  "Move point to the next cell (right, then wrap to next row)."
  (interactive)
  (let ((start (point)))
    (goto-char (next-single-property-change (point) 'clutch-col-idx
                                            nil (point-max)))
    (if-let* ((m (text-property-search-forward 'clutch-col-idx nil
                                               (lambda (_val cur) cur))))
        (goto-char (prop-match-beginning m))
      (goto-char start)))
  (clutch--ensure-point-visible-horizontally)
  (when (use-region-p)
    (setq deactivate-mark nil)))

;;;###autoload
(defun clutch-result-prev-cell ()
  "Move point to the previous cell (left, then wrap to prev row)."
  (interactive)
  (let ((start (point)))
    (when-let* ((beg (previous-single-property-change
                      (1+ (point)) 'clutch-col-idx nil (point-min))))
      (goto-char beg))
    (if-let* ((beg (clutch--previous-property-run-beginning 'clutch-col-idx)))
        (goto-char beg)
      (goto-char start)))
  (clutch--ensure-point-visible-horizontally)
  (when (use-region-p)
    (setq deactivate-mark nil)))

;;;###autoload
(defun clutch-result-down-cell ()
  "Move to the same column in the next row."
  (interactive)
  (when-let* ((cidx (clutch--col-idx-at-point))
              (ridx (get-text-property (point) 'clutch-row-idx))
              ((< (1+ ridx) (length clutch--row-start-positions))))
    (clutch--goto-cell (1+ ridx) cidx))
  (clutch--ensure-point-visible-horizontally)
  (when (use-region-p)
    (setq deactivate-mark nil)))

;;;###autoload
(defun clutch-result-up-cell ()
  "Move to the same column in the previous row."
  (interactive)
  (when-let* ((cidx (clutch--col-idx-at-point))
              (ridx (get-text-property (point) 'clutch-row-idx))
              ((> ridx 0)))
    (clutch--goto-cell (1- ridx) cidx))
  (clutch--ensure-point-visible-horizontally)
  (when (use-region-p)
    (setq deactivate-mark nil)))

(defun clutch-result--rows-for-display-indices (indices)
  "Return visible result rows at display INDICES."
  (let ((rows (vconcat (clutch--result-display-rows))))
    (mapcar (lambda (ridx) (and (< ridx (length rows)) (aref rows ridx)))
            indices)))

(defun clutch-result--discard-pending-at (ridx cidx &optional record)
  "Discard the change at RIDX and CIDX.  RECORD may be the invoking view."
  (let* ((display-rows (clutch--result-display-rows))
         (nrows (length display-rows)))
    (cond
     ((>= ridx nrows)
      (let ((iidx (- ridx nrows)))
        (setq clutch--pending-inserts
              (delq (nth iidx clutch--pending-inserts) clutch--pending-inserts))
        (clutch--delete-row-at-index ridx)
        (clutch--refresh-footer-line)
        (force-mode-line-update)
        (message "Staged insert discarded")))
     (t
      (let* ((row-identity clutch--row-identity)
             (row (nth ridx display-rows))
             (identity-vec (when row-identity
                             (clutch-db-row-identity-values
                              row row-identity)))
             (edit-key (and cidx identity-vec (cons identity-vec cidx)))
             (was-edit (assoc edit-key clutch--pending-edits))
             (was-delete (and identity-vec
                              (cl-find identity-vec clutch--pending-deletes
                                       :test #'equal))))
        (cond
         (was-edit
          (setq clutch--pending-edits (delq was-edit clutch--pending-edits))
          (clutch--replace-row-at-index ridx)
          (clutch--refresh-footer-line)
          (force-mode-line-update)
          (clutch-result--refresh-record (list row) record)
          (message "Staged edit discarded"))
         (was-delete
          (setq clutch--pending-deletes
                (cl-remove identity-vec clutch--pending-deletes :test #'equal))
          (clutch--replace-row-at-index ridx)
          (clutch--refresh-footer-line)
          (force-mode-line-update)
          (message "Staged deletion discarded"))
         (t
          (user-error "No staged change at point"))))))))

;;;###autoload
(defun clutch-result-edit-cell ()
  "Edit or re-edit the value at point in a dedicated buffer."
  (interactive)
  (let* ((return-buffer (current-buffer))
         (result-buffer
          (if (derived-mode-p 'clutch-record-mode)
              (or (and (buffer-live-p clutch-record--result-buffer)
                       clutch-record--result-buffer)
                  (user-error "Result buffer no longer exists"))
            (current-buffer))))
    (with-current-buffer result-buffer
      (clutch-edit--require-sql-staged-mutation "Edit / re-edit"))
    (if (eq result-buffer return-buffer)
        (clutch-result-edit--open-cell
         (or (clutch--cell-at-point) (user-error "No cell at point")) return-buffer)
      (let* ((cell (clutch-record--editable-cell-at-point))
             (opened (with-current-buffer result-buffer
                       (clutch-result-edit--open-cell cell return-buffer
                                                      #'clutch--result-source-column-names))))
        (when (and (buffer-live-p opened) (not (eq (current-buffer) opened)))
          (pop-to-buffer opened))
        opened))))

;;;###autoload
(defun clutch-result-discard-pending-at-point ()
  "Discard the staged change at point."
  (interactive)
  (if (derived-mode-p 'clutch-record-mode)
      (pcase-let ((`(,ridx ,_ ,_ ,draft-column) (clutch-record--editable-cell-at-point))
                  (record (current-buffer)))
        (with-current-buffer clutch-record--result-buffer
          (clutch-result--discard-pending-at ridx draft-column record)))
    (let ((ridx (or (clutch--row-idx-at-line)
                    (user-error "No row at point")))
          (cidx (clutch--col-idx-at-point)))
      (clutch-result--discard-pending-at ridx cidx))))

;;;; clutch-result-mode

(defun clutch-result-mouse-set-point (event)
  "Handle mouse EVENT without moving point below the rendered result."
  (interactive "e")
  (let* ((position (event-start event))
         (window (posn-window position))
         (buffer-position (posn-point position))
         (below-result-p
          (and (window-live-p window)
               (integer-or-marker-p buffer-position)
               (with-current-buffer (window-buffer window)
                 (and (= buffer-position (point-max))
                      (save-excursion
                        (goto-char buffer-position)
                        (bolp)))))))
    (cond
     (below-result-p (select-window window))
     ((memq 'down (event-modifiers event))
      (mouse-drag-region event))
     (t (mouse-set-point event)))))

(defvar clutch-result-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map special-mode-map)
    (define-key map [mouse-1] #'clutch-result-mouse-set-point)
    (define-key map [down-mouse-1] #'clutch-result-mouse-set-point)
    (define-key map (kbd "C-c '") #'clutch-result-edit-cell)
    (define-key map (kbd "C-c C-c") #'clutch-result-submit)
    (define-key map (kbd "C-g") #'clutch-cancel-query-or-quit)
    (define-key map "g" #'clutch-result-rerun)
    (define-key map "e" #'clutch-result-export)
    (define-key map "C" #'clutch-result-goto-column)
    (define-key map "{" #'clutch-result-first-column)
    (define-key map "}" #'clutch-result-last-column)
    (define-key map "n" #'clutch-result-down-cell)
    (define-key map "p" #'clutch-result-up-cell)
    (define-key map "N" #'clutch-result-next-page)
    (define-key map "P" #'clutch-result-prev-page)
    (define-key map (kbd "M->") #'clutch-result-last-page)
    (define-key map (kbd "M-<") #'clutch-result-first-page)
    (define-key map "#" #'clutch-result-count-total)
    (define-key map "A" #'clutch-result-aggregate)
    (define-key map "s" #'clutch-result-sort-by-column)
    (define-key map "R" #'clutch-result-add-relation)
    (define-key map "c" #'clutch-result-copy-dispatch)
    (define-key map "k" #'clutch-copy-context-for-agent)
    (define-key map "v" #'clutch-result-view-value)
    (define-key map "|" #'clutch-result-shell-command-on-cell)
    (define-key map "?" #'clutch-result-column-info)
    (define-key map "W" #'clutch-result-apply-filter)
    (define-key map (kbd "RET") #'clutch-result-open-record)
    (define-key map "]" #'clutch-result-scroll-right)
    (define-key map "[" #'clutch-result-scroll-left)
    (define-key map "=" #'clutch-result-widen-column)
    (define-key map "-" #'clutch-result-narrow-column)
    (define-key map "f" #'clutch-result-fullscreen-toggle)
    (define-key map (kbd "C-c ?") #'clutch-result-dispatch)
    ;; Cell navigation
    (define-key map (kbd "TAB") #'clutch-result-next-cell)
    (define-key map (kbd "<backtab>") #'clutch-result-prev-cell)
    (define-key map (kbd "M-n") #'clutch-result-down-cell)
    (define-key map (kbd "M-p") #'clutch-result-up-cell)
    ;; n/p are down/up cell (special-mode convention); M-n/M-p are aliases
    ;; Client-side filter
    (define-key map "/" #'clutch-result-filter)
    ;; Delete / Insert
    (define-key map "d" #'clutch-result-delete-rows)
    (define-key map "i" #'clutch-result-insert-row)
    (define-key map "I" #'clutch-clone-row-to-insert)
    (define-key map (kbd "C-c C-k") #'clutch-result-discard-pending-at-point)
    map)
  "Keymap for `clutch-result-mode'.")

;;;###autoload
(define-derived-mode clutch-result-mode special-mode "clutch-result"
  "Mode for displaying database query results as one scrollable table.

\\<clutch-result-mode-map>
Navigate:
  \\[clutch-result-next-cell]	Next cell (Tab)
  \\[clutch-result-prev-cell]	Previous cell (S-Tab)
  \\[clutch-result-down-cell]	Down in same column
  \\[clutch-result-up-cell]	Up in same column
  \\[clutch-result-open-record]	Open record view for row
  \\[clutch-result-goto-column]	Jump to visible column by name
  \\[clutch-result-first-column]	First visible data column
  \\[clutch-result-last-column]	Last visible data column
Pages:
  \\[clutch-result-next-page]	Next data page
  \\[clutch-result-prev-page]	Previous data page
Navigate (row):
  \\[clutch-result-down-cell]	Next row (same column)
  \\[clutch-result-up-cell]	Previous row (same column)
  \\[clutch-result-first-page]	First data page
  \\[clutch-result-last-page]	Last data page
  \\[clutch-result-count-total]	Query total row count
  \\[clutch-result-aggregate]	Aggregate current/selected column values
  \\[clutch-result-scroll-right]	Scroll right (snap to next column border)
  \\[clutch-result-scroll-left]	Scroll left (snap to previous column border)
Copy:
  \\[clutch-result-copy-dispatch]	Copy… (transient: choose format, -r refine, -h header)
  \\[clutch-result-export]	Export all rows… (transient: -h header, -f file)
Inspect:
  \\[clutch-result-view-value]	View current cell once
Edit:
  \\[clutch-result-edit-cell]	Edit / re-edit at point
  \\[clutch-result-submit]	Submit staged changes
  \\[clutch-result-apply-filter]	Apply WHERE filter
  \\[clutch-result-sort-by-column]	Cycle current column sort
  \\[clutch-result-widen-column]	Widen column
  \\[clutch-result-narrow-column]	Narrow column
  \\[clutch-result-rerun]	Re-execute the query"
  (display-line-numbers-mode -1)
  (setq truncate-lines t)
  (hl-line-mode 1)
  (setq-local scroll-step 1)
  (setq-local hscroll-step 1)
  ;; Keep the footer visually quiet without making header-line inherit the
  ;; text-scaled default face a second time.
  (let ((background (face-background 'default nil t)))
    (face-remap-add-relative 'mode-line :background background :box nil)
    (face-remap-add-relative 'mode-line-inactive
                             :background background :box nil))
  (setq-local text-scale-remap-header-line t)
  ;; A theme may draw the header line in a proportional font, but the
  ;; column header lines up with the rows only in their font.
  (face-remap-add-relative 'header-line
                           :family (face-attribute 'default :family nil t))
  (setq-local revert-buffer-function #'clutch-result--revert)
  (setq-local clutch--header-sort-function #'clutch-result--sort-by-column-index)
  (add-hook 'post-command-hook
            #'clutch--sync-result-cursor-ui nil t)
  (add-hook 'post-command-hook #'clutch--schedule-cell-preview nil t)
  (add-hook 'kill-buffer-query-functions #'clutch-result--confirm-kill nil t)
  (add-hook 'kill-buffer-hook #'clutch--result-buffer-cleanup nil t)
  (add-hook 'change-major-mode-hook #'clutch--result-buffer-cleanup nil t)
  (add-hook 'kill-buffer-hook #'clutch--cleanup-cell-preview nil t)
  (add-hook 'change-major-mode-hook #'clutch--cleanup-cell-preview nil t)
  (add-hook 'window-size-change-functions #'clutch--window-size-change))

;;;###autoload
(defun clutch-result-next-page ()
  "Go to the next data page."
  (interactive)
  (unless clutch--page-has-more
    (user-error "Already on last page"))
  (clutch-result--execute-page (1+ clutch--page-current)))

;;;###autoload
(defun clutch-result-prev-page ()
  "Go to the previous data page."
  (interactive)
  (when (<= clutch--page-current 0)
    (user-error "Already on first page"))
  (clutch-result--execute-page (1- clutch--page-current)))

;;;###autoload
(defun clutch-result-first-page ()
  "Go to the first data page."
  (interactive)
  (when (= clutch--page-current 0)
    (user-error "Already on first page"))
  (clutch-result--execute-page 0))

;;;###autoload
(defun clutch-result-last-page ()
  "Go to the last data page.
Counts the rows first when their total is not yet known."
  (interactive)
  (if clutch--page-total-rows
      (unless (clutch-result--load-last-page)
        (user-error "Already on last page"))
    (clutch-result--count-rows t)))

(defun clutch-result--load-last-page (&optional result elapsed discard-confirmed)
  "Show the last window unless it is already visible.
Use RESULT from a completed scan when available, otherwise fetch it.
ELAPSED is the duration of that scan.  When DISCARD-CONFIRMED is non-nil,
skip prompting again before discarding staged changes.  Return non-nil
on a move."
  (let* ((page-size clutch-result-max-rows)
         (last-page (max 0 (1- (ceiling clutch--page-total-rows
                                         (float page-size)))))
         (last-offset (max 0 (- clutch--page-total-rows page-size))))
    (unless (and (= clutch--page-current last-page)
                 (= (or clutch--page-offset
                        (* clutch--page-current page-size))
                    last-offset))
      (if result
          (progn
            (unless discard-confirmed
              (clutch-result--confirm-discard-pending
               "Discard staged changes and change page? " "Page change cancelled"))
            (clutch-result--show-page (clutch-db-result-columns result) (clutch-db-result-rows result)
                                      elapsed last-page last-offset nil))
        (clutch-result--execute-page last-page last-offset
                                     :discard-confirmed discard-confirmed))
      t)))

;;;###autoload
(defun clutch-result-count-total (&optional then)
  "Query the total row count for the current base query without blocking.
THEN, when non-nil, is called in this buffer once the count arrives."
  (interactive)
  (clutch-result--count-rows nil then))

(defun clutch-result--count-rows (last-page &optional then)
  "Count this result.  When LAST-PAGE is non-nil, navigate to its end.
Call THEN, when supplied, once the count is available."
  (unless (clutch-result--server-countable-p)
    (user-error (if clutch--result-server-pageable
                    "Counting this query could lock additional rows"
                  "Server-side count is not available for this query result")))
  (clutch-result--require-connection)
  (let ((base (clutch-result--effective-query))
        confirmed-pending)
    (clutch--ensure-connection)
    (clutch-result--refuse-if-moved)
    (when (and last-page
               (or clutch--page-has-more (> clutch--page-current 0))
               (clutch-result--pending-changes-p))
      (clutch-result--confirm-discard-pending
       "Discard staged changes and change page? " "Page change cancelled")
      (setq confirmed-pending (clutch-result--pending-snapshot)))
    (cl-flet ((counted (total &optional result elapsed)
                (setq-local clutch--page-total-rows total)
                (clutch--refresh-footer-line)
                (force-mode-line-update)
                (message "Total rows: %s" (clutch--message-count total))
                (when last-page
                  (unless (clutch-result--load-last-page
                           result elapsed
                           (and confirmed-pending
                                (equal confirmed-pending
                                       (clutch-result--pending-snapshot))))
                    (message "Already on last page")))
                (when then (funcall then))))
      (if (clutch--unique-result-labels-p clutch--result-column-defs)
          (let ((query (clutch-db-build-count-sql clutch-connection base)))
            (clutch-result--run-query
             query query
             (lambda (result _elapsed)
               (let ((n (caar (clutch-db-result-rows result))))
                 (counted (if (numberp n) n (string-to-number (format "%s" n))))))))
        ;; A top-level SELECT can return labels that a derived table rejects.
        (let ((total 0) (start (float-time)) columns
              (tail (and last-page (make-ring clutch-result-max-rows))))
          (clutch-result--read-query-batches
           base (clutch-result--effective-query (and tail (plist-get clutch--result-query-prep :sql)))
           clutch-result-max-rows
           (lambda (rows defs)
             (cl-incf total (length rows))
             (when tail
               (when defs (setq columns defs))
               (dolist (row rows) (ring-insert tail row))))
           (lambda (err)
             (unless err
               (counted total (and tail (make-clutch-db-result
                                         :columns columns :rows (nreverse (ring-elements tail))))
                        (- (float-time) start))))
           (and (not clutch--order-by) 'rows)))))))

;;;###autoload
(defun clutch-result-rerun ()
  "Re-execute the last query that produced this result buffer.
A server-side filter stays applied to the original query."
  (interactive)
  (clutch-result--require-connection)
  (let* ((filter (and clutch--base-query clutch--where-filter))
         (sql (or (clutch-result--effective-query)
                  (user-error "No query to re-execute"))))
    (clutch--execute sql
                     (and filter
                          (clutch-result--filter-context
                           clutch--base-query filter)))))

(defun clutch-result--revert (_ignore-auto _noconfirm)
  "Revert function for result buffer — re-executes the query."
  (clutch-result-rerun))


;;;; Sort

(defun clutch-result--numeric-sort-key (value)
  "Return an exact sortable numeric key for VALUE, or nil.
Decimal and exponent strings retain all digits; PostgreSQL infinities and NaN
follow the server's total ordering."
  (let ((text (cond
               ((stringp value) (string-trim value))
               ((numberp value) (number-to-string value)))))
    (when text
      (cond
       ((or (string= text "NaN")
            (string-match-p
             "\\`[+-]?[0-9.]+[eE][+-]?NaN\\'" text))
        (vector 3 0 0 ""))
       ((or (member text '("-Infinity" "Infinity" "+Infinity"))
            (string-match-p
             "\\`[+-]?[0-9.]+[eE][+-]?INF\\'" text))
        (vector (if (string-prefix-p "-" text) 0 2) 0 0 ""))
       ((string-match
         "\\`\\([+-]?\\)\\(?:\\([0-9]+\\)\\(?:\\.\\([0-9]*\\)\\)?\\|\\.\\([0-9]+\\)\\)\\(?:[eE]\\([+-]?[0-9]+\\)\\)?\\'"
         text)
        (let* ((negative (string= (match-string 1 text) "-"))
               (integer (or (match-string 2 text) ""))
               (fraction (or (match-string 3 text)
                             (match-string 4 text)
                             ""))
               (exponent (string-to-number (or (match-string 5 text) "0")))
               (combined (concat integer fraction))
               (leading (progn (string-match "\\`0*" combined)
                               (match-end 0))))
          (if (= leading (length combined))
              (vector 1 0 0 "")
            (vector 1 (if negative -1 1)
                    (+ (- (length integer) leading) exponent)
                    (replace-regexp-in-string
                     "0+\\'" "" (substring combined leading))))))))))

(defun clutch-result--numeric-absolute-less-p (left right)
  "Return non-nil when finite numeric key LEFT is below RIGHT in magnitude."
  (let ((left-magnitude (aref left 2))
        (right-magnitude (aref right 2))
        (left-digits (aref left 3))
        (right-digits (aref right 3)))
    (cond
     ((< left-magnitude right-magnitude) t)
     ((> left-magnitude right-magnitude) nil)
     (t (string< left-digits right-digits)))))

(defun clutch-result--numeric-key-less-p (left right)
  "Return non-nil if exact numeric key LEFT precedes RIGHT."
  (let ((left-class (aref left 0))
        (right-class (aref right 0)))
    (cond
     ((< left-class right-class) t)
     ((> left-class right-class) nil)
     ((/= left-class 1) nil)
     ((< (aref left 1) (aref right 1)) t)
     ((> (aref left 1) (aref right 1)) nil)
     ((zerop (aref left 1)) nil)
     ((< (aref left 1) 0)
      (clutch-result--numeric-absolute-less-p right left))
     (t (clutch-result--numeric-absolute-less-p left right)))))

(defun clutch-result--client-filter-rows (rows input)
  "Return ROWS whose visible values contain INPUT."
  (let ((pattern (regexp-quote (downcase input)))
        (col-indices (clutch--visible-columns)))
    (cl-loop for row in rows
             for values = (vconcat row)
             when (cl-some
                   (lambda (cidx)
                     (when (< cidx (length values))
                       (when-let* ((val (aref values cidx)))
                         (string-match-p
                          pattern
                          (downcase (clutch--format-value val))))))
                   col-indices)
             collect row)))

(defun clutch-result--sort-local-page (col-name descending &optional col-index)
  "Sort the current page locally by COL-NAME.
When DESCENDING is non-nil, sort in descending order.  COL-INDEX identifies
the selected column when result labels are not unique."
  (let ((cidx (or col-index
                  (cl-position col-name clutch--result-columns :test #'string=))))
    (unless (and cidx
                 (equal (nth cidx clutch--result-columns) col-name)
                 (memq cidx (clutch--visible-columns)))
      (user-error "Column %s not found" col-name))
    (let* ((numeric-column-p
            (eq (plist-get (nth cidx clutch--result-column-defs)
                           :type-category)
                'numeric))
           (entries
           (cl-loop for row in clutch--local-sort-original-rows
                    for value = (and (< cidx (length row)) (elt row cidx))
                    for numeric-key = (and numeric-column-p
                                           (clutch-result--numeric-sort-key value))
                    collect (cond
                             ((null value) (vector 0 nil row))
                             (numeric-key (vector 1 numeric-key row))
                             ((numberp value) (vector 1 value row))
                             (t (vector 2 (clutch--format-value value) row))))))
      (cl-labels
          ((entry-less-p
            (left right)
            (let ((left-rank (aref left 0))
                  (right-rank (aref right 0)))
              (cond
               ((< left-rank right-rank) t)
               ((> left-rank right-rank) nil)
               ((zerop left-rank) nil)
               ((= left-rank 1)
                (let ((left-key (aref left 1))
                      (right-key (aref right 1)))
                  (if (and (vectorp left-key) (vectorp right-key))
                      (clutch-result--numeric-key-less-p left-key right-key)
                    (cond
                     ((and (numberp left-key) (numberp right-key))
                      (< left-key right-key))
                     ((vectorp left-key) t)
                     (t nil)))))
               (t (string-collate-lessp
                   (aref left 1) (aref right 1)))))))
        (setq entries
              (cl-stable-sort
               entries
               (if descending
                   (lambda (left right) (entry-less-p right left))
                 #'entry-less-p))))
      (setq clutch--result-rows
            (mapcar (lambda (entry) (aref entry 2)) entries))))
  (when clutch--filter-pattern
    (setq clutch--filtered-rows
          (clutch-result--client-filter-rows
           clutch--result-rows clutch--filter-pattern))))

(defun clutch-result--sort (col-name descending &optional col-index)
  "Sort result rows by COL-NAME.
When DESCENDING is non-nil, sort in descending order.  Safely rewritable
results use SQL ORDER BY; other results sort the currently loaded page.
COL-INDEX disambiguates duplicate result labels for local sorting."
  (unless clutch--result-columns
    (user-error "No result data"))
  (let* ((col-names (clutch--visible-column-names))
         (idx (cl-position col-name col-names :test #'string=)))
    (unless idx
      (user-error "Column %s not found" col-name))
    (let ((direction (if descending "DESC" "ASC")))
      (if (clutch-result--server-rewritable-p)
          (clutch-result--execute-page
           0 nil :sort (cons col-name descending)
           :success-message (format "Sorted by %s %s"
                                    (clutch--message-ident col-name)
                                    (clutch--message-keyword direction)))
        (setq clutch--sort-column col-name
              clutch--sort-descending descending)
        (unless clutch--local-sort-original-rows
          (setq clutch--local-sort-original-rows
                (copy-sequence clutch--result-rows)))
        (setq clutch--order-by nil
              clutch--local-sort-column-index col-index)
        (clutch-result--sort-local-page col-name descending col-index)
        (clutch--refresh-display)
        (message "Sorted current page by %s %s"
                 (clutch--message-ident col-name)
                 (clutch--message-keyword direction))))))

(defun clutch-result--sort-by-column-index (col-idx &optional expected-name)
  "Cycle sort state for result column COL-IDX.
EXPECTED-NAME, when non-nil, is the column name captured when the header was
rendered.
The cycle is unsorted, ascending, descending, then unsorted again."
  (unless clutch--result-columns
    (user-error "No result data"))
  (let* ((visible-names (clutch--visible-column-names))
         (indexed-name (and (integerp col-idx)
                            (<= 0 col-idx)
                            (< col-idx (length clutch--result-columns))
                            (nth col-idx clutch--result-columns)))
         (col-name (or expected-name indexed-name))
         (resolved-idx
          (if (and indexed-name
                   (or (null expected-name)
                       (string= indexed-name expected-name)))
              col-idx
            (cl-position col-name clutch--result-columns :test #'string=)))
         (server-sort-p (clutch-result--server-rewritable-p)))
    (unless (and col-name (member col-name visible-names))
      (user-error "Column not found"))
    (cond
     ((not (and clutch--sort-column
                (string= col-name clutch--sort-column)
                (or server-sort-p
                    (null clutch--local-sort-column-index)
                    (and (integerp resolved-idx)
                         (= resolved-idx clutch--local-sort-column-index)))))
      (clutch-result--sort col-name nil (and (not server-sort-p) resolved-idx)))
     ((not clutch--sort-descending)
      (clutch-result--sort col-name t (and (not server-sort-p) resolved-idx)))
     (server-sort-p
      (clutch-result--execute-page 0 nil :sort nil
                                   :success-message "Sort cleared"))
     (t
      (let ((original-rows clutch--local-sort-original-rows))
        (setq clutch--sort-column nil
              clutch--sort-descending nil
              clutch--order-by nil
              clutch--local-sort-original-rows nil
              clutch--local-sort-column-index nil
              clutch--result-rows (copy-sequence original-rows))
        (when clutch--filter-pattern
          (setq clutch--filtered-rows
                (clutch-result--client-filter-rows
                 clutch--result-rows clutch--filter-pattern)))
        (clutch--refresh-display)
        (message "Current-page sort cleared"))))))

(defun clutch-result--column-name-at-point ()
  "Return the visible result column name at point, or nil."
  (when-let* ((cidx (get-text-property (point) 'clutch-col-idx))
              ((integerp cidx))
              ((<= 0 cidx))
              ((< cidx (length clutch--result-columns)))
              (name (nth cidx clutch--result-columns))
              ((member name (clutch--visible-column-names))))
    name))

(defun clutch-result-add-relation ()
  "Add a relation from the column at point to a column of another table.
The result must show one table, and the column one of its columns.  See
`clutch-er-add-relation'."
  (interactive)
  (clutch-result--require-connection)
  (clutch-result--refuse-if-moved)
  (clutch-er-add-relation
   (list :name (or clutch--result-source-table
                   (user-error "This result does not show one table"))
         :type "TABLE"
         :schema clutch--result-source-schema
         :catalog clutch--result-source-catalog)
   (list (clutch-result--writable-source-column
          (or (and (clutch-result--column-name-at-point)
                   (clutch--col-idx-at-point))
              (user-error "No column at point"))
          "add a relation"))))

;;;###autoload
(defun clutch-result-sort-by-column ()
  "Cycle sort state for the result column at point."
  (interactive)
  (let ((cidx (or (get-text-property (point) 'clutch-col-idx)
                  (user-error "No column at point"))))
    (clutch-result--sort-by-column-index cidx)))

(defun clutch-result--sort-transient-description ()
  "Return the transient description for cycling result sort."
  (let ((point-col (clutch-result--column-name-at-point))
        (point-idx (get-text-property (point) 'clutch-col-idx)))
    (if point-col
        (let* ((server-sort-p (clutch-result--server-rewritable-p))
               (same-column-p
                (and clutch--sort-column
                     (string= point-col clutch--sort-column)
                     (or server-sort-p
                         (null clutch--local-sort-column-index)
                         (and (integerp point-idx)
                              (= point-idx clutch--local-sort-column-index)))))
               (state (cond
                       ((not same-column-p) 'none)
                       (clutch--sort-descending 'desc)
                       (t 'asc))))
          (concat (if (clutch-result--server-rewritable-p)
                      "Sort current "
                    "Sort page ")
                  (clutch--transient-state-display
                   state '((none . "none") (asc . "asc") (desc . "desc")))
                  (propertize (format " [%s]" point-col)
                              'face 'clutch-field-name-face)))
      "Sort current (no column)")))

;;;; WHERE filtering

(defun clutch--where-filter-column-expression (column condition conn)
  "Return a WHERE fragment for COLUMN and user-entered CONDITION.
Escape COLUMN using the backend identifier rules of CONN."
  (let ((expr (if (string-match-p
                  "\\`\\(?:[=<>!]\\|IN\\b\\|IS\\b\\|NOT\\b\\|LIKE\\b\\|BETWEEN\\b\\)"
                  (upcase condition))
                  condition
                (concat "= " condition))))
    (format "%s %s" (clutch-db-escape-identifier conn column) expr)))

(defun clutch-result--filter-transient-description (label value)
  "Return a transient filter description for LABEL and current VALUE."
  (concat
   label " "
   (clutch--transient-state-display
    (if value 'active 'none)
    '((none . "none") (active . "active")))
   (when value
     (propertize
      (format " [%s]" (truncate-string-to-width value 32 nil nil "…"))
      'face 'clutch-field-name-face))))

(defun clutch-result--client-filter-transient-description ()
  "Return the transient description for the client-side result filter."
  (clutch-result--filter-transient-description
   "Client filter" clutch--filter-pattern))

(defun clutch-result--where-filter-transient-description ()
  "Return the transient description for the SQL WHERE filter."
  (clutch-result--filter-transient-description
   "WHERE filter" clutch--where-filter))

(defun clutch--read-where-filter (current columns default-col conn)
  "Read a WHERE filter string from CURRENT state, COLUMNS, and DEFAULT-COL.
With COLUMNS, the first prompt takes a column, DEFAULT-COL when left empty,
and then reads its condition; any other text there is the whole condition,
so a condition that is only a column name picks that column.  A name
matches a column as typed, or in any case when only one column does.  Without
COLUMNS or DEFAULT-COL, an empty first answer reads the whole condition.
An empty condition clears the filter.  CURRENT only shows in the prompts,
since as a default it would turn an empty answer into the current filter.
CONN supplies identifier escaping for picker-built column filters."
  (let* ((notes (delq nil (list (and default-col (format "default %s" default-col))
                                (and current (format "current: %s" current)))))
         (answer (and columns
                      (string-trim
                       (completing-read
                        (format "Filter column or WHERE condition%s: "
                                (if notes
                                    (format " (%s)" (string-join notes "; "))
                                  ""))
                        columns nil nil nil nil default-col))))
         (column (and answer
                      (or (car (member answer columns))
                          (let ((matches (cl-remove-if-not
                                          (lambda (name)
                                            (string-equal-ignore-case name answer))
                                          columns)))
                            (and (null (cdr matches)) (car matches)))))))
    (cond
     (column
      (let ((condition
             (string-trim
              (read-string
               (format "%s (e.g., 42, 'foo', > 18, IS NULL; empty clears): "
                       column)))))
        (if (string-empty-p condition)
            ""
          (clutch--where-filter-column-expression column condition conn))))
     ((and answer (not (string-empty-p answer)))
      answer)
     (t
      (string-trim
       (read-string
        (if current
            (format "WHERE filter (current: %s; empty clears): " current)
          "WHERE filter (e.g., age > 18): ")))))))

;;;###autoload
(defun clutch-result-apply-filter ()
  "Apply or clear a WHERE filter on the current result query.
When columns are available, prompts for a column, defaulting to the column
at point, and then for its condition; anything other than a column name at
the first prompt is used as the whole WHERE condition.  An empty condition
clears the filter.  A filter that the server rejects leaves the current
result in place."
  (interactive)
  (unless clutch--last-query
    (user-error "No query to filter"))
  (unless (clutch-result--server-rewritable-p)
    (user-error "Server-side filter is not available for this query result"))
  (clutch-result--require-connection)
  (let* ((base (or clutch--base-query
                   clutch--last-query))
         (current clutch--where-filter)
         (visible-col-indices (clutch--visible-columns))
         (columns (clutch--column-names-for-indices visible-col-indices))
         (default-col (and clutch--header-active-col
                           (memq clutch--header-active-col visible-col-indices)
                           (nth clutch--header-active-col clutch--result-columns)))
         (input (clutch--read-where-filter current columns default-col
                                           clutch-connection))
         (filter (unless (string-empty-p input) input)))
    (clutch--execute (if filter (clutch-db-apply-where clutch-connection base filter) base)
                     (append
                      (clutch-result--filter-context base filter)
                      (list :keep-result-on-error t
                            :success-message
                            (if filter
                                (format "Filter applied: WHERE %s" filter)
                              "Filter cleared"))))))

(defun clutch-result--filter-context (base filter)
  "Return the result context for running BASE with optional FILTER."
  (append (list :base-query base :where-filter filter)
          (and filter
               (list :server-pageable (clutch-result--server-pageable-p)
                     :server-rewritable t))))

;;;; Client-side filter

(defun clutch-result--apply-filter (input)
  "Apply INPUT as a client-side substring filter and re-render."
  (let ((matching (clutch-result--client-filter-rows
                   clutch--result-rows input)))
    (setq clutch--filter-pattern input
          clutch--filtered-rows matching)
    (clutch--render-result)
    (message "Filter: %s/%s rows match %s"
             (clutch--message-count (length matching))
             (clutch--message-count (length clutch--result-rows))
             (clutch--message-literal (format "\"%s\"" input)))))

;;;###autoload
(defun clutch-result-filter ()
  "Filter visible rows by substring match (client-side).
Prompts for a pattern; enter empty string to clear."
  (interactive)
  (let ((input (string-trim
                (read-string
                 (if clutch--filter-pattern
                     (format "Filter (current: %s, empty to clear): "
                             clutch--filter-pattern)
                   "Filter (empty to clear): ")))))
    (if (string-empty-p input)
        (progn
          (setq clutch--filter-pattern nil
                clutch--filtered-rows nil)
          (clutch--render-result)
          (message "Filter cleared"))
      (clutch-result--apply-filter input))))

;;;; Refine selection

(defvar clutch-refine-mode-map
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "m") #'clutch-refine-toggle-row)
    (define-key map (kbd "x") #'clutch-refine-toggle-col)
    (define-key map (kbd "RET") #'clutch-refine-confirm)
    (define-key map (kbd "C-g") #'clutch-refine-cancel)
    map)
  "Keymap for `clutch-refine-mode'.")

;;;###autoload
(define-minor-mode clutch-refine-mode
  "Transient minor mode for visually refining a rectangular selection.
\\<clutch-refine-mode-map>
\\[clutch-refine-toggle-row]: toggle row exclusion at point
\\[clutch-refine-toggle-col]: toggle column exclusion at point
\\[clutch-refine-confirm]: confirm and execute
\\[clutch-refine-cancel]: cancel"
  :keymap clutch-refine-mode-map
  :lighter " [REFINE: m=row x=col RET=ok C-g=cancel]"
  (if clutch-refine-mode
      (clutch--cleanup-cell-preview)
    (clutch-refine--clear-overlays)))

(defun clutch-refine--clear-overlays ()
  "Delete all overlays created during refine mode."
  (mapc #'delete-overlay clutch--refine-overlays)
  (setq clutch--refine-overlays nil))

(defun clutch-refine--make-overlay (beg end face priority &optional tag-prop tag-val)
  "Create a refine overlay from BEG to END with FACE and PRIORITY.
Optionally tag with TAG-PROP = TAG-VAL for incremental removal."
  (let ((ov (make-overlay beg end)))
    (overlay-put ov 'face face)
    (overlay-put ov 'priority priority)
    (when tag-prop (overlay-put ov tag-prop tag-val))
    (push ov clutch--refine-overlays)))

(defun clutch-refine--init-overlays ()
  "Apply layer-1 selection overlays for the rect.  Called once on refine start.
Scans the buffer once, testing each cell's row/col against hash sets of the
rect's selected indices — O(buffer)."
  (clutch-refine--clear-overlays)
  (save-excursion
    (pcase-let ((`(,row-indices . ,col-indices) clutch--refine-rect))
      (let ((row-set (make-hash-table :test 'eql))
            (col-set (make-hash-table :test 'eql)))
        (dolist (ridx row-indices) (puthash ridx t row-set))
        (dolist (cidx col-indices) (puthash cidx t col-set))
        (goto-char (point-min))
        (cl-loop for match = (text-property-search-forward
                              'clutch-col-idx nil (lambda (_val cur) cur))
                 while match
                 do (let ((beg (prop-match-beginning match)))
                      (when (and (gethash (prop-match-value match) col-set)
                                 (gethash (get-text-property beg 'clutch-row-idx)
                                          row-set))
                        (clutch-refine--make-overlay
                         beg (prop-match-end match) 'secondary-selection 0))))))))

(defconst clutch-refine--excluded-face '(:inherit (shadow default) :strike-through t)
  "Inherit the normal background over the rectangle's selection highlight.")

(defun clutch-refine--add-row-exclusion (ridx)
  "Add exclusion overlays for row RIDX within the rect's columns.
Finds the row's line first, then scans only that line — O(buffer-to-row + line)."
  (save-excursion
    (goto-char (point-min))
    (when-let* ((match (text-property-search-forward 'clutch-row-idx ridx #'eql)))
      (goto-char (prop-match-beginning match))
      (let ((bol (line-beginning-position))
            (eol (line-end-position))
            (col-set (cdr clutch--refine-rect)))
        (cl-loop with p = bol
                 while (< p eol)
                 do (let ((cidx (get-text-property p 'clutch-col-idx)))
                      (if (and cidx (memq cidx col-set))
                          (let ((end (or (next-single-property-change
                                         p 'clutch-col-idx nil eol)
                                        eol)))
                            (clutch-refine--make-overlay
                             p end clutch-refine--excluded-face 1
                             'clutch-refine-row ridx)
                            (setq p end))
                        (setq p (1+ p)))))))))

(defun clutch-refine--remove-row-exclusion (ridx)
  "Remove exclusion overlays tagged with RIDX."
  (setq clutch--refine-overlays
        (cl-loop for ov in clutch--refine-overlays
                 if (eql (overlay-get ov 'clutch-refine-row) ridx)
                 do (delete-overlay ov)
                 else collect ov)))

(defun clutch-refine--add-col-exclusion (cidx)
  "Add exclusion overlays for column CIDX (header + rect rows).
Scans buffer once for this column — O(buffer)."
  (save-excursion
    (goto-char (point-min))
    (when-let* ((match (text-property-search-forward 'clutch-header-col cidx #'eql)))
      (clutch-refine--make-overlay (prop-match-beginning match) (prop-match-end match)
                                   clutch-refine--excluded-face 1
                                   'clutch-refine-col cidx))
    (goto-char (point-min))
    (cl-loop for match = (text-property-search-forward 'clutch-col-idx cidx #'eql)
             while match
             do (let ((beg (prop-match-beginning match))
                      (end (prop-match-end match)))
                  (when (memq (get-text-property beg 'clutch-row-idx)
                              (car clutch--refine-rect))
                    (clutch-refine--make-overlay beg end
                                                 clutch-refine--excluded-face 1
                                                 'clutch-refine-col cidx))))))

(defun clutch-refine--remove-col-exclusion (cidx)
  "Remove exclusion overlays tagged with CIDX."
  (setq clutch--refine-overlays
        (cl-loop for ov in clutch--refine-overlays
                 if (eql (overlay-get ov 'clutch-refine-col) cidx)
                 do (delete-overlay ov)
                 else collect ov)))

;;;###autoload
(defun clutch-refine-toggle-row ()
  "Toggle exclusion of the row at point."
  (interactive)
  (if-let* ((ridx (clutch--row-idx-at-line)))
      (if (memq ridx (car clutch--refine-rect))
          (if (memq ridx clutch--refine-excluded-rows)
              (progn
                (setq clutch--refine-excluded-rows
                      (delq ridx clutch--refine-excluded-rows))
                (clutch-refine--remove-row-exclusion ridx)
                (message "Row %s %s"
                         (clutch--message-count (1+ ridx))
                         (clutch--message-keyword "included")))
            (push ridx clutch--refine-excluded-rows)
            (clutch-refine--add-row-exclusion ridx)
            (message "Row %s %s"
                     (clutch--message-count (1+ ridx))
                     (clutch--message-keyword "excluded")))
        (user-error "Row not in selection"))
    (user-error "No row at point")))

;;;###autoload
(defun clutch-refine-toggle-col ()
  "Toggle exclusion of the column at point."
  (interactive)
  (if-let* ((cidx (or (get-text-property (point) 'clutch-col-idx)
                      (get-text-property (point) 'clutch-header-col))))
      (if (memq cidx (cdr clutch--refine-rect))
          (if (memq cidx clutch--refine-excluded-cols)
              (progn
                (setq clutch--refine-excluded-cols
                      (delq cidx clutch--refine-excluded-cols))
                (clutch-refine--remove-col-exclusion cidx)
                (message "Column %s %s"
                         (clutch--message-ident
                          (format "\"%s\"" (nth cidx clutch--result-columns)))
                         (clutch--message-keyword "included")))
            (push cidx clutch--refine-excluded-cols)
            (clutch-refine--add-col-exclusion cidx)
            (message "Column %s %s"
                     (clutch--message-ident
                      (format "\"%s\"" (nth cidx clutch--result-columns)))
                     (clutch--message-keyword "excluded")))
        (user-error "Column not in selection"))
    (user-error "No column at point")))

(defun clutch-refine--exit ()
  "Clear refine overlays, disable refine mode, and reset refine state."
  (clutch-refine--clear-overlays)
  (clutch-refine-mode -1)
  (setq mode-line-format clutch--refine-saved-mode-line
        clutch--refine-rect nil
        clutch--refine-excluded-rows nil
        clutch--refine-excluded-cols nil
        clutch--refine-callback nil
        clutch--refine-saved-mode-line nil))

;;;###autoload
(defun clutch-refine-confirm ()
  "Confirm the current refine selection and execute the callback."
  (interactive)
  (let* ((row-indices (cl-loop for ridx in (car clutch--refine-rect)
                               unless (memq ridx clutch--refine-excluded-rows)
                               collect ridx))
         (col-indices (cl-loop for cidx in (cdr clutch--refine-rect)
                               unless (memq cidx clutch--refine-excluded-cols)
                               collect cidx)))
    (unless row-indices
      (user-error "No rows left after exclusion"))
    (unless col-indices
      (user-error "No columns left after exclusion"))
    (let ((cb clutch--refine-callback)
          (final-rect (cons row-indices col-indices)))
      (clutch-refine--exit)
      (funcall cb final-rect))))

;;;###autoload
(defun clutch-refine-cancel ()
  "Cancel refine mode without executing the callback."
  (interactive)
  (clutch-refine--exit)
  (message "Refine cancelled"))

(defun clutch-result--start-refine (rect callback)
  "Enter refine mode for RECT with CALLBACK called with final rect on confirm.
RECT is (ROW-INDICES . COL-INDICES)."
  (deactivate-mark)
  (setq-local clutch--refine-rect rect
              clutch--refine-excluded-rows nil
              clutch--refine-excluded-cols nil
              clutch--refine-callback callback
              clutch--refine-saved-mode-line mode-line-format
              mode-line-format
              (concat
               (propertize " REFINE  " 'face 'font-lock-warning-face)
               (clutch--key-hints '(("m" "row") ("x" "col")
                                    ("RET" "confirm") ("C-g" "cancel"))
                                  'mode-line)))
  (clutch-refine-mode 1)
  (clutch-refine--init-overlays))

;;;; Copy commands

(defun clutch-result-copy (format &optional rect omit-header)
  "Unified copy entry point for result buffer.
FORMAT is one of symbols: `tsv', `csv', `org-table', `insert', `update',
`document-insert-one', `document-insert-many', `document-replace-one',
`document-delete-one', or `document-update-one-set'.
When RECT is non-nil, use it as precomputed rectangle bounds.  If region
is active, copy rectangle bounds from region endpoints.
Otherwise, copy the current cell.  When OMIT-HEADER is non-nil, omit the
header from tabular formats."
  (pcase format
    ((or 'tsv 'csv 'org-table)
     (clutch-result--copy-rows format rect omit-header))
    ('insert
     (clutch-result--require-action 'copy-insert "Copy INSERT SQL")
     (clutch-result--require-connection)
     (clutch-result--copy-rows 'insert rect))
    ('update
     (clutch-result--require-action 'copy-update "Copy UPDATE SQL")
     (clutch-result--copy-rows 'update rect))
    ((or 'document-insert-one 'document-insert-many
         'document-replace-one 'document-delete-one
         'document-update-one-set)
     (clutch-result--require-connection)
     (clutch-result--copy-rows format rect))
    (_
     (user-error "Unsupported copy format: %s" format))))

(defclass clutch--transient-yes-no-switch (transient-switch)
  ((inverted :initarg :inverted :initform nil))
  "Transient switch that displays its state as a highlighted No/Yes pair.")

(defclass clutch--transient-copy-file-switch (transient-switch) ()
  "Transient switch that displays Clipboard/File destination state.")

(cl-defmethod transient-format-value ((obj clutch--transient-yes-no-switch))
  "Format OBJ's current switch value as a No/Yes state pair."
  (clutch--transient-state-display
   (if (if (oref obj inverted)
           (not (oref obj value))
         (oref obj value))
       'yes
     'no)
   '((no . "No") (yes . "Yes"))))

(cl-defmethod transient-format-value ((obj clutch--transient-copy-file-switch))
  "Format OBJ's current switch value as a Clipboard/File state pair."
  (clutch--transient-state-display
   (if (oref obj value) 'file 'clipboard)
   '((clipboard . "Clipboard") (file . "File"))))

(defun clutch-result--copy-fmt (fmt)
  "Copy in FMT using the Header and Refine Transient options."
  (let* ((args (transient-args 'clutch-result-copy-dispatch))
         (refine (transient-arg-value "--refine" args))
         (omit-header (transient-arg-value "--no-header" args)))
    (if refine
      (progn
        (unless (use-region-p)
          (user-error "Set a region before using refine mode"))
        (clutch-result--start-refine
         (clutch-result--region-rectangle-indices)
         (lambda (final-rect)
           (clutch-result-copy fmt final-rect omit-header))))
      (clutch-result-copy fmt nil omit-header))))

;;;###autoload
(defun clutch-result-copy-tsv ()
  "Copy as TSV."
  (interactive)
  (clutch-result--copy-fmt 'tsv))

;;;###autoload
(defun clutch-result-copy-csv ()
  "Copy as CSV."
  (interactive)
  (clutch-result--copy-fmt 'csv))

;;;###autoload
(defun clutch-result-copy-org-table ()
  "Copy as an Org table."
  (interactive)
  (clutch-result--copy-fmt 'org-table))

;;;###autoload
(defun clutch-result-copy-insert ()
  "Copy as INSERT statements."
  (interactive)
  (clutch-result--copy-fmt 'insert))

;;;###autoload
(defun clutch-result-copy-update ()
  "Copy as UPDATE statements."
  (interactive)
  (clutch-result--copy-fmt 'update))

(defun clutch-result-copy-document-insert-one ()
  "Copy selected documents as native document insert-one snippets."
  (interactive)
  (clutch-result--copy-fmt 'document-insert-one))

(defun clutch-result-copy-document-insert-many ()
  "Copy selected documents as a native document insert-many snippet."
  (interactive)
  (clutch-result--copy-fmt 'document-insert-many))

(defun clutch-result-copy-document-replace-one ()
  "Copy selected documents as native document replace-one snippets."
  (interactive)
  (clutch-result--copy-fmt 'document-replace-one))

(defun clutch-result-copy-document-delete-one ()
  "Copy selected documents as native document delete-one snippets."
  (interactive)
  (clutch-result--copy-fmt 'document-delete-one))

(defun clutch-result-copy-document-update-one-set ()
  "Copy selected fields as native document update-one snippets."
  (interactive)
  (clutch-result--copy-fmt 'document-update-one-set))

(defun clutch-result--copy-scope-description ()
  "Describe the data scope for the current copy menu."
  (if (use-region-p) "Copy selected cells" "Copy current cell"))

(transient-define-prefix clutch-result-copy-dispatch ()
  "Copy result buffer data.
Enable --refine to exclude rows/columns interactively before copying
\(requires an active region set with \\<global-map>\\[set-mark-command] or mouse).
Header controls tabular copy formats and defaults to Yes."
  [:description clutch-result--copy-scope-description
   :pad-keys t
   ("-r" "Refine selection" "--refine"
    :class clutch--transient-yes-no-switch
    :format " %k %d %v")
   ("-h" "Header" "--no-header"
    :class clutch--transient-yes-no-switch
    :inverted t
    :format " %k %d %v")]
  ["Copy as"
   :pad-keys t
   ("t" "TSV"             clutch-result-copy-tsv)
   ("c" "CSV"             clutch-result-copy-csv)
   ("o" "Org table"       clutch-result-copy-org-table)
   ("i" "INSERT SQL"      clutch-result-copy-insert
    :if (lambda () (clutch-result--action-supported-p 'copy-insert)))
   ("u" "UPDATE SQL"      clutch-result-copy-update
    :if (lambda () (clutch-result--action-supported-p 'copy-update)))]
  ["Document helper"
   :pad-keys t
   :if (lambda ()
         (cl-some #'clutch-result--action-supported-p
                  '(document-insert-one
                    document-insert-many
                    document-replace-one
                    document-update-one-set
                    document-delete-one)))
   ("I" "Insert one"      clutch-result-copy-document-insert-one
    :if (lambda () (clutch-result--action-supported-p 'document-insert-one)))
   ("M" "Insert many"     clutch-result-copy-document-insert-many
    :if (lambda () (clutch-result--action-supported-p 'document-insert-many)))
   ("R" "Replace one"     clutch-result-copy-document-replace-one
    :if (lambda () (clutch-result--action-supported-p 'document-replace-one)))
   ("U" "Update fields"   clutch-result-copy-document-update-one-set
    :if (lambda () (clutch-result--action-supported-p 'document-update-one-set)))
   ("D" "Delete one"      clutch-result-copy-document-delete-one
    :if (lambda () (clutch-result--action-supported-p 'document-delete-one)))])


;;;; Agent context export

(defun clutch--agent-context-current-sql ()
  "Return SQL text that should anchor an external agent context export."
  (cl-labels ((sql-from-bounds
               (bounds)
               (pcase-let ((`(,beg . ,end) bounds))
                 (string-trim (buffer-substring-no-properties beg end))))
              (dwim-sql
               ()
               (let ((sql (sql-from-bounds (clutch--dwim-bounds-at-point))))
                 (if (not (string-empty-p sql))
                     sql
                   (save-excursion
                     (skip-chars-backward " \t\n\r;")
                     (when (and (not (bobp))
                                (eq (char-after) ?\;))
                       (backward-char))
                     (unless (eobp)
                       (sql-from-bounds (clutch--dwim-bounds-at-point))))))))
    (let ((sql
           (cond
            ((derived-mode-p 'clutch-result-mode)
             (clutch-result--effective-query))
            ((use-region-p)
             (buffer-substring-no-properties (region-beginning) (region-end)))
            ((derived-mode-p 'clutch-mode)
             (dwim-sql))
            (t clutch--last-query))))
      (when (stringp sql)
        (string-trim sql)))))

(defun clutch--agent-context-tables (sql)
  "Return table names that should be documented for SQL."
  (let ((tables (clutch--statement-table-identifiers-in-sql sql)))
    (if (and (derived-mode-p 'clutch-result-mode)
             clutch--result-source-table
             (not (clutch--identifier-match clutch--result-source-table
                                            tables)))
        (append tables (list clutch--result-source-table))
      tables)))

(defun clutch--agent-context-text (conn sql &optional tables)
  "Return Markdown context text for CONN, SQL, and optional TABLES."
  (cl-labels
      ((inline-value
        (value)
        (let ((text (replace-regexp-in-string
                     "[\n\r\t ]+" " "
                     (clutch--format-value value))))
          (setq text (string-trim text))
          (if (> (string-width text) clutch-agent-context-max-cell-width)
              (truncate-string-to-width text clutch-agent-context-max-cell-width
                                        nil nil "...")
            text)))
       (format-tsv-line
        (values)
        (mapconcat #'inline-value values "\t"))
       (row-list
        (row)
        (cond
         ((vectorp row)
          (cl-loop for i below (length row) collect (aref row i)))
         ((listp row) row)
         (t (list row))))
       (sql-match-p
        (a b)
        (let ((a (and (stringp a) (clutch-db-sql-normalize a)))
              (b (and (stringp b) (clutch-db-sql-normalize b))))
          (and a b (string= a b))))
       (matching-result-buffer
        ()
        (cond
         ((derived-mode-p 'clutch-result-mode)
          (current-buffer))
         ((and (buffer-live-p clutch--last-result-buffer)
               (with-current-buffer clutch--last-result-buffer
                 (and (derived-mode-p 'clutch-result-mode)
                      clutch--result-columns
                      (sql-match-p sql (clutch-result--effective-query)))))
          clutch--last-result-buffer)))
       (result-sample
        ()
        (when-let* ((result-buffer (matching-result-buffer)))
          (with-current-buffer result-buffer
            (when (and (derived-mode-p 'clutch-result-mode)
                       clutch--result-columns)
              (let* ((rows (clutch--result-display-rows))
                     (col-indices (clutch--visible-columns))
                     (columns (clutch--column-names-for-indices col-indices))
                     (max-rows (max 0 clutch-agent-context-max-result-rows))
                     (sample (cl-subseq rows 0 (min max-rows (length rows)))))
                (when columns
                  (concat
                   "## Result sample\n\n"
                   (format "Showing %d of %d visible rows from the latest matching result buffer.\n\n"
                           (length sample) (length rows))
                   "```text\n"
                   (format-tsv-line columns)
                   "\n"
                   (mapconcat
                    (lambda (row)
                      (let ((values (row-list row)))
                        (format-tsv-line
                         (mapcar (lambda (i) (nth i values)) col-indices))))
                    sample
                    "\n")
                   (when sample "\n")
                   "```\n\n")))))))
       (connection-section
        ()
        (let ((schema (clutch-db-current-schema conn))
              (database (clutch-db-database conn)))
          (concat "## Connection\n\n"
                  (format "- Backend: %s\n" (clutch-db-display-name conn))
                  (format "- Connection: %s\n" (clutch--connection-key conn))
                  (format "- Database: %s\n" (or database "none"))
                  (format "- Current schema/database: %s\n\n"
                          (or schema database "none")))))
       (table-section
        (table)
        (concat
         "## Table: " table "\n\n"
         (condition-case err
             (concat "```text\n"
                     (clutch--object-describe-text
                      conn
                      (list :name table :type "TABLE"))
                     "\n```\n\n")
           ((clutch-db-error user-error)
            (let ((message (clutch-db--error-message err)))
              (format "- Table metadata unavailable: %s\n\n" message)))))))
    (let* ((tables (or tables (clutch--agent-context-tables sql)))
           (sample (result-sample)))
      (with-temp-buffer
        (insert "# Clutch database context\n\n")
        (insert (connection-section))
        (insert "## SQL\n\n```sql\n" sql "\n```\n\n")
        (insert "## Referenced tables\n\n")
        (if tables
            (insert (mapconcat (lambda (table) (concat "- " table)) tables "\n")
                    "\n\n")
          (insert "- None detected\n\n"))
        (when sample
          (insert sample))
        (dolist (table tables)
          (insert (table-section table)))
        (string-trim-right (buffer-string))))))

;;;###autoload
(defun clutch-copy-context-for-agent ()
  "Copy current SQL, result sample, and related metadata for an external agent.
The copied Markdown is intended for tools such as ChatGPT, Claude, or
DeepSeek.  The command uses the current connection's metadata APIs and the
latest matching result buffer; it does not execute the SQL being copied."
  (interactive)
  (clutch--ensure-connection)
  (let ((sql (clutch--agent-context-current-sql)))
    (when (or (null sql) (string-empty-p sql))
      (user-error "No SQL context to copy"))
    (let* ((tables (clutch--agent-context-tables sql))
           (text (clutch--agent-context-text clutch-connection sql tables)))
      (kill-new text)
      (message "Copied context for %s table%s"
               (clutch--message-count (length tables))
               (if (= (length tables) 1) "" "s")))))

;;;; Cell and region selection

(defun clutch-result--region-rectangle-indices ()
  "Return rectangle row/column indices from active region.
Result is a cons cell (ROW-INDICES . COL-INDICES)."
  (pcase-let* ((`(,r1 ,c1 ,_v1) (or (clutch--cell-at-or-near
                                     (region-beginning))
                                    (user-error "No cell at region start")))
               (`(,r2 ,c2 ,_v2) (or (clutch--cell-at-or-near
                                      (max (point-min) (1- (region-end))))
                                    (user-error "No cell at region end")))
               (row-min (min r1 r2))
               (row-max (max r1 r2))
               (col-min (min c1 c2))
               (col-max (max c1 c2)))
    (cons (cl-loop for ridx from row-min to row-max collect ridx)
          (cl-loop for cidx from col-min to col-max collect cidx))))

(defun clutch-result--selection-rect ()
  "Return the active region or else the current cell as a rectangle.
Result is a cons cell (ROW-INDICES . COL-INDICES)."
  (if (use-region-p)
      (clutch-result--region-rectangle-indices)
    (pcase-let ((`(,ridx ,cidx ,_val) (or (clutch--cell-at-point)
                                          (user-error "No cell at point"))))
      (cons (list ridx) (list cidx)))))

;;;; Aggregate values

(defun clutch-result--parse-number (val)
  "Parse VAL into a number or return nil."
  (cond
   ((numberp val) val)
   ((stringp val)
    (let ((s (string-trim val)))
      (when (string-match-p clutch-db-number-regexp s)
        (string-to-number s))))
   (t nil)))

(defun clutch-result--compute-aggregate (row-indices col-indices)
  "Compute aggregate stats for ROW-INDICES across COL-INDICES."
  (let* ((rows (length row-indices))
         (display-rows (vconcat (clutch--result-display-rows)))
         (cells (* rows (length col-indices)))
         (count 0)
         (sum 0.0)
         min-val
         max-val)
    (dolist (ridx row-indices)
      (let ((row (vconcat (and (< ridx (length display-rows))
                               (aref display-rows ridx)))))
        (dolist (cidx col-indices)
          (let ((num (clutch-result--parse-number
                      (and (< cidx (length row)) (aref row cidx)))))
            (when num
              (setq count (1+ count)
                    sum (+ sum num))
              (setq min-val (if min-val (min min-val num) num))
              (setq max-val (if max-val (max max-val num) num)))))))
    (list :rows rows
          :cells cells
          :count count
          :skipped (- cells count)
          :sum sum
          :avg (if (> count 0) (/ sum count) 0)
          :min min-val
          :max max-val)))

(defun clutch-result--do-aggregate (rect)
  "Perform aggregate on RECT (ROW-INDICES . COL-INDICES) and update display."
  (pcase-let* ((`(,row-indices . ,col-indices) rect)
               (label (if (= (length col-indices) 1)
                          (nth (car col-indices) clutch--result-columns)
                        "selection"))
               (stats (clutch-result--compute-aggregate row-indices col-indices))
               (count (plist-get stats :count))
               (summary
                (if (> count 0)
                    (format "Aggregate [%s]: sum=%g avg=%g min=%g max=%g [rows=%d cells=%d skipped=%d]"
                            label
                            (plist-get stats :sum)
                            (plist-get stats :avg)
                            (plist-get stats :min)
                            (plist-get stats :max)
                            (plist-get stats :rows)
                            (plist-get stats :cells)
                            (plist-get stats :skipped))
                  (format "Aggregate [%s]: n/a [rows=%d cells=%d skipped=%d]"
                          label
                          (plist-get stats :rows)
                          (plist-get stats :cells)
                          (plist-get stats :skipped)))))
    (setq-local clutch--aggregate-summary (append (list :label label) stats))
    (clutch--refresh-footer-line)
    (kill-new summary)))

;;;###autoload
(defun clutch-result-aggregate (&optional refine)
  "Aggregate numeric values from selected columns or current cell.
With prefix arg REFINE and an active region, enter visual refine mode."
  (interactive "P")
  (if (and refine (use-region-p))
      (clutch-result--start-refine
       (clutch-result--region-rectangle-indices)
       #'clutch-result--do-aggregate)
    (clutch-result--do-aggregate (clutch-result--selection-rect))))

;;;; Plans

(defvar-local clutch-plan--plan nil
  "What the plan buffer draws: (SQL . PLAN), PLAN from `clutch-db-plan'.")

(define-derived-mode clutch-plan-mode special-mode "clutch-plan"
  "Major mode for the plan of a statement, one step per line.
A step's bar and share are its own time or cost, without its children's.
\\<clutch-plan-mode-map>\\[revert-buffer] draws the plan again at the window's width."
  (setq-local truncate-lines t
              revert-buffer-function #'clutch-plan--render))

(defun clutch-plan--self (node)
  "Return NODE's total less its children's, or nil when it has none."
  (when-let* ((total (plist-get node :total)))
    (max 0 (- total (apply #'+ (mapcar (lambda (child)
                                         (or (plist-get child :total) 0))
                                       (plist-get node :children)))))))

(defun clutch-plan--step-cells (unit self sum rows)
  "Return a step's rows, own measure and share, as strings.
UNIT and SELF are the step's own measure, SUM all steps' together, and
ROWS the rows it produced or is expected to.  A missing one is empty."
  (list (if rows (format "%s" rows) "")
        (if self (format (if (eq unit 'ms) "%.2f ms" "%.1f") self) "")
        (if self (format "%d%%" (if (> sum 0) (round (* 100 self) sum) 0))
          "")))

(defun clutch-plan--columns (cells)
  "Return CELLS, lists of strings, as lines with each column right-aligned.
A column whose cells are all empty is left out."
  (let ((widths (apply #'cl-mapcar
                       (lambda (&rest column)
                         (apply #'max (mapcar #'string-width column)))
                       cells)))
    (mapcar (lambda (row)
              (string-join (delq nil
                                 (cl-mapcar (lambda (cell width)
                                              (when (> width 0)
                                                (concat
                                                 (make-string
                                                  (- width (string-width cell))
                                                  ?\s)
                                                 cell)))
                                            row widths))
                           "  "))
            cells)))

(defun clutch-plan--render (&rest _)
  "Draw the current buffer's plan at its window's width.
Arguments, as `revert-buffer' passes them, are ignored."
  (pcase-let* ((`(,sql . ,plan) clutch-plan--plan)
               (unit (plist-get plan :unit))
               (lines (clutch-viz-tree (plist-get plan :roots)
                                       (lambda (node) (plist-get node :children))
                                       (lambda (node) (plist-get node :label))))
               (selfs (mapcar (lambda (line) (clutch-plan--self (cdr line)))
                              lines))
               (sum (apply #'+ (remq nil selfs)))
               (window (get-buffer-window nil t))
               (width (1- (if window (window-body-width window) 80)))
               (inhibit-read-only t))
    (erase-buffer)
    (insert (propertize
             (pcase unit
               ('ms "Measured by running the statement; each step's own time")
               ('cost "Planner estimate; each step's own cost")
               (_ "Plan"))
             'face 'shadow)
            "\n"
            (propertize (truncate-string-to-width
                         (replace-regexp-in-string "[ \t\n]+" " " sql)
                         width nil nil t)
                        'face 'shadow)
            "\n\n"
            (pcase-let ((`(,heading . ,texts)
                         (clutch-plan--columns
                          (cons (list (if (seq-some (lambda (line)
                                                      (plist-get (cdr line)
                                                                 :rows))
                                                    lines)
                                          "Rows" "")
                                      (pcase unit
                                        ('ms "Time") ('cost "Cost") (_ ""))
                                      (if unit "Share" ""))
                                (cl-mapcar (lambda (line self)
                                             (clutch-plan--step-cells
                                              unit self sum
                                              (plist-get (cdr line) :rows)))
                                           lines selfs)))))
              (clutch-viz-bar-chart
               (cl-mapcar (lambda (line self text)
                            (list (car line) self (string-trim-left text)))
                          lines selfs texts)
               ;; Without a measure there are no bars to make room for.
               width nil (if unit 0.6 0.8)
               (list "Step"
                     (pcase unit ('ms "Own time") ('cost "Own cost") (_ ""))
                     (string-trim-left heading))))
            "\n")
    (goto-char (point-min))))

;;;###autoload (autoload 'clutch-explain-plan "clutch" nil t)
(defun clutch-explain-plan (beg end &optional analyze)
  "Show the plan of the statement from BEG to END as a tree.
When BEG equals END, use the statement at point, as `clutch-execute-dwim'
does.  Each step's bar is its own share of the planner's cost or, with
prefix argument ANALYZE, of the time measured by running the statement,
which needs a SELECT that does not write."
  (interactive
   (append (if (use-region-p)
               (list (region-beginning) (region-end))
             (list (point) (point)))
           (list current-prefix-arg)))
  (pcase-let* ((`(,qb . ,qe) (if (= beg end)
                                 (clutch--dwim-bounds-at-point)
                               (cons beg end)))
               (statements (clutch--split-statement-specs
                            (buffer-substring-no-properties qb qe) qb))
               (sql (caar statements)))
    (unless (and sql (null (cdr statements)))
      (user-error "A plan needs one statement"))
    (when (and analyze
               (not (clutch-db-sql-pageable-query-p
                     sql (clutch--buffer-sql-dialect))))
      (user-error "Measuring a plan runs the statement, so it needs a SELECT that does not write"))
    (clutch--ensure-connection)
    (when (and analyze
               (clutch-db-sql-locks-rows-p
                sql (clutch-db-connection-sql-dialect clutch-connection)))
      (user-error "Measuring a plan runs the statement, so it refuses row-locking queries"))
    (let* ((conn clutch-connection)
           (plan-sql (or (clutch-db-plan-sql conn sql analyze)
                         (user-error (if analyze
                                         "This connection cannot measure a plan; explain it without a prefix argument"
                                       "Plans are not available for this connection")))))
      (clutch-result--run-query
       plan-sql plan-sql
       (lambda (result _elapsed)
         (let ((buffer (get-buffer-create "*clutch-plan*")))
           (with-current-buffer buffer
             (clutch-plan-mode)
             (setq clutch-plan--plan (cons sql (clutch-db-plan conn result))))
           (pop-to-buffer buffer)
           (with-current-buffer buffer
             (clutch-plan--render))))))))

;;;; Value viewers

(defun clutch--render-view-buffer (buffer val setup-fn)
  "Render string VAL into BUFFER, then call SETUP-FN there.
SETUP-FN is called with no args; it should activate a mode and may also
reformat the current buffer."
  (with-current-buffer buffer
    (let ((inhibit-read-only t))
      (erase-buffer)
      (insert val)
      (funcall setup-fn)
      (goto-char (point-min))
      (setq buffer-read-only t)))
  buffer)

(defun clutch--view-in-buffer (val buf-name setup-fn)
  "Insert string VAL into BUF-NAME, call SETUP-FN, then pop to it."
  (pop-to-buffer
   (clutch--render-view-buffer (get-buffer-create buf-name) val setup-fn)))

(defun clutch--setup-json-view-buffer ()
  "Enable JSON display mode for the current buffer."
  (json-pretty-print-buffer)
  (clutch--json-display-mode))

(defun clutch--decode-xml-char-refs-string (text)
  "Return TEXT with numeric XML character references decoded for display."
  (replace-regexp-in-string
   "&#\\(x[[:xdigit:]]+\\|X[[:xdigit:]]+\\|[[:digit:]]+\\);"
   (lambda (ref)
     (let* ((body (substring ref 2 -1))
            (hex (memq (aref body 0) '(?x ?X)))
            (code (string-to-number (if hex (substring body 1) body)
                                    (if hex 16 10)))
            (char (and (> code 0) (decode-char 'ucs code))))
       (if char
           (char-to-string char)
         ref)))
   text t t))

(defun clutch--decode-xml-char-refs-in-buffer ()
  "Decode numeric XML character references in the current buffer for display."
  (let ((decoded (clutch--decode-xml-char-refs-string (buffer-string))))
    (unless (equal decoded (buffer-string))
      (erase-buffer)
      (insert decoded))))

(defun clutch--xml-declaration-prefix-p (text)
  "Return non-nil when TEXT begins with an XML declaration."
  (string-match-p "\\`[[:space:]\n\r\t]*<\\?xml\\_>" text))

(defun clutch--setup-xml-view-buffer (val &optional quiet)
  "Pretty-print XML VAL in the current buffer and enable XML mode.
When QUIET is non-nil, suppress informational fallback messages."
  (let ((raw (buffer-string)))
    (if (executable-find "xmllint")
        (let ((err-file (make-temp-file "clutch-xmllint-")))
          (unwind-protect
              (unless (eq 0 (call-process-region
                             (point-min) (point-max)
                             "xmllint" t (list t err-file) nil "--format" "-"))
                (erase-buffer)
                (insert raw)
                (unless quiet
                  (message "xmllint: %s"
                           (string-trim (with-temp-buffer
                                          (insert-file-contents err-file)
                                          (buffer-string))))))
            (delete-file err-file)))
      (unless quiet
        (message "xmllint not found — showing raw XML without formatting")))
    (when (and (not (clutch--xml-declaration-prefix-p raw))
               (clutch--xml-declaration-prefix-p (buffer-string)))
      (goto-char (point-min))
      (when (looking-at "[[:space:]\n\r\t]*<\\?xml[^>]*\\?>[[:space:]\n\r\t]*")
        (replace-match ""))))
  ;; Readability matters more than preserving numeric character references in
  ;; the transient viewer buffer; keep the raw XML value unchanged elsewhere.
  (clutch--decode-xml-char-refs-in-buffer)
  (nxml-mode)
  (setq-local header-line-format
              (format " XML%s%d bytes"
                      (clutch--status-separator)
                      (string-bytes val)))
  ;; Force fontification so XML is highlighted immediately in popup buffers.
  (font-lock-ensure (point-min) (point-max))
  (jit-lock-fontify-now (point-min) (point-max)))

(defconst clutch--blob-structured-view-max-bytes (* 64 1024)
  "Largest raw BLOB eligible for full JSON or XML formatting.")

(defconst clutch--blob-text-preview-max-bytes 1024
  "Maximum number of bytes displayed in a BLOB text preview.")

(defun clutch--invalid-utf8-p (bytes &optional limit)
  "Return non-nil when BYTES contain invalid UTF-8.
With LIMIT, check only that many leading bytes, finishing a codepoint
that straddles the limit."
  (when (and limit (< limit (length bytes)))
    (let ((end (min (+ limit 3) (length bytes))))
      (while (and (< limit end) (<= #x80 (aref bytes limit) #xbf))
        (cl-incf limit)))
    (setq bytes (substring bytes 0 limit)))
  (memq 'eight-bit (find-charset-string (decode-coding-string bytes 'utf-8))))

(defun clutch--blob-view-data (val)
  "Return (PREFIX . SIZE) for BLOB VAL, capping PREFIX for text previews."
  (let* ((preview-p (clutch-db-value-preview-p val))
         (bytes (cond (preview-p (clutch-db-value-preview-bytes val))
                      ((or (vectorp val)
                           (and (stringp val) (not (multibyte-string-p val))))
                       val)
                      (t (encode-coding-string (clutch--format-value val) 'binary))))
         (prefix (if (> (length bytes) clutch--blob-text-preview-max-bytes)
                     (substring bytes 0 clutch--blob-text-preview-max-bytes)
                   bytes)))
    (cons (if (vectorp prefix) (apply #'unibyte-string (append prefix nil)) prefix)
          (if preview-p (clutch-db-value-preview-length val) (length bytes)))))

(defun clutch--blob-hexdump-lines (bytes limit)
  "Return hex dump lines for the first LIMIT bytes of BYTES."
  (let ((offset 0)
        lines)
    (while (< offset limit)
      (let* ((line-len (min 16 (- limit offset)))
             (hex-parts nil)
             (ascii-parts nil))
        (dotimes (i line-len)
          (let* ((b (aref bytes (+ offset i)))
                 (ch (if (and (>= b 32) (<= b 126)) b ?.)))
            (push (format "%02x" b) hex-parts)
            (push (char-to-string ch) ascii-parts)))
        (push (format "%08x  %-47s  |%s|"
                      offset
                      (mapconcat #'identity (nreverse hex-parts) " ")
                      (mapconcat #'identity (nreverse ascii-parts) ""))
              lines)
        (setq offset (+ offset line-len))))
    (nreverse lines)))

(defun clutch--blob-likely-text-p (bytes)
  "Return non-nil when BYTES appears mostly text-like within 512 bytes."
  (let* ((n (min (length bytes) 512))
         (printable 0))
    (if (= n 0)
        t
      (dotimes (i n)
        (let ((b (aref bytes i)))
          (when (or (and (>= b 32) (<= b 126))
                    (memq b '(9 10 13)))
            (setq printable (1+ printable)))))
      (>= (/ (float printable) n) 0.85))))

(defun clutch--blob-view-string (bytes size text-p)
  "Render BLOB prefix BYTES of total SIZE as text when TEXT-P, or hex."
  (let ((shown (if text-p (length bytes) (min 256 (length bytes)))))
    (concat
     (format "BLOB size: %d bytes\n\n" size)
     (if text-p
         (let ((preview (decode-coding-string bytes 'utf-8 t)))
           (concat "Text preview:\n"
                   (if (string-empty-p preview) "<empty>" preview)))
       (concat "Hex preview:\n"
               (mapconcat #'identity
                          (clutch--blob-hexdump-lines bytes shown)
                          "\n")))
     (when (< shown size)
       (format "\n\n... truncated, showing first %d bytes" shown)))))

(defun clutch--blob-view-spec (val quiet &optional hex)
  "Build the BLOB viewer for VAL, with a second format unless QUIET.
When HEX is non-nil, start with hexadecimal output."
  (pcase-let* ((`(,bytes . ,size) (clutch--blob-view-data val))
               (text-p (and (not hex) (clutch--blob-likely-text-p bytes))))
    (list :kind "BLOB" :content (clutch--blob-view-string bytes size text-p)
          :setup #'special-mode
          :alternate (unless quiet
                       (cons (clutch--blob-view-string bytes size (not text-p))
                             #'special-mode)))))

(defvar-local clutch--blob-view-switch nil
  "Function that switches the BLOB display in the current viewer.")

(defun clutch-blob-view-toggle ()
  "Switch between the BLOB's hexadecimal and text views."
  (interactive)
  (unless clutch--blob-view-switch
    (user-error "No alternate BLOB view"))
  (funcall clutch--blob-view-switch))

(define-minor-mode clutch-blob-view-toggle-mode
  "Switch between BLOB displays with \\[clutch-blob-view-toggle]."
  :group 'clutch
  :keymap '(("x" . clutch-blob-view-toggle)))

(defun clutch--setup-blob-view-switch (view alternate)
  "Activate VIEW and arrange for the same buffer to render ALTERNATE."
  (funcall (cdr view))
  (setq-local header-line-format
              (if header-line-format
                  (list header-line-format (clutch--status-separator)
                        "x  Toggle hex/text")
                " x  Toggle hex/text")
              clutch--blob-view-switch
              (lambda ()
                (clutch--render-view-buffer
                 (current-buffer) (car alternate)
                 (lambda () (clutch--setup-blob-view-switch alternate view)))))
  (clutch-blob-view-toggle-mode 1))

(defun clutch--json-view-kind (val blob-p)
  "Classify a JSON-like string VAL for the viewer.
Return `json' for valid JSON or `invalid-utf8' for bad UTF-8 in a BLOB.
BLOB-P indicates that VAL is a BLOB."
  (when (clutch--json-like-string-p val)
    (condition-case err
        (progn (ignore (json-parse-string val)) 'json)
      (json-utf8-decode-error
       (if blob-p 'invalid-utf8
         (signal (car err) (cdr err))))
      (json-parse-error
       ;; Emacs 29 reports invalid UTF-8 as a generic parse error.
       (when (and blob-p
                  (not (multibyte-string-p val))
                  (clutch--invalid-utf8-p val))
         'invalid-utf8)))))

(defun clutch--view-format-value (val)
  "Format VAL for value viewers."
  (or (when-let* ((placeholder (clutch--cell-placeholder-value val)))
        (propertize placeholder 'face 'clutch-null-face))
      (and (null val) (clutch--null-display-string))
      (clutch--format-value val)))

(defun clutch--view-spec (val col-def &optional quiet)
  "Return rendering spec for VAL with column metadata COL-DEF.
When QUIET is non-nil, suppress nonessential viewer messages."
  (let ((cat (plist-get col-def :type-category))
        (blob-p (clutch--blob-value-p val col-def))
        json-kind)
    (cond
     ((and (clutch-db-value-preview-p val)
           (clutch-db-value-preview-bytes val))
      (clutch--blob-view-spec val quiet))
     ((or (null val) (clutch--cell-placeholder-value val)
          (clutch-db-value-preview-p val))
      (list :kind "Value"
            :content (clutch--view-format-value val)
            :setup #'special-mode))
     ;; Raw BLOBs can be much larger than the structured text returned by
     ;; JDBC.  Keep parsing and rendering bounded for those byte strings.
     ((and (stringp val)
           (not (multibyte-string-p val))
           (> (length val) clutch--blob-structured-view-max-bytes)
           blob-p)
      (clutch--blob-view-spec
       val quiet (clutch--invalid-utf8-p val clutch--blob-text-preview-max-bytes)))
     ((or (eq cat 'json)
          (eq (setq json-kind (clutch--json-view-kind val blob-p)) 'json))
      (list :kind "JSON"
            :content (if (stringp val) val
                       (clutch--json-value-to-string val))
            :setup #'clutch--setup-json-view-buffer))
     ((clutch--xml-like-string-p val)
      (list :kind "XML"
            :content val
            :setup (lambda () (clutch--setup-xml-view-buffer val quiet))))
     (blob-p
      (clutch--blob-view-spec val quiet (eq json-kind 'invalid-utf8)))
     (t
      (list :kind "Value"
            :content (clutch--view-format-value val)
            :setup #'special-mode)))))

(defun clutch--dispatch-view (val col-def)
  "Open the appropriate viewer for VAL given column metadata COL-DEF."
  (let* ((spec (clutch--view-spec val col-def))
         (kind (plist-get spec :kind))
         (content (plist-get spec :content))
         (setup (plist-get spec :setup))
         (buffer-name
          (cdr (assoc kind '(("JSON" . "*clutch-json*")
                             ("XML" . "*clutch-xml*")
                             ("BLOB" . "*clutch-blob*")
                             ("Value" . "*clutch-value*")))))
         (alternate (plist-get spec :alternate)))
    (when (and (string= kind "JSON") (string-empty-p content))
      (user-error "No JSON value at point"))
    (when (and (member kind '("JSON" "XML"))
               (clutch--blob-value-p val col-def))
      ;; Decoded JDBC text has a separate, exact byte prefix.  Native
      ;; adapters can use the original unibyte value directly.
      (when-let* ((binary (and (stringp val)
                               (or (get-text-property 0 'clutch-blob-preview val)
                                   (unless (multibyte-string-p val) val)))))
        (pcase-let ((`(,bytes . ,size) (clutch--blob-view-data binary)))
          (setq alternate
                (cons (clutch--blob-view-string bytes size nil) #'special-mode)))))
    (clutch--view-in-buffer
     content buffer-name
     (if alternate
         (lambda () (clutch--setup-blob-view-switch (cons content setup) alternate))
       setup))))

(defun clutch--cell-preview-context ()
  "Return the cell preview context at point, or nil."
  (when (and (not clutch-refine-mode)
             (or (derived-mode-p 'clutch-result-mode)
                 (derived-mode-p 'clutch-record-mode)))
    (when-let* (((get-text-property (point) 'clutch-cell-truncated))
                (cell (clutch--cell-at-point)))
      (pcase-let* ((`(,ridx ,cidx ,value) cell)
                   (column-defs
                    (if (derived-mode-p 'clutch-result-mode)
                        clutch--result-column-defs
                      (and (buffer-live-p clutch-record--result-buffer)
                           (buffer-local-value
                            'clutch--result-column-defs
                            clutch-record--result-buffer))))
                   (column-def (nth cidx column-defs)))
        (list :row-index ridx
              :column-index cidx
              :cell-id (list (buffer-chars-modified-tick) ridx cidx)
              :value value
              :column-def column-def)))))

(defun clutch--cell-preview-supported-p (window)
  "Return non-nil when WINDOW can host a child-frame preview."
  (and (window-live-p window)
       (display-graphic-p (window-frame window))))

(defun clutch--cell-preview-size-limits (parent preview)
  "Return fit limits for PREVIEW relative to PARENT.
The result is suitable for function `fit-frame-to-buffer'."
  (let* ((configured-width (car-safe clutch-cell-preview-max-size))
         (configured-height (cdr-safe clutch-cell-preview-max-size))
         (width-ratio (if (and (numberp configured-width)
                               (> configured-width 0)
                               (<= configured-width 1))
                          configured-width
                        0.65))
         (height-ratio (if (and (numberp configured-height)
                                (> configured-height 0)
                                (<= configured-height 1))
                           configured-height
                         0.45))
         (max-width (max 1 (floor (/ (* (frame-text-width parent) width-ratio)
                                     (max 1 (frame-char-width preview))))))
         (max-height
          (max 1 (floor (/ (* (frame-text-height parent) height-ratio)
                           (max 1 (window-default-line-height
                                   (frame-root-window preview))))))))
    (list max-height 1 max-width 1)))

(defun clutch--cell-preview-layout-signature (parent preview)
  "Return the geometry inputs controlling PREVIEW under PARENT."
  (list (frame-text-width parent)
        (frame-text-height parent)
        (frame-char-width preview)
        (window-default-line-height (frame-root-window preview))
        (copy-tree clutch-cell-preview-max-size)))

(defun clutch--cell-preview-colors (parent)
  "Return distinct theme-relative background, foreground, and border colors.
PARENT supplies the active frame's default face colors."
  (let* ((raw-background (face-background 'default parent t))
         (background
          (if (and (stringp raw-background)
                   (color-name-to-rgb raw-background))
              raw-background
            (if (eq (frame-parameter parent 'background-mode) 'dark)
                "#202020"
              "#ffffff")))
         (raw-foreground (face-foreground 'default parent t))
         (dark (color-dark-p (color-name-to-rgb background))))
    (list (if dark
              (color-lighten-name background 10)
            (color-darken-name background 6))
          (if (and (stringp raw-foreground)
                   (color-name-to-rgb raw-foreground))
              raw-foreground
            (if dark "#f2f2f2" "#202020"))
          (if dark
              (color-lighten-name background 32)
            (color-darken-name background 28)))))

(defun clutch--make-cell-preview-frame (buffer parent)
  "Create a hidden child frame showing BUFFER under PARENT.
Return nil when the current graphical display cannot create one."
  (pcase-let* ((window-min-height 1)
               (window-min-width 1)
               (`(,background ,foreground ,border)
                (clutch--cell-preview-colors parent))
               (parameters
                `((name . "clutch-cell-preview")
                  (title . "Clutch cell preview")
                  (parent-frame . ,parent)
                  (minibuffer . ,(minibuffer-window parent))
                  (visibility . nil)
                  (fullscreen . nil)
                  (no-accept-focus . t)
                  (no-focus-on-map . t)
                  (no-other-frame . t)
                  (skip-taskbar . t)
                  (unsplittable . t)
                  (undecorated . t)
                  (menu-bar-lines . 0)
                  (tool-bar-lines . 0)
                  (tab-bar-lines . 0)
                  (line-spacing . 0)
                  (vertical-scroll-bars . nil)
                  (horizontal-scroll-bars . nil)
                  (left-fringe . 6)
                  (right-fringe . 6)
                  (border-width . 1)
                  (border-color . ,border)
                  (internal-border-width . 0)
                  (child-frame-border-width . 1)
                  (child-frame-border-color . ,border)
                  (fit-frame-to-buffer-margins . (0 0 0 0))
                  (cursor-type . nil)
                  (no-special-glyphs . t)
                  (width . 1)
                  (height . 1)
                  (desktop-dont-save . t)
                  (background-color . ,background)
                  (foreground-color . ,foreground)))
               (frame nil))
    (when-let* ((font (frame-parameter parent 'font)))
      (push `(font . ,font) parameters))
    (condition-case nil
        (progn
          (setq frame (let ((after-make-frame-functions nil))
                        (with-current-buffer buffer
                          (make-frame parameters))))
          (set-face-background 'fringe background frame)
          (let ((window (frame-root-window frame)))
            (set-window-buffer window buffer)
            (set-window-parameter window 'mode-line-format 'none)
            (set-window-parameter window 'header-line-format 'none)
            (set-window-parameter window 'no-other-window t)
            (set-window-dedicated-p window t))
          frame)
      (error
       (when (frame-live-p frame)
         (ignore-errors (delete-frame frame t)))
       nil))))

(defun clutch--fit-cell-preview-frame (frame)
  "Fit child FRAME to its content within the configured maximum size."
  (pcase-let* ((parent (frame-parent frame))
               (`(,max-height ,min-height ,max-width ,min-width)
                (clutch--cell-preview-size-limits parent frame))
               (frame-resize-pixelwise t)
               (window-min-height 1)
               (window-min-width 1))
    (fit-frame-to-buffer frame max-height min-height max-width min-width)))

(defun clutch--cell-preview-coordinates
    (point-x point-y line-height preview-width preview-height parent-width bottom)
  "Return child-frame coordinates near POINT-X and POINT-Y.
LINE-HEIGHT, PREVIEW-WIDTH, and PREVIEW-HEIGHT describe the line and preview.
PARENT-WIDTH and BOTTOM delimit the usable parent-frame area."
  (let* ((gap 6)
         (below (+ point-y line-height gap))
         (above (- point-y preview-height gap))
         (x (min (max gap point-x)
                 (max gap (- parent-width preview-width gap))))
         (y (if (<= (+ below preview-height gap) bottom)
                below
              (max gap above))))
    (cons x y)))

(defun clutch--position-cell-preview-frame (frame source-window)
  "Place child FRAME next to point in SOURCE-WINDOW without covering its line."
  (when-let* ((position (posn-at-point nil source-window))
              (xy (posn-x-y position)))
    (let* ((parent (window-frame source-window))
           (edges (window-inside-pixel-edges source-window))
           (line-height (window-default-line-height source-window))
           (point-x (+ (nth 0 edges) (or (car xy) 0)))
           (point-y (+ (nth 1 edges) (or (cdr xy) 0)))
           (preview-width (frame-pixel-width frame))
           (preview-height (frame-pixel-height frame))
           (parent-width (frame-pixel-width parent))
           (minibuffer (minibuffer-window parent))
           (bottom (if (window-live-p minibuffer)
                       (window-pixel-top minibuffer)
                     (frame-pixel-height parent)))
           (coordinates
            (clutch--cell-preview-coordinates
             point-x point-y line-height preview-width preview-height
             parent-width bottom)))
      (set-frame-position frame (car coordinates) (cdr coordinates)))))

(defun clutch--cancel-cell-preview-timer ()
  "Cancel the pending cell preview render in the current buffer."
  (when clutch--cell-preview-timer
    (cancel-timer clutch--cell-preview-timer)
    (setq clutch--cell-preview-timer nil)))

(defun clutch--close-cell-preview ()
  "Close the active child-frame cell preview and remove its global hook."
  (let* ((state clutch--cell-preview-state)
         (source (plist-get state :source-buffer))
         (buffer (plist-get state :buffer))
         (frame (plist-get state :frame)))
    (setq clutch--cell-preview-state nil)
    (remove-hook 'post-command-hook #'clutch--cell-preview-lifecycle-post-command)
    (remove-hook 'window-size-change-functions
                 #'clutch--cell-preview-window-size-change)
    (when (buffer-live-p source)
      (with-current-buffer source
        (clutch--cancel-cell-preview-timer)))
    (when (frame-live-p frame)
      (ignore-errors (delete-frame frame t)))
    (when (and (buffer-live-p buffer)
               (not (eq buffer (current-buffer))))
      (kill-buffer buffer))))

(defun clutch--render-cell-preview (context)
  "Render cell preview CONTEXT into the active child frame."
  (let* ((state clutch--cell-preview-state)
         (buffer (plist-get state :buffer))
         (frame (plist-get state :frame)))
    (let ((spec (clutch--view-spec (plist-get context :value)
                                   (plist-get context :column-def)
                                   t)))
      (clutch--render-view-buffer buffer (plist-get spec :content)
                                  (plist-get spec :setup))
      (with-current-buffer buffer
        (setq-local mode-line-format nil
                    header-line-format nil
                    truncate-lines nil
                    word-wrap t
                    display-line-numbers nil
                    cursor-type nil)
        ;; Viewer setup changes major mode, so reinstall this local cleanup.
        (add-hook 'kill-buffer-hook #'clutch--close-cell-preview nil t)
        (font-lock-ensure (point-min) (point-max)))
      (let ((window (frame-root-window frame)))
        (set-window-buffer window buffer)
        (set-window-point window (point-min)))
      (clutch--fit-cell-preview-frame frame)
      (clutch--position-cell-preview-frame
       frame (plist-get state :source-window))
      (setf (plist-get clutch--cell-preview-state :cell-id)
            (plist-get context :cell-id)
            (plist-get clutch--cell-preview-state :layout-signature)
            (clutch--cell-preview-layout-signature (frame-parent frame) frame))
      (make-frame-visible frame))))

(defun clutch--cell-preview-source-valid-p (source source-window)
  "Return non-nil when SOURCE in SOURCE-WINDOW should keep its preview."
  (and (buffer-live-p source)
       (window-live-p source-window)
       (eq source-window (selected-window))
       (eq source (window-buffer source-window))
       (with-current-buffer source
         (and (eq clutch-cell-preview-style 'child-frame)
              (or (derived-mode-p 'clutch-result-mode)
                  (derived-mode-p 'clutch-record-mode))))))

(defun clutch--cell-preview-lifecycle-post-command ()
  "Close the active cell preview after leaving its source window."
  (let* ((state clutch--cell-preview-state)
         (source (plist-get state :source-buffer))
         (source-window (plist-get state :source-window))
         (buffer (plist-get state :buffer))
         (frame (plist-get state :frame)))
    (unless (and (clutch--cell-preview-source-valid-p source source-window)
                 (buffer-live-p buffer)
                 (frame-live-p frame))
      (clutch--close-cell-preview))))

(defun clutch--cell-preview-window-size-change (changed-frame)
  "Reschedule the active preview when CHANGED-FRAME is its parent."
  (let* ((state clutch--cell-preview-state)
         (source (plist-get state :source-buffer))
         (source-window (plist-get state :source-window)))
    (cond
     ((and state (not (window-live-p source-window)))
      (clutch--close-cell-preview))
     ((and state
           (eq changed-frame (window-frame source-window)))
      (with-current-buffer source
        (clutch--cancel-cell-preview-timer)
        (setq clutch--cell-preview-timer
              (run-with-idle-timer
               0.1 nil
               (lambda (buffer)
                 (when (buffer-live-p buffer)
                   (with-current-buffer buffer
                     (setq clutch--cell-preview-timer nil)
                     (clutch--schedule-cell-preview))))
               source)))))))

(defun clutch--open-cell-preview (source source-window context)
  "Open a child-frame preview for CONTEXT from SOURCE in SOURCE-WINDOW."
  (let* ((buffer (get-buffer-create " *clutch-cell-preview*"))
         (frame (clutch--make-cell-preview-frame
                 buffer (window-frame source-window)))
         success)
    (if (not frame)
        (progn
          (kill-buffer buffer)
          nil)
      (unwind-protect
          (progn
            (setq clutch--cell-preview-state
                  (list :source-buffer source
                        :source-window source-window
                        :buffer buffer
                        :frame frame
                        :cell-id nil))
            (add-hook 'post-command-hook
                      #'clutch--cell-preview-lifecycle-post-command)
            (add-hook 'window-size-change-functions
                      #'clutch--cell-preview-window-size-change)
            (clutch--render-cell-preview context)
            (setq success t))
        (unless success
          (clutch--close-cell-preview)))
      success)))

(defun clutch--show-scheduled-cell-preview
    (source source-window row-index column-index)
  "Render SOURCE's scheduled cell in SOURCE-WINDOW.
ROW-INDEX and COLUMN-INDEX reject a stale idle callback after point moves."
  (when (buffer-live-p source)
    (with-current-buffer source
      (setq clutch--cell-preview-timer nil)
      (when (and (clutch--cell-preview-source-valid-p source source-window)
                 (clutch--cell-preview-supported-p source-window))
        (when-let* ((context (clutch--cell-preview-context))
                    ((= row-index (plist-get context :row-index)))
                    ((= column-index (plist-get context :column-index))))
          (condition-case err
              (let ((state clutch--cell-preview-state))
                (if (and (eq source (plist-get state :source-buffer))
                         (eq source-window (plist-get state :source-window))
                         (buffer-live-p (plist-get state :buffer))
                         (frame-live-p (plist-get state :frame)))
                    (clutch--render-cell-preview context)
                  (clutch--close-cell-preview)
                  (clutch--open-cell-preview source source-window context)))
            (quit
             (clutch--close-cell-preview)
             (signal (car err) (cdr err)))
            (error (clutch--close-cell-preview))))))))

(defun clutch--schedule-cell-preview ()
  "Schedule a coalesced preview update for the cell at point."
  (let* ((source (current-buffer))
         (source-window (selected-window))
         (available
          (and (eq clutch-cell-preview-style 'child-frame)
               (clutch--cell-preview-supported-p source-window)))
         (context (and available (clutch--cell-preview-context))))
    (cond
     ((not available)
      (clutch--cancel-cell-preview-timer)
      (when (eq source (plist-get clutch--cell-preview-state :source-buffer))
        (clutch--close-cell-preview)))
     ((not context)
      (clutch--cancel-cell-preview-timer)
      (when (eq source (plist-get clutch--cell-preview-state :source-buffer))
        (when-let* ((frame (plist-get clutch--cell-preview-state :frame))
                    ((frame-live-p frame)))
          (make-frame-invisible frame))))
     (t
      (let* ((state clutch--cell-preview-state)
             (same-source
              (and (eq source (plist-get state :source-buffer))
                   (eq source-window (plist-get state :source-window))))
             (same-cell
              (and same-source
                   (equal (plist-get context :cell-id)
                          (plist-get state :cell-id)))))
        (unless (or (null state) same-source)
          (clutch--close-cell-preview)
          (setq state nil))
        (clutch--cancel-cell-preview-timer)
        (unless same-cell
          (when-let* ((frame (plist-get state :frame))
                      ((frame-live-p frame)))
            (make-frame-invisible frame)))
        (if (and same-cell
                 (buffer-live-p (plist-get state :buffer))
                 (frame-live-p (plist-get state :frame)))
            (condition-case nil
                (let* ((frame (plist-get state :frame))
                       (layout (clutch--cell-preview-layout-signature
                                (frame-parent frame) frame)))
                  (unless (equal layout (plist-get state :layout-signature))
                    (clutch--fit-cell-preview-frame frame)
                    (setf (plist-get clutch--cell-preview-state
                                     :layout-signature)
                          layout))
                  (clutch--position-cell-preview-frame frame source-window)
                  (make-frame-visible frame))
              (error (clutch--close-cell-preview)))
          ;; The idle delay collapses rapid navigation into one render.
          (setq clutch--cell-preview-timer
                (run-with-idle-timer
                 clutch-cell-preview-delay nil #'clutch--show-scheduled-cell-preview
                 source source-window
                 (plist-get context :row-index)
                 (plist-get context :column-index)))))))))

(defun clutch--cleanup-cell-preview ()
  "Cancel this buffer's pending preview and close one it owns."
  (clutch--cancel-cell-preview-timer)
  (when (eq (current-buffer)
            (plist-get clutch--cell-preview-state :source-buffer))
    (clutch--close-cell-preview)))

;;;###autoload
(defun clutch-result-view-value ()
  "Display the cell value at point in an appropriate pop-up buffer.
Selects JSON, XML, or binary string view based on column type and content."
  (interactive)
  (pcase-let ((`(,_ridx ,cidx ,val) (or (clutch--cell-at-point)
                                         (user-error "No cell at point"))))
    (clutch--dispatch-view val (nth cidx clutch--result-column-defs))))

;;;###autoload
(defun clutch-result-shell-command-on-cell (command)
  "Pipe the cell value at point through shell COMMAND and display the output."
  (interactive "sShell command on cell: ")
  (pcase-let ((`(,_ridx ,_cidx ,val) (or (clutch--cell-at-point)
                                          (user-error "No cell at point"))))
    (let ((input (clutch--format-value val)))
      (clutch--view-in-buffer
       (with-temp-buffer
         (insert input)
         (shell-command-on-region (point-min) (point-max) command t t)
         (buffer-string))
       "*clutch-shell-output*"
       #'special-mode))))

;;;; SQL and document copy builders

(defconst clutch--insert-placeholder-table "MY_TABLE"
  "Placeholder target table for INSERT copy/export without a known destination.")

(defun clutch-result--insert-selection (indices)
  "Plan an INSERT for INDICES as a SQL prefix and (column . index) pairs."
  (let* ((conn clutch-connection)
         (table (clutch--result-source-key))
         (defs (mapcar (lambda (i) (nth i clutch--result-column-defs)) indices))
         (labels (clutch--column-names-for-indices indices))
         (origins (cl-mapcar (lambda (def label)
                               (if (plist-member def :source-column) (plist-get def :source-column) label))
                             defs labels))
         (known (and table (not (memq nil origins))))
         (target (if known
                     (clutch-result--insert-target conn table (or clutch--base-query clutch--last-query))
                   (clutch-db-escape-identifier conn clutch--insert-placeholder-table)))
         (seen (make-hash-table :test #'equal)))
    (when (and known (cdr (delete-dups (copy-sequence origins))))
      (clutch-result--bind-source-columns defs target))
    (let* ((columns (cl-loop for def in defs for label in labels for i in indices
                             for name = (if known (or (plist-get def :source-column) label) label)
                             unless (and known (gethash name seen))
                             collect (cons name i) and do (puthash name t seen)))
           (column-list (mapconcat (lambda (col) (clutch-db-escape-identifier conn (car col)))
                                   columns ", ")))
      (cons (format "INSERT INTO %s (%s) VALUES " target column-list) columns))))

(defun clutch-result--build-insert-statements-for-rows (rows col-indices &optional selection)
  "Return INSERT statements for ROWS using COL-INDICES or a prepared SELECTION."
  (let* ((conn clutch-connection)
         (table (clutch--result-source-key))
         (selection (or selection (and rows (clutch-result--insert-selection col-indices)))))
    (cl-loop for row in rows
             for vals = (cl-loop for (name . index) in (cdr selection)
                                 collect (clutch-result--typed-param-for-column
                                          table name (nth index row) index))
             collect (format "%s(%s);" (car selection)
                             (mapconcat
                              (lambda (param)
                                (clutch-db-value-to-literal
                                 conn param #'clutch--format-value))
                              vals ", ")))))

(defun clutch-result--selected-update-col-indices (row-identity col-indices op)
  "Return writable update column indices from ROW-IDENTITY, COL-INDICES, and OP.
Hidden identity columns are excluded.  Primary-key source columns are excluded
to preserve the existing copy/export UPDATE behavior."
  (let* ((pk-source-indices
          (and (eq (plist-get row-identity :kind) 'primary-key)
               (or (plist-get row-identity :source-indices)
                   (plist-get row-identity :indices))))
         (set-col-indices
          (cl-loop for cidx in col-indices
                   unless (or (plist-get (nth cidx clutch--result-column-defs)
                                         :hidden)
                              (memq cidx pk-source-indices)
                              (and (eq (plist-get row-identity :kind) 'primary-key)
                                   (member (plist-get (nth cidx clutch--result-column-defs) :source-column)
                                           (plist-get row-identity :columns))))
                   collect cidx)))
    (unless set-col-indices
      (user-error "Cannot %s: no writable source columns selected" op))
    set-col-indices))

(defun clutch-result--build-update-statements-for-rows (rows col-indices op)
  "Return UPDATE preview statements for ROWS using COL-INDICES.
OP is a short operation description used in user-facing error messages."
  (let* ((table (clutch--result-source-table-or-user-error op))
         (row-identity (clutch-result--row-identity-or-user-error table op))
         (key (clutch--result-source-key))
         (details (clutch-result--source-column-details key op col-indices))
         (columns (clutch-result--update-source-columns
                   key
                   (clutch-result--selected-update-col-indices
                    row-identity col-indices op)
                   op details))
         statements)
    (dolist (row rows)
      (let* ((identity-vec (clutch-db-row-identity-values
                            row row-identity))
             (edits (cl-loop for (cidx . _) in columns
                             collect (cons cidx (nth cidx row)))))
        (push (clutch-result--build-update-stmt
               table identity-vec edits row-identity columns)
              statements)))
    (clutch-result--render-statements (nreverse statements))))

(defconst clutch--result-export-kinds
  '((csv . (:content clutch--export-csv-content
            :file-prompt "Export CSV to file: "
            :default-file "export.csv"
            :copy-message "Copied %d row%s as CSV"
            :file-message "Exported %d row%s to %s (%s)"
            :file-coding delimited))
    (tsv . (:content clutch--export-tsv-content
            :file-prompt "Export TSV to file: "
            :default-file "export.tsv"
            :copy-message "Copied %d row%s as TSV"
            :file-message "Exported %d row%s to %s (%s)"
            :file-coding delimited))
    (insert . (:action export-insert
               :content clutch--export-insert-content
               :file-prompt "Export SQL to file: "
               :default-file "export.sql"
               :copy-message "Copied %d row%s as INSERT SQL"
               :file-message "Exported %d row%s as INSERT SQL to %s"))
    (update . (:action export-update
               :content clutch--export-update-content
               :file-prompt "Export SQL to file: "
               :default-file "export.sql"
               :copy-message "Copied %d row%s as UPDATE SQL"
               :file-message "Exported %d row%s as UPDATE SQL to %s"))
    (document-insert-many . (:action export-document-insert-many
                             :content clutch--export-document-insert-many-content
                             :file-prompt "Export document helper to file: "
                             :default-file "documents.txt"
                             :copy-message "Copied %d document%s as native insert-many helper"
                             :file-message "Exported %d document%s as native insert-many helper to %s")))
  "Result export behavior keyed by logical export kind.")

(defun clutch-result--export-kind-available-p (kind)
  "Return non-nil when export KIND is available in the current result."
  (when-let* ((spec (cdr (assq kind clutch--result-export-kinds))))
    (if-let* ((action (plist-get spec :action)))
        (clutch-result--action-supported-p action)
      t)))

(defun clutch-result--copy-lines (kind rows col-indices &optional omit-header)
  "Return copy output lines for KIND using ROWS and COL-INDICES.
When OMIT-HEADER is non-nil, omit headers from tabular formats."
  (unless (memq kind '(csv tsv))
    (dolist (row rows)
      (dolist (cidx col-indices)
        (clutch-db-require-complete-value (nth cidx row)))))
  (let ((lines
         (pcase kind
           ((or 'csv 'tsv)
            (clutch--delimited-lines-for-rows
             rows (clutch--column-names-for-indices col-indices)
             (if (eq kind 'tsv) ?\t clutch-csv-delimiter) col-indices omit-header))
           ('org-table (clutch--org-table-lines-for-rows rows col-indices))
           ('insert
            (clutch-result--build-insert-statements-for-rows rows col-indices))
           ('update
            (clutch-result--build-update-statements-for-rows
             rows col-indices "copy UPDATE SQL"))
           ((or 'document-insert-one 'document-insert-many
                'document-replace-one 'document-delete-one
                'document-update-one-set)
            (let* ((action (plist-get (clutch-result--action-requirement kind)
                                      :mutation))
                   (op (format "copy %s" kind))
                   (collection (clutch-result--document-source-collection op))
                   (documents (clutch-result--document-source-documents rows op))
                   (fields (when (eq action 'update-one-set)
                             (clutch--column-names-for-indices col-indices))))
              (clutch-result--require-action kind op)
              (clutch-db-document-mutation-snippets
               clutch-connection action collection documents fields))))))
    (if (and omit-header (eq kind 'org-table))
        (cddr lines)
      lines)))

(defun clutch-result--copy-rows (kind &optional rect omit-header)
  "Copy selected rows as KIND using optional RECT.
When OMIT-HEADER is non-nil, omit headers from tabular formats."
  (let* ((selection (or rect (clutch-result--selection-rect)))
         (indices (car selection))
         (col-indices (cdr selection))
         (rows (clutch-result--rows-for-display-indices indices))
         (lines (clutch-result--copy-lines
                 kind rows col-indices omit-header)))
    (kill-new (mapconcat #'identity lines "\n"))
    (deactivate-mark)
    (pcase kind
      ((or 'tsv 'csv 'org-table)
       (message "Copied %s row%s as %s (%s col%s)"
                (clutch--message-count (length indices))
                (if (= (length indices) 1) "" "s")
                (clutch--message-keyword
                 (pcase kind
                   ('tsv "TSV")
                   ('csv "CSV")
                   ('org-table "Org table")))
                (clutch--message-count (length col-indices))
                (if (= (length col-indices) 1) "" "s")))
      ((or 'insert 'update)
       (let ((op (upcase (symbol-name kind))))
         (message "Copied %s %s statement%s (%s col%s selected)"
                  (clutch--message-count (length lines))
                  (clutch--message-keyword op)
                  (if (= (length lines) 1) "" "s")
                  (clutch--message-count (length col-indices))
                  (if (= (length col-indices) 1) "" "s"))))
      ((or 'document-insert-one 'document-insert-many
           'document-replace-one 'document-delete-one
           'document-update-one-set)
       (message "Copied %s document helper snippet%s"
                (clutch--message-count (length lines))
                (if (= (length lines) 1) "" "s"))))))

(defun clutch--delimited-escape (val delimiter)
  "Return VAL escaped for text separated by DELIMITER.
SQL NULL becomes `clutch-export-null-value-text', and text matching it
is quoted."
  (let ((s (clutch--format-value (clutch-db-require-complete-value val))))
    (cond
     ((null val) clutch-export-null-value-text)
     ((or (equal s clutch-export-null-value-text)
          (string-match-p "[\"\r\n]" s)
          (string-match-p (regexp-quote (char-to-string delimiter)) s))
      (format "\"%s\"" (replace-regexp-in-string "\"" "\"\"" s)))
     (t s))))

(defun clutch--delimited-lines-for-rows
    (rows columns delimiter &optional col-indices omit-header)
  "Return delimited lines for ROWS with header COLUMNS, using DELIMITER.
COL-INDICES selects the cells in each row in header order.  By default,
use the first (length COLUMNS) cells.  OMIT-HEADER skips column labels."
  (let* ((separator (char-to-string delimiter))
         (col-indices (or col-indices (number-sequence 0 (1- (length columns)))))
         (lines (cl-loop for row in rows
                         for values = (vconcat row)
                         for vals = (mapcar (lambda (i)
                                              (and (< i (length values))
                                                   (aref values i)))
                                            col-indices)
                         collect (mapconcat
                                  (lambda (val) (clutch--delimited-escape val delimiter))
                                  vals separator))))
    (if omit-header
        lines
      (cons (mapconcat (lambda (val) (clutch--delimited-escape val delimiter))
                       columns separator)
            lines))))

(defun clutch--org-table-lines-for-rows (rows col-indices)
  "Return aligned Org table lines for ROWS using COL-INDICES."
  (cl-labels
      ((cell (val)
         (let ((s (clutch--format-value val)))
           (setq s (replace-regexp-in-string "[\r\n]+" "\\\\n" s))
           (string-replace "|" "\\vert" s)))
       (table-row (values widths numeric-cols &optional header)
         (format "| %s |"
                 (mapconcat
                  #'identity
                  (cl-mapcar
                   (lambda (text width numericp)
                     (let ((pad (make-string
                                 (max 0 (- width (string-width text)))
                                 ?\s)))
                       (if (and numericp (not header))
                           (concat pad text)
                         (concat text pad))))
                   values widths numeric-cols)
                  " | "))))
    (let* ((col-names (clutch--column-names-for-indices col-indices))
           (numeric-cols
            (mapcar (lambda (i)
                      (eq (plist-get (nth i clutch--result-column-defs)
                                     :type-category)
                          'numeric))
                    col-indices))
           (data-rows
            (cl-loop for row in rows
                     for values = (vconcat row)
                     collect (mapcar (lambda (i)
                                       (and (< i (length values)) (aref values i)))
                                     col-indices)))
           (table-rows
            (cons (mapcar #'cell col-names)
                  (cl-loop for row in data-rows
                           collect (mapcar #'cell row))))
           (widths
            (let ((width-vector (make-vector (length col-indices) 3)))
              (dolist (row table-rows)
                (cl-loop for text in row for i from 0
                         do (aset width-vector i
                                  (max (aref width-vector i)
                                       (string-width text)))))
              (append width-vector nil)))
           (separator
            (format "|%s|"
                    (mapconcat (lambda (width)
                                 (make-string (+ width 2) ?-))
                               widths "+"))))
      (cons (table-row (car table-rows) widths numeric-cols t)
            (cons separator
                  (cl-loop for row in (cdr table-rows)
                           collect (table-row row widths numeric-cols)))))))

;;;; Export commands

(defun clutch-result--export-kind (kind)
  "Export all result rows as KIND using the active Transient options."
  (let* ((args (transient-args 'clutch-result-export))
         (destination
          (if (transient-arg-value "--file" args) 'file 'clipboard))
         (omit-header
          (and (memq kind '(csv tsv))
               (transient-arg-value "--no-header" args))))
    (clutch--export-result kind destination omit-header)))

(defun clutch-result--export-tsv ()
  "Export all result rows as TSV using the active Transient options."
  (interactive)
  (clutch-result--export-kind 'tsv))

(defun clutch-result--export-csv ()
  "Export all result rows as CSV using the active Transient options."
  (interactive)
  (clutch-result--export-kind 'csv))

(defun clutch-result--export-insert ()
  "Export all result rows as INSERT SQL using the active Transient options."
  (interactive)
  (clutch-result--export-kind 'insert))

(defun clutch-result--export-update ()
  "Export all result rows as UPDATE SQL using the active Transient options."
  (interactive)
  (clutch-result--export-kind 'update))

(defun clutch-result--export-document-insert-many ()
  "Export all rows as a document insert-many helper."
  (interactive)
  (clutch-result--export-kind 'document-insert-many))

(defun clutch-result--export-scope-description ()
  "Describe the data scope for the current export menu."
  (if clutch--filter-pattern
      "Export all result rows (ignores local filter)"
    "Export all result rows"))

;;;###autoload (autoload 'clutch-result-export "clutch-result" nil t)
(transient-define-prefix clutch-result-export ()
  "Export all rows from the current result.
Header applies to CSV and TSV and defaults to Yes.  Destination defaults
to Clipboard; switch it to File before choosing an export format."
  [:description clutch-result--export-scope-description
   :pad-keys t
   ("-h" "Header" "--no-header"
    :class clutch--transient-yes-no-switch
    :inverted t
    :format " %k %d %v")
   ("-f" "Destination" "--file"
    :class clutch--transient-copy-file-switch
    :format " %k %d %v")]
  ["Export as"
   :pad-keys t
   ("t" "TSV"        clutch-result--export-tsv)
   ("c" "CSV"        clutch-result--export-csv)
   ("i" "INSERT SQL" clutch-result--export-insert
    :if (lambda () (clutch-result--export-kind-available-p 'insert)))
   ("u" "UPDATE SQL" clutch-result--export-update
    :if (lambda () (clutch-result--export-kind-available-p 'update)))]
  ["Document helper"
   :pad-keys t
   :if (lambda ()
         (clutch-result--export-kind-available-p 'document-insert-many))
   ("M" "Insert many" clutch-result--export-document-insert-many)])

(defun clutch--export-delimited-content
    (rows columns delimiter &optional omit-header col-indices)
  "Return export text for ROWS and COLUMNS separated by DELIMITER.
COL-INDICES selects the cells in header order, defaulting to the leading cells.
When OMIT-HEADER is non-nil, omit the column header."
  (let ((lines (clutch--delimited-lines-for-rows
                rows columns delimiter col-indices omit-header)))
    (if lines
        (concat (mapconcat #'identity lines "\n") "\n")
      "")))

(defun clutch--export-csv-content (rows columns &optional omit-header col-indices)
  "Return CSV text for ROWS with header COLUMNS.
Pass OMIT-HEADER and COL-INDICES to the delimited formatter."
  (clutch--export-delimited-content rows columns clutch-csv-delimiter
                                  omit-header col-indices))

(defun clutch--export-tsv-content (rows columns &optional omit-header col-indices)
  "Return TSV text for ROWS with header COLUMNS.
Pass OMIT-HEADER and COL-INDICES to the delimited formatter."
  (clutch--export-delimited-content rows columns ?\t omit-header col-indices))

(defconst clutch--delimited-export-coding-choices
  '(("utf-8-bom" . utf-8-with-signature)
    ("utf-8" . utf-8)
    ("gbk" . gbk)
    ("cp936" . cp936))
  "Alist of delimited export coding labels to coding systems.")

(defun clutch--read-delimited-export-coding-system (kind)
  "Read coding system for delimited file export of KIND."
  (let* ((choices clutch--delimited-export-coding-choices)
         (default (if (coding-system-p clutch-csv-export-default-coding-system)
                      clutch-csv-export-default-coding-system
                    'utf-8-with-signature))
         (default-label (car (rassoc default choices)))
         (label (completing-read
                 (format "%s encoding (default %s): "
                         (upcase (symbol-name kind))
                         (or default-label (symbol-name default)))
                 (mapcar #'car choices) nil t nil nil default-label)))
    (or (cdr (assoc label choices)) default)))

(defun clutch-result--export-page-size ()
  "Return the configured positive export page size."
  (unless (and (integerp clutch-export-page-size)
               (> clutch-export-page-size 0))
    (user-error "Export page size must be a positive integer"))
  clutch-export-page-size)

(defun clutch-result--emit-export-batches (rows size function)
  "Call FUNCTION with ROWS in batches of SIZE, or once with nil for none.
Each batch has its own list spine."
  (if rows
      (cl-loop for tail on rows
               by (lambda (rest) (nthcdr size rest))
               do (funcall function (seq-take tail size)))
    (funcall function nil)))

(defun clutch-result--stream-consumer (function)
  "Call FUNCTION in the query buffer while it still owns the running query."
  (let ((buffer (current-buffer)) (conn clutch-connection))
    (cl-labels ((stopped ()
                  (cond ((not (buffer-live-p buffer)) (error "Query stopped: its buffer was killed"))
                        ((not (eq conn (buffer-local-value 'clutch-connection buffer)))
                         (error "Query stopped: its buffer's connection changed"))
                        (t (plist-get (gethash conn clutch--running-queries) :cancelling)))))
      (lambda (&rest args)
        (if (stopped) 'stop
          (with-current-buffer buffer (apply function args))
          (when (stopped) 'stop))))))

(defun clutch-result--map-export-batches (function done &optional stream)
  "Call FUNCTION with each bounded export batch, then DONE.
Call FUNCTION once with nil for an empty result.  Each batch has its own
list spine, so consumers may collect batches without mutating cached
rows.  DONE gets nil after the last batch, or the error that stopped the
export.  Pages are fetched without blocking, as statements run, so DONE
may run after this function returns.  Non-nil STREAM also allows the backend to
deliver decoded rows from one execution when no grid sort is pending."
  (clutch--ensure-connection)
  (let* ((effective-sql (clutch-result--effective-query))
         (page-size (clutch-result--export-page-size)))
    (cl-labels ((emit (rows &optional _columns)
                  (clutch-result--emit-export-batches rows page-size function)))
      (if (or (null effective-sql)
              (not (clutch-result--server-pageable-p)))
          (progn
            (emit clutch--result-rows)
            (funcall done nil))
        (clutch-result--refuse-if-moved)
        (let ((query (clutch-result--effective-query (plist-get clutch--result-query-prep :sql))))
          (clutch-result--read-query-batches
           effective-sql query
           (and clutch--base-query
                (or clutch--order-by
                    (not (clutch-db-sql-has-top-level-row-limit-p
                          effective-sql
                          (clutch-db-connection-sql-dialect clutch-connection))))
                page-size)
           #'emit done
           (and stream (not clutch--order-by) 'rows)))))))

(defconst clutch-result--export-gc-threshold (* 32 1024 1024)
  "Garbage collection threshold in bytes while an export runs.
At Emacs's default threshold, collection took most of the time of a large
export.  This keeps it to a few percent for some 35 MB more memory.")

(defconst clutch-result--export-read-size 65536
  "Bytes read from a process at a time while an export runs.
Emacs 29 reads 4096, which made a large export many times slower.")

(defvar clutch-result--export-limits nil
  "State of the limits that running exports have raised, or nil.
A plist: :gc and :read are the global values before, :gc-raised and
:read-raised the ones set, :users the number of exports using them.")

(defun clutch-result--raise-export-limits ()
  "Raise the garbage collection threshold and process read size for an export.
Exports that run at once share the raised values.  Return a function that
ends this export's use of them; the last one puts back what it changed,
except a value that has been changed again since.  They are the global
values, not a temporary binding in force when an export starts or ends."
  (unless clutch-result--export-limits
    (let ((gc (default-toplevel-value 'gc-cons-threshold))
          (read (default-toplevel-value 'read-process-output-max)))
      (setq clutch-result--export-limits
            (list :gc gc :read read :users 0
                  :gc-raised (max gc clutch-result--export-gc-threshold)
                  :read-raised (max read clutch-result--export-read-size)))
      (set-default-toplevel-value
       'gc-cons-threshold (plist-get clutch-result--export-limits :gc-raised))
      (set-default-toplevel-value
       'read-process-output-max
       (plist-get clutch-result--export-limits :read-raised))))
  (cl-incf (plist-get clutch-result--export-limits :users))
  (let ((limits clutch-result--export-limits)
        released)
    (lambda ()
      (unless released
        (setq released t)
        (when (zerop (cl-decf (plist-get limits :users)))
          (setq clutch-result--export-limits nil)
          (when (= (default-toplevel-value 'gc-cons-threshold)
                   (plist-get limits :gc-raised))
            (set-default-toplevel-value 'gc-cons-threshold
                                        (plist-get limits :gc)))
          (when (= (default-toplevel-value 'read-process-output-max)
                   (plist-get limits :read-raised))
            (set-default-toplevel-value 'read-process-output-max
                                        (plist-get limits :read))))))))

(defun clutch-result--read-query-batches (sql query page-size emit done &optional stream)
  "Fetch QUERY for SQL, calling EMIT with rows and columns.
PAGE-SIZE pages QUERY, or nil fetches it whole.  STREAM, when non-nil, is
tried first.  The symbol \='rows uses decoded row batches.  A function
takes the outcome callback and returns non-nil once it starts streaming.
DONE gets nil after the last page, or the error that stopped the read.
The pages run as one activity, so \\[clutch-cancel-query-or-quit] cancels the read, also
when the page it cancels arrives first.  A page that the backend runs
synchronously continues the loop instead of nesting the next one, so many
pages need no deeper stack.  An error or a quit is signaled while the
command runs and only reported once it has returned.  Killing the owning
buffer, or changing its connection, stops the read."
  (let* ((conn clutch-connection)
         (buffer (current-buffer))
         (order-by clutch--order-by)
         restore-limits
         (activity (clutch--begin-query-activity
                    clutch-connection nil
                    (lambda () (when restore-limits (funcall restore-limits)))))
         (page-num 0)
         waiting)
    (when (eq stream 'rows)
      (setq stream (lambda (outcome)
                     (clutch-db-stream-rows-async
                      conn query
                      (clutch-result--stream-consumer (lambda (rows) (funcall emit rows nil)))
                      outcome))))
    (setq restore-limits (clutch-result--raise-export-limits))
    (cl-labels
        ((report (err)
           (if waiting
               (message "%s" (clutch-db--error-message err))
             (signal (car err) (cdr err))))
         (settle (err)
           (clutch--end-query-activity activity)
           (condition-case done-error
               (if (buffer-live-p buffer)
                   (with-current-buffer buffer (funcall done err))
                 (funcall done err))
             ((error quit) (report done-error)))
           nil)
         (stop (text)
           (message "%s" text)
           (settle (list 'error text)))
         (handle (result error &optional cancelled)
           ;; Return non-nil when the next page should be fetched.
           (cond
            (error
             (with-current-buffer buffer
               (clutch--present-statement-outcome
                sql conn (list :error error
                               :source-buffer buffer
                               :result-context '(:keep-result-on-error t))))
             (settle error))
            (cancelled
             (stop (if (eq cancelled 'confirmed) "Query cancelled" "Query cancelled (result unchanged)")))
            (t
             (let ((rows (clutch-db-result-rows result)))
               (condition-case emit-error
                   (progn
                     (with-current-buffer buffer
                       (funcall emit rows (clutch-db-result-columns result)))
                     (if (and page-size (= (length rows) page-size))
                         (cl-incf page-num)
                       (settle nil)))
                 ((error quit)
                  (settle emit-error)
                  (report emit-error)
                  nil))))))
         (reply (handler)
           ;; A page that came while it was dispatched counts only through
           ;; the gate too: a backend that waits on the network
           ;; synchronously runs timers, which can kill or move the buffer.
           (clutch--query-activity-reply
            activity conn handler
            :moved
            (lambda ()
              (stop "Query stopped: its buffer's connection changed"))
            :killed
            (lambda ()
              (stop "Query stopped: its buffer was killed"))))
         (run ()
           ;; Fetch pages until one finishes asynchronously or the export ends.
           (catch 'wait
             (while t
               (let ((dispatching t)
                     inline
                     next)
                 (with-current-buffer buffer
                   (let ((outcome
                          (lambda (result error &optional cancelled)
                            (if dispatching
                                (setq inline (list result error))
                              (setq waiting t)
                              (reply
                               (lambda ()
                                 (condition-case run-error
                                     (when (handle result error cancelled)
                                       (run))
                                   ((error quit)
                                    (settle run-error)
                                    (report run-error)))))))))
                     (unless (and stream (zerop page-num)
                                  (clutch--run-db-query-async
                                   conn query nil outcome stream))
                       (clutch--run-db-query-async
                        conn
                        (if page-size
                            (clutch-db-build-paged-sql
                             conn query page-num page-size order-by)
                          query)
                        nil outcome))))
                 (setq dispatching nil)
                 (when inline
                   (reply (lambda () (setq next (apply #'handle inline)))))
                 (unless next
                   (throw 'wait nil)))))))
      (clutch--dispatch-query-activity activity #'run))))

(defun clutch-result--collect-all-export-rows (on-rows)
  "Call ON-ROWS with all rows of the current result, auto-paging when needed.
Pages are fetched without blocking, so ON-ROWS may run after this function
returns, and it does not run when the export fails."
  (let (batches)
    (clutch-result--map-export-batches
     (lambda (batch) (push batch batches))
     (lambda (err)
       (unless err
         (funcall on-rows (apply #'nconc (nreverse batches))))))))

(defun clutch--export-insert-content (rows &optional selection)
  "Return INSERT export text for ROWS using the prepared SELECTION, if any."
  (let ((stmts (clutch-result--build-insert-statements-for-rows
                rows (unless selection (clutch--visible-columns)) selection)))
    (if stmts
        (concat (mapconcat #'identity stmts "\n") "\n")
      "")))

(defun clutch--export-update-content (rows)
  "Return UPDATE statement export text for ROWS using current result metadata."
  (let* ((col-indices (clutch--visible-columns))
         (stmts (clutch-result--build-update-statements-for-rows
                 rows col-indices "export UPDATE SQL")))
    (if stmts
        (concat (mapconcat #'identity stmts "\n") "\n")
      "")))

(defun clutch--export-document-insert-many-content (rows)
  "Return native document insertMany export text for ROWS."
  (let* ((collection
          (clutch-result--document-source-collection
           "export document insert-many"))
         (documents
          (clutch-result--document-source-documents
           rows "export document insert-many"))
         (stmts (clutch-db-document-mutation-snippets
                 clutch-connection 'insert-many collection documents)))
    (if stmts
        (concat (mapconcat #'identity stmts "\n") "\n")
      "")))

(defvar clutch-result--export-write-size (* 1024 1024)
  "Characters of export text to collect before appending them to the file.
Each `write-region' opens the file and creates and deletes its lock file,
so writing each part of a stream, as small as a network read, is slow.")

(cl-defun clutch-result--write-export-file
    (kind spec path done &key coding omit-header columns col-indices
          (map-batches (lambda (emit finish)
                         (clutch-result--map-export-batches
                          emit finish (memq kind '(csv tsv))))))
  "Write KIND using SPEC to PATH with CODING and OMIT-HEADER, then call DONE.
Format one batch at a time, write the text whenever
`clutch-result--export-write-size' characters of it have collected and
at the end, and follow symbolic links in PATH.
PATH's filename-specific handlers receive the complete encoded output once.
Replace the destination only after successful completion, then call DONE
with the exported row count.  Pages are fetched without blocking, so DONE
may run after this function returns; a failure leaves PATH as it was.
MAP-BATCHES calls a batch consumer and a completion callback, defaulting
to the current result's export batches.  The consumer takes rows, or
text already formatted and the number of rows it holds.  For CSV/TSV rows,
provide COLUMNS and optional COL-INDICES, or pass the batch's column names
as the third argument to the consumer."
  (let* ((path (expand-file-name path))
         (content (if (eq kind 'insert)
                      (let ((selection (clutch-result--insert-selection (clutch--visible-columns))))
                        (lambda (rows) (clutch--export-insert-content rows selection)))
                    (plist-get spec :content)))
         (target (file-truename path))
         transformed
         documents
         returned
         (row-count 0)
         (first t)
         pending
         (pending-size 0)
         written
         (coding (or coding coding-system-for-write 'utf-8-unix))
         (append-coding
          (if-let* ((base (alist-get (coding-system-base coding)
                                     '((utf-8-with-signature . utf-8)
                                       (utf-16 . utf-16be)
                                       (utf-16be-with-signature . utf-16be)
                                       (utf-16le-with-signature . utf-16le)))))
              (coding-system-change-eol-conversion
               base (let ((eol (coding-system-eol-type coding)))
                      (and (integerp eol) eol)))
            coding))
         (temporary (make-nearby-temp-file (concat target ".clutch-"))))
    (cl-labels
        ((cleanup ()
           (when (file-exists-p temporary)
             (delete-file temporary))
           (when (and transformed (file-exists-p transformed))
             (delete-file transformed)))
         (flush ()
           (when pending
             (let ((coding-system-for-write (if written append-coding coding)))
               (write-region (mapconcat #'identity (nreverse pending) "") nil
                             temporary written 'silent))
             (setq pending nil
                   pending-size 0
                   written t)))
         (write-batch (rows &optional count batch-columns)
           ;; ROWS may be text a backend already formatted, holding COUNT rows.
           (let ((text (cond ((stringp rows) rows)
                             ((memq kind '(csv tsv))
                              (funcall content
                                       rows (or batch-columns columns)
                                       (or omit-header (not first)) col-indices))
                             (t (funcall content rows)))))
             (push text pending)
             (cl-incf pending-size (length text))
             (when (>= pending-size clutch-result--export-write-size)
               (flush))
             (cl-incf row-count (or count (length rows)))
             (setq first nil)))
         (finish (err)
           (unwind-protect
               (unless err
                 (when (eq kind 'document-insert-many)
                   (write-batch (apply #'nconc (nreverse documents))))
                 (flush)
                 (unless (eq (find-file-name-handler path 'write-region)
                             (find-file-name-handler temporary 'write-region))
                   (setq transformed
                         (make-nearby-temp-file
                          (expand-file-name "clutch-" (file-name-directory target))
                          nil (concat "-" (file-name-nondirectory path))))
                   (with-temp-buffer
                     (set-buffer-multibyte nil)
                     (insert-file-contents-literally temporary)
                     (let ((coding-system-for-write 'no-conversion))
                       (write-region (point-min) (point-max) transformed nil 'silent))))
                 (let ((output (or transformed temporary)))
                   (when (file-exists-p target)
                     (set-file-modes output (file-modes target)))
                   (rename-file output target t))
                 (funcall done row-count))
             (cleanup))))
      ;; A quit or an error before the export returns leaves no file behind;
      ;; afterwards FINISH does.
      (unwind-protect
          (progn
            (funcall map-batches
             (if (eq kind 'document-insert-many)
                 (lambda (rows) (push rows documents))
               #'write-batch)
             #'finish)
            (setq returned t))
        (unless returned
          (cleanup))))))

;;;###autoload (autoload 'clutch-export-query "clutch" nil t)
(defun clutch-export-query (beg end)
  "Export one SELECT between BEG and END to a CSV or TSV file.
When BEG equals END, use the statement at point, as
`clutch-execute-dwim' does.  Prompt for format, encoding and destination.
Stream the result as one statement where the backend can, as PostgreSQL
does with COPY, or else fetch it in pages; either way open no result
grid and keep explicit SQL row limits.
On an asynchronous backend, return while the export runs; \\[clutch-cancel-query-or-quit]
stops it.  Replace the destination only after the whole export succeeds."
  (interactive
   (if (use-region-p)
       (list (region-beginning) (region-end))
     (list (point) (point))))
  (pcase-let* ((`(,qb . ,qe) (if (= beg end)
                                 (clutch--dwim-bounds-at-point)
                               (cons beg end)))
               (statements (clutch--split-statement-specs
                            (buffer-substring-no-properties qb qe) qb))
               (sql (caar statements)))
    (unless (and sql (null (cdr statements))
                 (clutch-db-sql-pageable-query-p
                  sql (clutch--buffer-sql-dialect)))
      (user-error "Export requires one SELECT without a data-changing clause"))
    (clutch--ensure-connection)
    (unless (clutch-db-sql-surface-p clutch-connection clutch--connection-params)
      (user-error "Query export requires a SQL connection"))
    (when (clutch-db-sql-locks-rows-p
           sql (clutch-db-connection-sql-dialect clutch-connection))
      (user-error "Exporting a row-locking query is not supported"))
    (let* ((kind (intern (completing-read
                         (format-prompt "Export format"
                                        clutch-export-default-format)
                         '("csv" "tsv") nil t nil nil
                         (symbol-name clutch-export-default-format))))
           (spec (cdr (assq kind clutch--result-export-kinds)))
           (coding (clutch--read-delimited-export-coding-system kind))
           (path (read-file-name
                  (plist-get spec :file-prompt) clutch-export-default-directory
                  nil nil (or clutch-export-default-file-name
                              (plist-get spec :default-file))))
           (page-size (clutch-result--export-page-size)))
      (when (and (file-exists-p path)
                 (not (yes-or-no-p (format "Overwrite %s? " path))))
        (user-error "Export cancelled"))
      (clutch--forget-problem-record (current-buffer) clutch-connection)
      (clutch-result--write-export-file
       kind spec path
       (lambda (count)
         (message (plist-get spec :file-message)
                  count (if (= count 1) "" "s") path
                  coding))
       :coding coding
       :map-batches
       (lambda (emit done)
         (let (export-columns)
           (clutch-result--read-query-batches
            sql sql
            (unless (clutch-db-sql-has-top-level-row-limit-p
                     sql (clutch-db-connection-sql-dialect clutch-connection))
              page-size)
            (lambda (rows columns)
              ;; Keep the first page's layout: Oracle appends RN on later pages.
              (unless export-columns
                (setq export-columns
                      (mapcar (lambda (c) (plist-get c :name)) columns)))
              (clutch-result--emit-export-batches
               rows page-size (lambda (batch)
                                (funcall emit batch nil export-columns))))
            done
            ;; While writing a batch, a file handler may allow a cancel or
            ;; a change of connection before the next fetch.
            (lambda (outcome)
              (clutch-db-delimited-export-async
               clutch-connection sql
               (if (eq kind 'tsv) ?\t clutch-csv-delimiter) t
               clutch-export-null-value-text
               (clutch-result--stream-consumer emit)
               outcome)))))))))

(defun clutch--export-result (kind destination &optional omit-header)
  "Export result rows as KIND to DESTINATION.
When OMIT-HEADER is non-nil, omit headers from delimited formats."
  (let* ((spec (cdr (assq kind clutch--result-export-kinds)))
         (content (plist-get spec :content))
         (delimited (eq (plist-get spec :file-coding) 'delimited))
         (col-indices (when delimited (clutch--visible-columns)))
         (columns (when delimited (clutch--column-names-for-indices col-indices))))
    (pcase destination
      ('clipboard
       (clutch-result--collect-all-export-rows
        (lambda (rows)
          (kill-new (if delimited
                        (funcall content rows columns omit-header col-indices)
                      (funcall content rows)))
          (message (plist-get spec :copy-message)
                   (length rows) (if (= (length rows) 1) "" "s")))))
      ('file
       (let* ((coding (when delimited
                        (clutch--read-delimited-export-coding-system kind)))
              (path (read-file-name
                     (plist-get spec :file-prompt) clutch-export-default-directory
                     nil nil (or (and delimited clutch-export-default-file-name)
                                 (plist-get spec :default-file)))))
         (message "Exporting to %s..." path)
         (clutch-result--write-export-file
          kind spec path
          (lambda (row-count)
            (apply #'message (plist-get spec :file-message)
                   (append (list row-count (if (= row-count 1) "" "s") path)
                           (when coding (list coding)))))
          :coding coding :omit-header omit-header
          :columns columns :col-indices col-indices))))))

;;;; Column navigation and metadata

(defun clutch-result--goto-col-idx (col-idx &optional keep-view)
  "Move point to COL-IDX in the current row, preserving the row position.
When point is at line-end or a border, scan backward to find the row.
The column is centered in the window unless KEEP-VIEW is non-nil."
  (let ((ridx (or (clutch--row-idx-at-line)
                   (get-text-property (point) 'clutch-row-idx)
                   (and (not (bolp))
                        (get-text-property (1- (point)) 'clutch-row-idx))
                   (save-excursion
                     (let ((prev (previous-single-property-change
                                  (point) 'clutch-row-idx)))
                       (when prev
                         (get-text-property (max (1- prev) (point-min))
                                            'clutch-row-idx)))))))
    (if ridx
        (clutch--goto-cell ridx col-idx)
      (goto-char (point-min))
      (when-let* ((found (text-property-search-forward
                          'clutch-col-idx col-idx #'eq)))
        (goto-char (prop-match-beginning found))))
    (unless keep-view
      (clutch--center-column-in-window col-idx))))

;;;###autoload
(defun clutch-result-first-column ()
  "Move point to the first visible data column in the current row."
  (interactive)
  (if-let* ((cidx (car (clutch--visible-columns))))
      (clutch-result--goto-col-idx cidx)
    (user-error "No visible result columns")))

;;;###autoload
(defun clutch-result-last-column ()
  "Move point to the last visible data column in the current row."
  (interactive)
  (if-let* ((cidx (car (last (clutch--visible-columns)))))
      (clutch-result--goto-col-idx cidx)
    (user-error "No visible result columns")))

(defun clutch-result--show-column-info (index)
  "Show the loaded details for result column INDEX."
  (if-let* ((info (clutch--column-info-string index)))
      (message "%s" (clutch--column-info-message-string info))
    (message "%s (no detail info)" (nth index clutch--result-columns))))

;;;###autoload
(defun clutch-result-column-info ()
  "Show type information for the column at point."
  (interactive)
  (let* ((index (or (get-text-property (point) 'clutch-col-idx)
                    (get-text-property (point) 'clutch-header-col)
                    (user-error "No column at point")))
         (table (clutch--result-source-key))
         name)
    (when (and table (not (nth index clutch--result-column-details))
               (or (clutch--result-unbound-star)
                   (nth index (clutch--result-source-column-names))))
      (clutch-result--require-connection)
      (clutch-result--refuse-if-moved)
      (clutch--ensure-column-details clutch-connection table)
      (setq-local clutch--result-column-details (clutch--result-column-details clutch-connection table))
      (unless (nth index clutch--result-column-details)
        (setq name (nth index (clutch--result-source-column-names t)))))
    (if (not name)
        (clutch-result--show-column-info index)
      (let ((position (point)))
        (cond
         ((clutch--resolve-result-column-names
           clutch-connection table (list name)
           (lambda ()
             (when (and (eq (current-buffer) (window-buffer (selected-window))) (= (point) position))
               (clutch-result--show-column-info index))))
          (message "Looking up %s…" (nth index clutch--result-columns)))
         ;; Older agents can verify a spelling only on the primary connection.
         ((clutch-db-in-use-p clutch-connection)
          (message "Connection busy; try column info when the query finishes"))
         (t
          (clutch--resolve-result-column-names clutch-connection table (list name) nil t)
          (clutch-result--show-column-info index)))))))

;;;###autoload
(defun clutch-result-goto-column ()
  "Jump to a visible column in the current row."
  (interactive)
  (unless clutch--result-columns
    (user-error "No result columns"))
  (let* ((visible-cols (clutch--visible-columns))
         (col-names (clutch--column-names-for-indices visible-cols))
         (choice (completing-read "Go to column: " col-names nil t))
         (visible-idx (cl-position choice col-names :test #'string=))
         (idx (and visible-idx (nth visible-idx visible-cols))))
    (when idx
      (clutch-result--goto-col-idx idx))))

;;;; Horizontal scrolling and width adjustment

(defun clutch-result--goto-first-column-in-view (win)
  "Move point to the first column whose border is within WIN's view.
Point left outside the view would scroll it back at the next move."
  (let ((hscroll (window-hscroll win))
        (widths (clutch--effective-widths))
        (nw (clutch--row-number-digits)))
    (when-let* ((cidx (cl-find-if
                       (lambda (cidx)
                         (>= (clutch--column-border-position cidx widths nw)
                             hscroll))
                       (clutch--visible-columns))))
      (clutch-result--goto-col-idx cidx t))))

;;;###autoload
(defun clutch-result-scroll-right ()
  "Page the result window right with one-column overlap.
The last column whose border falls within the current viewport becomes
the first column of the new view, so partially visible edge columns
remain visible after paging.  Point moves to that column."
  (interactive)
  (when-let* ((win (get-buffer-window (current-buffer))))
    (let* ((hs (window-hscroll win))
           (width (window-body-width win))
           (right-edge (+ hs width))
           (widths (clutch--effective-widths))
           (nw (clutch--row-number-digits))
           (ncols (length clutch--result-columns))
           (last-in-view nil)
           (first-past nil))
      (dotimes (i ncols)
        (let ((border (clutch--column-border-position i widths nw)))
          (cond
           ((and (> border hs) (< border right-edge))
            (setq last-in-view border))
           ((and (>= border right-edge) (null first-past))
            (setq first-past border)))))
      (if-let* ((target (or last-in-view first-past)))
          (progn
            (set-window-hscroll win target)
            (clutch-result--goto-first-column-in-view win))
        (message "Already at rightmost columns")))))

;;;###autoload
(defun clutch-result-scroll-left ()
  "Page the result window left with one-column overlap.
The column at the current left edge remains visible near the right
edge of the new view, so partially visible edge columns stay visible
after paging.  Point moves to the first column of the new view."
  (interactive)
  (when-let* ((win (get-buffer-window (current-buffer))))
    (let* ((hs (window-hscroll win))
           (width (window-body-width win))
           (widths (clutch--effective-widths))
           (nw (clutch--row-number-digits))
           (ncols (length clutch--result-columns)))
      (when (> hs 0)
        ;; Column at the current left edge (largest border <= hs).
        (let ((first-border 0)
              (target nil))
          (dotimes (i ncols)
            (let ((border (clutch--column-border-position i widths nw)))
              (when (<= border hs)
                (setq first-border border))))
          ;; Smallest column border that keeps first-border in the new view:
          ;; new-hs + width > first-border  →  new-hs > first-border - width
          (let ((min-new (- first-border width)))
            (dotimes (i ncols)
              (let ((border (clutch--column-border-position i widths nw)))
                (when (and (> border min-new) (< border hs) (null target))
                  (setq target border)))))
          (set-window-hscroll win (max 0 (or target 0)))
          (clutch-result--goto-first-column-in-view win))))))

;;;###autoload
(defun clutch-result-widen-column ()
  "Widen the column at point by `clutch-column-width-step'."
  (interactive)
  (if-let* ((cidx (clutch--col-idx-at-point)))
      (progn
        (cl-incf (aref clutch--column-widths cidx)
                 clutch-column-width-step)
        (clutch--schedule-column-width-refresh))
    (user-error "No column at point")))

;;;###autoload
(defun clutch-result-narrow-column ()
  "Narrow the column at point by `clutch-column-width-step'."
  (interactive)
  (if-let* ((cidx (clutch--col-idx-at-point)))
      (let ((new-w (max 5 (- (aref clutch--column-widths cidx)
                              clutch-column-width-step))))
        (aset clutch--column-widths cidx new-w)
        (clutch--schedule-column-width-refresh))
    (user-error "No column at point")))

;;;; Fullscreen toggle

(defvar-local clutch--pre-fullscreen-config nil
  "Window configuration saved before entering fullscreen.")

(defun clutch-result--fullscreen-transient-description ()
  "Return the transient description for the result window layout."
  (concat
   "Fullscreen "
   (clutch--transient-state-display
    (if clutch--pre-fullscreen-config 'on 'off)
    '((off . "off") (on . "on")))))

;;;###autoload
(defun clutch-result-fullscreen-toggle ()
  "Toggle fullscreen display for the result buffer.
Expands the result buffer to fill the frame, or restores the
previous window layout."
  (interactive)
  (if clutch--pre-fullscreen-config
      (progn
        (set-window-configuration clutch--pre-fullscreen-config)
        (setq clutch--pre-fullscreen-config nil)
        (message "Restored window layout"))
    (setq clutch--pre-fullscreen-config
          (current-window-configuration))
    (delete-other-windows)
    (clutch--refresh-display)
    (message "Fullscreen (press f again to restore)")))

;;;; Record buffer

(defun clutch-record-submit ()
  "Submit the staged mutation batch for the Record's result buffer."
  (interactive)
  (unless (buffer-live-p clutch-record--result-buffer)
    (user-error "Result buffer no longer exists"))
  (clutch-result--show-buffer clutch-record--result-buffer)
  (clutch-result-submit))

(defvar clutch-record-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map special-mode-map)
    (define-key map (kbd "RET") #'clutch-record-toggle-expand)
    (define-key map "n" #'clutch-record-next-row)
    (define-key map "p" #'clutch-record-prev-row)
    (define-key map "v" #'clutch-record-view-value)
    (define-key map "r" #'clutch-record-follow-relation)
    (define-key map (kbd "C-c '") #'clutch-result-edit-cell)
    (define-key map (kbd "C-c C-c") #'clutch-record-submit)
    (define-key map (kbd "C-c C-k") #'clutch-result-discard-pending-at-point)
    (define-key map "I" #'clutch-clone-row-to-insert)
    (define-key map "q" #'quit-window)
    (define-key map "g" #'clutch-record-refresh)
    (define-key map (kbd "C-c ?") #'clutch-record-dispatch)
    map)
  "Keymap for `clutch-record-mode'.")
;;;###autoload
(define-derived-mode clutch-record-mode special-mode "clutch-record"
  "Mode for displaying a single database row in detail.

\\<clutch-record-mode-map>
  \\[clutch-record-toggle-expand]	Expand/collapse field or follow FK
  \\[clutch-record-next-row]	Next row
  \\[clutch-record-prev-row]	Previous row
  \\[clutch-result-edit-cell]	Edit / re-edit field
  \\[clutch-record-submit]	Submit all staged changes in the result
  \\[clutch-result-discard-pending-at-point]	Discard staged field or row change
  \\[clutch-record-view-value]	View current field once
  \\[clutch-record-refresh]	Refresh"
  (setq truncate-lines nil)
  (setq-local revert-buffer-function #'clutch-record--revert)
  (add-hook 'post-command-hook #'clutch--schedule-cell-preview nil t)
  (add-hook 'kill-buffer-hook #'clutch--cleanup-cell-preview nil t)
  (add-hook 'change-major-mode-hook #'clutch--cleanup-cell-preview nil t))

;;;###autoload
(defun clutch-result-open-record ()
  "Open the Record buffer showing the row at point.
Reuses a single *clutch-record* buffer, updating it in place."
  (interactive)
  (let* ((ridx (or (clutch--row-idx-at-line)
                   (user-error "No row at point")))
         (result-buf (current-buffer))
         (buf (get-buffer-create "*clutch-record*")))
    (with-current-buffer buf
      (unless (derived-mode-p 'clutch-record-mode)
        (clutch-record-mode))
      (setq-local clutch-record--result-buffer result-buf)
      (setq-local clutch-record--row-idx ridx)
      (setq-local clutch-record--expanded-fields nil)
      (clutch-record--render))
    (pop-to-buffer buf '(display-buffer-at-bottom))))

(defun clutch-record--render-field (name cidx val col-def edited ridx
                                        fk-info expanded-fields max-name-w)
  "Insert one field line for column NAME at CIDX of row RIDX.
VAL and COL-DEF are the result value and metadata.  EDITED holds a
staged edit for this field.  FK-INFO, EXPANDED-FIELDS and MAX-NAME-W
supply its links, expansion state and label width."
  (let* ((display-val (if edited (cdr edited) val))
         (long-p (clutch--long-field-type-p col-def))
         (expanded-p (memq cidx expanded-fields))
         (fk (cdr (assq cidx fk-info)))
         (formatted (or (clutch--cell-placeholder-value display-val edited)
                        (and (null display-val) clutch--null-cell-display-text)
                        (clutch--format-value display-val)))
         (display (if (and long-p (not expanded-p) (> (length formatted) 80))
                      (concat (substring formatted 0 80) "…")
                    formatted))
         (truncated (and long-p (not expanded-p) (> (length formatted) 80)))
         (face (cond (edited 'clutch-modified-face)
                     ((null val) 'clutch-null-face)
                     (fk 'clutch-fk-face)
                     (t nil)))
         (cell-props (list 'clutch-row-idx ridx
                           'clutch-col-idx cidx
                           'clutch-draft-column (if edited (car edited) cidx)
                           'clutch-full-value display-val)))
    (when truncated
      (setq cell-props (nconc cell-props '(clutch-cell-truncated t))))
    (insert (apply #'propertize
                   (clutch--string-pad name max-name-w)
                   (append (list 'face 'clutch-field-name-face)
                           cell-props))
            (apply #'propertize " : "
                   (append (list 'face 'clutch-border-face)
                           cell-props))
            (apply #'propertize display
                   (append (when face (list 'face face))
                           cell-props)))
    (when fk
      (let ((target (string-join
                     (delq nil (list (plist-get fk :schema) (plist-get fk :table)
                                     (plist-get fk :ref-column)))
                     ".")))
        (insert (apply #'propertize (concat "  → " target) 'face 'shadow cell-props))))
    (insert "\n")))

(defun clutch-record--render (&optional _ignore-auto _noconfirm)
  "Render the current row in the Record buffer."
  (unless (buffer-live-p clutch-record--result-buffer)
    (user-error "Result buffer no longer exists"))
  (let* ((result-buf clutch-record--result-buffer)
         (ridx clutch-record--row-idx)
         (col-names (buffer-local-value 'clutch--result-columns result-buf))
         (col-defs (buffer-local-value 'clutch--result-column-defs result-buf))
         (rows (with-current-buffer result-buf
                 (clutch--result-display-rows)))
         (fk-info (buffer-local-value 'clutch--fk-info result-buf))
         (inhibit-read-only t))
    (unless (< ridx (length rows))
      (user-error "Row %d no longer exists" ridx))
    (clutch--bind-connection-context
     (buffer-local-value 'clutch-connection result-buf)
     (buffer-local-value 'clutch--connection-params result-buf)
     (buffer-local-value 'clutch--conn-sql-product result-buf))
    (erase-buffer)
    (setq-local clutch-record--header-base
                (propertize (format " Record: row %d/%d" (1+ ridx) (length rows))
                            'face 'clutch-header-face))
    (setq header-line-format
          (list :eval
                (list #'clutch--header-with-disconnect-badge
                      'clutch-record--header-base)))
    (let* ((row (nth ridx rows))
           (edits (with-current-buffer result-buf
                    (when clutch--pending-edits
                      (clutch-result--field-edits row (clutch--result-source-column-names)))))
           (max-name-w (apply #'max (mapcar #'string-width col-names))))
      (setq clutch-record--row row)
      (cl-loop for name in col-names
               for col-def in col-defs for val in row
               for edit = (pop edits)
               for cidx from 0
               unless (plist-get col-def :hidden)
               do (clutch-record--render-field
                   name cidx val col-def edit ridx fk-info clutch-record--expanded-fields
                   max-name-w)))
    (goto-char (point-min))))

(defun clutch-record--follow (relation ridx columns)
  "Show the row RELATION references from result row RIDX.
The query names every column of RELATION, so a key over several columns
finds one row; each must be in the result with a value.  COLUMNS are its
source column names, in result order, with nil for expressions.  The referenced
table retains its catalog and schema qualification."
  (let* ((conn clutch-connection)
         (row (nth ridx (clutch--result-display-rows)))
         (pairs (plist-get relation :pairs))
         (edits (clutch-result--field-edits row columns pairs))
         (values (cl-loop for name in columns for value in row
                          for edit = (pop edits)
                          when name collect (cons name (if edit (cdr edit) value)))))
    (clutch--execute
     (format "SELECT * FROM %s WHERE %s"
             (clutch--object-sql-name
              conn (list :name (plist-get relation :table)
                         :schema (plist-get relation :schema)
                         :catalog (plist-get relation :catalog)))
             (mapconcat
              (pcase-lambda (`(,column . ,referenced))
                (let* ((field (or (clutch-db-assoc-column conn column values)
                                  (user-error "The relation also needs %s, which the result does not show"
                                              column)))
                       (value (cdr field)))
                  (when (null value)
                    (user-error "NULL value in %s — cannot follow" column))
                  (when-let* ((placeholder (clutch--cell-placeholder-value value)))
                    (user-error "%s value in %s — cannot follow"
                                placeholder column))
                  (format "%s = %s"
                          (clutch-db-escape-identifier conn referenced)
                          (clutch-db-value-to-literal
                           conn value #'clutch--format-value))))
              pairs
              " AND ")))))

(defun clutch-record--follow-column (result-buf cidx ridx &optional ask)
  "Follow a relation from column CIDX of row RIDX of RESULT-BUF.
The relations are those of `clutch-er-outgoing-relations' for the
result's table that join the column.  Follow the first, a foreign key of
the database before a relation added by hand, or with ASK choose when
there are several."
  (with-current-buffer result-buf
    (clutch--ensure-connection)
    (clutch--refuse-while-running clutch-connection)
    (clutch-result--refuse-if-moved)
    (let* ((table (clutch--result-source-key))
           (displayed (and (not ask) (cdr (assq cidx clutch--fk-info))))
           (outgoing (if displayed (list displayed)
                       (clutch-er-outgoing-relations
                        clutch-connection clutch--connection-params
                        (list :name (or clutch--result-source-table
                                        (user-error "This result does not show one table"))
                              :type "TABLE" :schema clutch--result-source-schema
                              :catalog clutch--result-source-catalog)))))
      (when outgoing
        (when (clutch--result-unbound-star)
          (clutch--ensure-column-details clutch-connection table))
        (clutch--resolve-result-column-names clutch-connection table (clutch--result-source-column-names t) nil t))
      (let* ((source-columns (clutch--result-source-column-names))
             (column (nth cidx source-columns))
             (relations (cl-remove-if-not
                         (lambda (rel) (clutch-db-assoc-column clutch-connection column (plist-get rel :pairs)))
                         outgoing))
             (choices
              (mapcar (lambda (relation)
                        (cons (format "%s (%s) from %s"
                                      (plist-get relation :table)
                                      (string-join (mapcar #'cdr (plist-get relation :pairs))
                                                   ", ")
                                      (string-join (mapcar #'car (plist-get relation :pairs))
                                                   ", "))
                              relation))
                      relations)))
        (clutch-record--follow
         (cond ((null relations) (user-error "No relation starts at this field"))
               ((or (not ask) (null (cdr relations))) (car relations))
               (t (cdr (assoc (completing-read "Follow relation: " choices nil t)
                              choices))))
         ridx source-columns)))))

(defun clutch-record-follow-relation ()
  "Follow a relation from the field at point, asking when several start there.
Besides foreign keys, these are the relations added by hand to the
result's table; see `clutch-er-add-relation'."
  (interactive)
  (let ((cidx (or (get-text-property (point) 'clutch-col-idx)
                  (user-error "No field at point"))))
    (clutch-record--follow-column clutch-record--result-buffer
                                  cidx (clutch-record--resolve-row-index) t)))

(defun clutch-record--field-action-context ()
  "Return the action context for the Record field at point, or nil."
  (when-let* ((cidx (get-text-property (point) 'clutch-col-idx))
              (result-buf clutch-record--result-buffer)
              ((buffer-live-p result-buf)))
    (let* ((col-defs
            (buffer-local-value 'clutch--result-column-defs result-buf))
           (col-def (nth cidx col-defs))
           (value (get-text-property (point) 'clutch-full-value))
           (placeholder (clutch--cell-placeholder-value value))
           (fk (assq cidx (buffer-local-value 'clutch--fk-info result-buf)))
           (expandable-p
            (and (not placeholder)
                 (clutch--long-field-type-p col-def)
                 (> (length (clutch--format-value value)) 80)))
           (action (cond
                    ((and fk value (not placeholder)) 'follow-fk)
                    ((and expandable-p
                          (memq cidx clutch-record--expanded-fields))
                     'collapse)
                    (expandable-p 'expand)
                    (t 'show-value))))
      (list :action action
            :column-index cidx
            :result-buffer result-buf
            :value value))))

(defun clutch-record--field-action-description ()
  "Return the transient description for the Record field action at point."
  (if-let* ((context (clutch-record--field-action-context)))
      (pcase (plist-get context :action)
        ('follow-fk "Follow FK")
        ('expand "Expand")
        ('collapse "Collapse")
        ('show-value "Show value"))
    "Field action unavailable"))

(defun clutch-record--pending-changes-p ()
  "Return non-nil if the parent result buffer has staged edits."
  (when-let* ((result-buf clutch-record--result-buffer)
              ((buffer-live-p result-buf)))
    (with-current-buffer result-buf
      (clutch-result--pending-changes-p))))

(defun clutch-record--run-field-action ()
  "Apply the current Record field action using the installed metadata."
  (if-let* ((context (clutch-record--field-action-context)))
      (pcase (plist-get context :action)
        ('follow-fk
         (clutch-record--follow-column
          (plist-get context :result-buffer)
          (plist-get context :column-index)
          (clutch-record--resolve-row-index)))
        ((or 'expand 'collapse)
         (setq clutch-record--row-idx (clutch-record--resolve-row-index))
         (let ((cidx (plist-get context :column-index)))
           (if (eq (plist-get context :action) 'collapse)
               (setq clutch-record--expanded-fields
                     (delq cidx clutch-record--expanded-fields))
             (push cidx clutch-record--expanded-fields))
           (clutch-record--render)))
        ('show-value
         (message "%s"
                  (clutch--view-format-value (plist-get context :value)))))
    (user-error "No field at point")))

(defun clutch-record--resolve-field-link (idx callback)
  "Resolve a possible link at IDX in the parent result before Record acts.
Return non-nil when CALLBACK will resume the action asynchronously."
  (when-let* ((table (clutch--result-source-key))
              ((not (assq idx clutch--fk-info)))
              ((clutch--result-metadata-current-p))
              ((clutch-db-live-p clutch-connection)))
    (let ((mixed (and (not (plist-member (nth idx clutch--result-column-defs) :read-source))
                      (clutch--result-unbound-star))))
      (unless (clutch--foreign-keys-cached-p clutch-connection table)
        (when (or mixed (nth idx (clutch--result-source-column-names)))
          (clutch--ensure-connection)
          (clutch--ensure-foreign-keys clutch-connection table)))
      (when-let* (((clutch--cached-foreign-keys clutch-connection table))
                  ((not (assq idx clutch--fk-info)))
                  (name (or (nth idx (clutch--result-source-column-names t))
                            (and mixed (not (clutch--column-details-cached-p clutch-connection table))
                                 'star))))
        (clutch--resolve-result-column-names clutch-connection table (list name) callback)))))

;;;###autoload
(defun clutch-record-toggle-expand ()
  "Run the expand, collapse, foreign-key, or display action at point."
  (interactive)
  (let ((record (current-buffer)) (row clutch-record--row)
        (idx (get-text-property (point) 'clutch-col-idx))
        (value (get-text-property (point) 'clutch-full-value)))
    (unless (and idx value (not (clutch--cell-placeholder-value value))
                 (buffer-live-p clutch-record--result-buffer)
                 (with-current-buffer clutch-record--result-buffer
                   (clutch-record--resolve-field-link
                    idx (lambda ()
                          (when (eq record (window-buffer (selected-window)))
                            (with-current-buffer record
                              (when (and (eq row clutch-record--row)
                                         (eql idx (get-text-property (point) 'clutch-col-idx)))
                                (clutch-record--run-field-action))))))))
      (clutch-record--run-field-action))))

;;;###autoload
(defun clutch-record-next-row ()
  "Show the next row in the Record buffer."
  (interactive)
  (let ((index (clutch-record--resolve-row-index))
        (total (with-current-buffer clutch-record--result-buffer
                 (length (clutch--result-display-rows)))))
    (if (>= (1+ index) total)
        (user-error "Already at last row")
      (setq clutch-record--row-idx (1+ index)
            clutch-record--expanded-fields nil)
      (clutch-record--render))))

;;;###autoload
(defun clutch-record-prev-row ()
  "Show the previous row in the Record buffer."
  (interactive)
  (let ((index (clutch-record--resolve-row-index)))
    (if (zerop index)
        (user-error "Already at first row")
      (setq clutch-record--row-idx (1- index)
            clutch-record--expanded-fields nil)
      (clutch-record--render))))

;;;###autoload
(defun clutch-record-view-value ()
  "Display the field value at point in an appropriate pop-up buffer.
Selects JSON, XML, or binary string view based on column type and content."
  (interactive)
  (let* ((cidx (get-text-property (point) 'clutch-col-idx))
         (_ridx (get-text-property (point) 'clutch-row-idx))
         (val  (if cidx
                   (get-text-property (point) 'clutch-full-value)
                 (user-error "No field at point")))
         (col-def (when (and cidx (buffer-live-p clutch-record--result-buffer))
                    (with-current-buffer clutch-record--result-buffer
                      (nth cidx clutch--result-column-defs)))))
    (clutch--dispatch-view val col-def)))

(defun clutch-record--revert (&optional _ignore-auto _noconfirm)
  "Render the Record buffer again, keeping point on its field.
Background metadata reverts the buffer while the user may be on a field."
  (let ((cidx (get-text-property (point) 'clutch-col-idx)))
    (setq clutch-record--row-idx (clutch-record--resolve-row-index))
    (clutch-record--render)
    (when-let* ((cidx)
                (match (text-property-search-forward 'clutch-col-idx cidx #'eq)))
      (goto-char (prop-match-beginning match)))))

;;;###autoload
(defun clutch-record-refresh ()
  "Refresh the Record buffer."
  (interactive)
  (clutch-record--revert))

;;;; Dispatch menus

(defun clutch-result--dispatch-context-description ()
  "Return the connection and page the result menu acts on, for its heading.
The connection comes from the cached render state, not from the server."
  (let ((rows (length clutch--result-rows)))
    (mapconcat
     #'identity
     (delq nil
           (list (and (plist-get clutch--connection-render-state :connected-p)
                      (propertize (plist-get clutch--connection-render-state
                                             :connection-label)
                                  'face 'transient-value))
                 (format "%d row%s" rows (if (= rows 1) "" "s"))
                 (and (or (> clutch--page-current 0) clutch--page-has-more)
                      (format "page %d" (1+ clutch--page-current)))))
     (propertize " · " 'face 'transient-delimiter))))

(transient-define-prefix clutch-result-dispatch ()
  "Dispatch menu for clutch result buffer."
  [:description clutch-result--dispatch-context-description
   ["Pages"
    ("N" "Next page"         clutch-result-next-page)
    ("P" "Prev page"         clutch-result-prev-page)
    ("M-<" "First page"      clutch-result-first-page)
    ("M->" "Last page"       clutch-result-last-page)]
   ["Query"
    ("g" "Re-execute"        clutch-result-rerun)
    ("x" "Preview SQL"        clutch-result--preview-sql)
    ("#" "Count total"       clutch-result-count-total
     :if clutch-result--server-countable-p)
    ("A" "Aggregate"         clutch-result-aggregate)]
   ["Filter / Sort"
    ("/" "Client filter" clutch-result-filter
     :description clutch-result--client-filter-transient-description)
    ("W" "WHERE filter" clutch-result-apply-filter
     :description clutch-result--where-filter-transient-description
     :if clutch-result--server-rewritable-p)
    ("s" "Sort current" clutch-result-sort-by-column
     :description clutch-result--sort-transient-description
     :inapt-if-not clutch-result--column-name-at-point)]]
  [
   [ :description clutch-result--edit-transient-heading
     :if (lambda () (clutch-result--action-supported-p 'sql-mutation))
    ("C-c '" "Edit / re-edit" clutch-result-edit-cell)
    ("i" "Stage insert"      clutch-result-insert-row)
    ("I" "Clone row to insert" clutch-clone-row-to-insert)
    ("d" "Stage delete"      clutch-result-delete-rows)
    ("C-c C-c" "Submit staged" clutch-result-submit
     :if clutch-result--pending-changes-p)
    ("C-c C-k" "Discard staged at point" clutch-result-discard-pending-at-point
     :if clutch-result--pending-changes-p)
    ("y" "Copy staged SQL" clutch-result-copy-pending-sql
     :if clutch-result--pending-changes-p)
    ("Y" "Save staged SQL" clutch-result-save-pending-sql
     :if clutch-result--pending-changes-p)]
   ["Inspect"
    ("RET" "Open record" clutch-result-open-record)
    ("v" "Full value" clutch-result-view-value)
    ("?" "Column info" clutch-result-column-info)
    ("R" "Add relation" clutch-result-add-relation
     :inapt-if-not clutch-result--column-name-at-point)]
   ["Copy / Export"
    ("c" "Copy..." clutch-result-copy-dispatch)
    ("e" "Export..." clutch-result-export)
    ("k" "Copy agent context" clutch-copy-context-for-agent)]
    ["Layout"
    ("=" "Widen column"      clutch-result-widen-column :transient t)
    ("-" "Narrow column"     clutch-result-narrow-column :transient t)
    ("[" "Scroll left"       clutch-result-scroll-left :transient t)
    ("]" "Scroll right"      clutch-result-scroll-right :transient t)
    ("f" "Fullscreen" clutch-result-fullscreen-toggle
      :description clutch-result--fullscreen-transient-description)]])

(transient-define-prefix clutch-record-dispatch ()
  "Dispatch menu for clutch record buffer."
  [ :pad-keys t
   ["Navigate"
    ("n" "Next row"     clutch-record-next-row)
    ("p" "Prev row"     clutch-record-prev-row)
    ("RET" "Toggle field" clutch-record-toggle-expand
     :description clutch-record--field-action-description
     :inapt-if-not clutch-record--field-action-context)
    ("r" "Follow relation" clutch-record-follow-relation
     :inapt-if-not clutch-record--field-action-context)]
   ["Inspect"
    ("v" "Full value" clutch-record-view-value)]
   ["Mutate"
    ("C-c '" "Edit / re-edit" clutch-result-edit-cell)
    ("C-c C-c" "Submit staged" clutch-record-submit
     :if clutch-record--pending-changes-p)
    ("C-c C-k" "Discard staged at point" clutch-result-discard-pending-at-point
     :inapt-if-not clutch-record--pending-changes-p)
    ("I" "Clone row to insert" clutch-clone-row-to-insert)]
   ["Other"
    ("g" "Refresh" clutch-record-refresh)
    ("q" "Quit"    quit-window)]])

(provide 'clutch-result)

;;; clutch-result.el ends here
