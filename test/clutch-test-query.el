;;; clutch-test-query.el --- Query execution ERT tests for clutch -*- lexical-binding: t; -*-

;;; Commentary:

;; Query execution, cancellation, reconnects, batches and error handling
;; tests for clutch.

;;; Code:

(eval-and-compile
  (require 'clutch-test-common)
  (require 'clutch-db-sqlite)
  (require 'redis))

;;;; Execute — query execution and error handling

(ert-deftest clutch-test-execute-only-paginates-select-statements ()
  "Result-set commands must not inherit SELECT pagination rewrites."
  (dolist (case
           '(("SELECT * FROM users" t)
             ("-- rows\nWITH active AS (SELECT * FROM users) SELECT * FROM active" t)
             ("SHOW INDEX FROM users WHERE Key_name = 'users_name_key'" nil)
             ("DESCRIBE users" nil)
             ("DESC users" nil)
             ("EXPLAIN SELECT * FROM users" nil)
             ("PRAGMA table_info(users)" nil)
             ("VALUES (1)" nil)
             ("INSERT INTO users (name) VALUES ('Ada') RETURNING id" nil)
             ("WITH i AS (INSERT INTO users (name) VALUES ('Ada') RETURNING id) SELECT * FROM i" nil)
             ("SELECT * INTO users_copy FROM users" nil)
             ("SELECT * FROM FINAL TABLE (INSERT INTO users (name) VALUES ('Ada'))" nil)
             ("CALL list_users()" nil)))
    (pcase-let ((`(,sql ,pageable) case))
      (ert-info ((format "sql: %s" sql))
        (let (executed-sql identity-prepared)
          (cl-letf (((symbol-function 'clutch--prepare-row-identity-query)
                     (lambda (_connection statement)
                       (setq identity-prepared t)
                       (list :sql statement)))
                    ((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_connection statement _page-num _page-size
                              &optional _order-by _page-offset)
                       (concat statement " /* paged */")))
                    ((symbol-function 'clutch--run-db-query)
                     (lambda (_connection statement)
                       (setq executed-sql statement)
                       (make-clutch-db-result
                        :columns '((:name "value"))
                        :rows '((1))))))
            (let ((outcome
                   (clutch-test--await-outcome
                    (lambda (k)
                      (clutch--execute-statement-attempt
                       sql 'fake-conn t nil nil k)))))
              (should (plist-get outcome :result-query-p))
              (should (eq (plist-get outcome :server-pageable) pageable))
              (should (eq (and identity-prepared t) pageable))
              (should (equal executed-sql
                             (if pageable
                                 (concat sql " /* paged */")
                               sql))))))))))

(ert-deftest clutch-test-result-filter-page-count-export-real-sqlite-workflow ()
  "Public result commands preserve one filtered SQLite workflow end to end."
  (let ((clutch-result-max-rows 2) (kill-ring nil) (kill-ring-yank-pointer nil))
    (clutch-test--with-sqlite-result (conn result)
        (list "CREATE TABLE metrics (id INTEGER PRIMARY KEY, name TEXT, score INTEGER)"
              (concat "INSERT INTO metrics (id, name, score) VALUES "
                      "(1, 'one', 10), (2, 'two', 20), (3, 'three', 30), "
                      "(4, 'four', 40), (5, 'five', 50)"))
        "SELECT name, score FROM metrics ORDER BY id"
      (should (derived-mode-p 'clutch-result-mode))
      (should (memq 'clutch--header-line-display
                    (flatten-tree header-line-format)))
      (should (equal (clutch--column-names-for-indices
                      (clutch--visible-columns))
                     '("name" "score")))
      (should (equal (plist-get clutch--row-identity :indices) '(2)))
      (should (equal (mapcar (lambda (row) (cl-subseq row 0 2))
                             clutch--result-rows)
                     '(("one" 10) ("two" 20))))
      (dolist (pattern '("two" "missing" ""))
        (clutch-test--with-minibuffer-answers (list pattern)
          (call-interactively (key-binding (kbd "/"))))
        (should (string-match-p (regexp-quote "1-2 of 3+ rows")
                                clutch--footer-base-string))
        (should (eq (and clutch--page-has-more t) t))
        (when (equal pattern "two")
          (should (string-match-p
                   "1/2 page matches" (clutch--footer-mode-line-display))))
        (when (equal pattern "missing")
          (should (string-match-p "No matches on this page" (buffer-string))))
        (when (equal pattern "two")
          (clutch-result-copy-tsv)
          (should (string-match-p "two" (current-kill 0 t)))))
      (clutch-test--with-minibuffer-answers '("score" "> 20")
        (clutch-result-apply-filter))
      (should (memq 'clutch--header-line-display
                    (flatten-tree header-line-format)))
      (should (equal clutch--where-filter "\"score\" > 20"))
      (should (string-match-p "WHERE \"score\" > 20"
                              clutch--last-query))
      (should (equal (plist-get clutch--row-identity :indices) '(2)))
      (should (equal clutch--result-rows
                     '(("three" 30 3) ("four" 40 4))))
      (clutch-result-count-total)
      (should (= clutch--page-total-rows 3))
      (clutch-result-next-page)
      (should (= clutch--page-current 1))
      (should-not clutch--page-has-more)
      (should (equal (plist-get clutch--row-identity :indices) '(2)))
      (should (equal clutch--result-rows '(("five" 50 5))))
      (clutch-test--with-minibuffer-answers '("not-a-row")
        (call-interactively #'clutch-result-filter))
      (should-not (clutch--result-display-rows))
      (let ((suffix
             (clutch-test--transient-suffix-for-key
              'clutch-result-export "t")))
        (should suffix)
        (cl-letf (((symbol-function 'transient-args)
                   (lambda (_prefix) nil)))
          (funcall (oref suffix command))))
      (let ((tsv (current-kill 0 t)))
        (should (equal tsv
                       "name\tscore\nthree\t30\nfour\t40\nfive\t50\n"))
        (should-not
         (string-match-p "one\\|two\\|clutch__rid\\|id\t" tsv)))
      ;; Clearing the filter leaves a result like a fresh one of its query,
      ;; so exporting all rows still fetches them in pages.
      (cl-letf (((symbol-function 'completing-read) (lambda (&rest _args) ""))
                ((symbol-function 'read-string) (lambda (&rest _args) "")))
        (clutch-result-apply-filter))
      (should-not clutch--where-filter)
      (let* ((clutch-export-page-size 2)
             (pages 0)
             (count-page (lambda (&rest _) (cl-incf pages))))
        (advice-add 'clutch-db-build-paged-sql :before count-page)
        (unwind-protect
            (cl-letf (((symbol-function 'transient-args)
                       (lambda (_prefix) nil)))
              (funcall (oref (clutch-test--transient-suffix-for-key
                              'clutch-result-export "t")
                             command)))
          (advice-remove 'clutch-db-build-paged-sql count-page))
        (should (= pages 3))
        (should (equal (current-kill 0 t)
                       (concat "name\tscore\none\t10\ntwo\t20\nthree\t30\n"
                               "four\t40\nfive\t50\n")))))))

(ert-deftest clutch-test-cte-result-rewrites-real-sqlite-workflow ()
  "A simple query over a CTE should count, sort and filter on the server."
  (let ((clutch-result-max-rows 2))
    (clutch-test--with-sqlite-result (conn result)
        (list "CREATE TABLE metrics (id INTEGER PRIMARY KEY, name TEXT, score INTEGER)"
              (concat "INSERT INTO metrics (id, name, score) VALUES "
                      "(1, 'one', 10), (2, 'two', 20), (3, 'three', 30), "
                      "(4, 'four', 40), (5, 'five', 50)"))
        "WITH m AS (SELECT name, score FROM metrics) SELECT name, score FROM m ORDER BY score"
      (should clutch--result-server-rewritable)
      (should (equal clutch--result-source-table "metrics"))
      (should (equal clutch--result-rows '(("one" 10 1) ("two" 20 2))))
      (clutch-result-count-total)
      (should (= clutch--page-total-rows 5))
      (clutch-result--sort "score" t)
      (should (equal clutch--result-rows '(("five" 50 5) ("four" 40 4))))
      (clutch-test--with-minibuffer-answers '("score" "< 40")
        (clutch-result-apply-filter))
      (should (string-prefix-p "WITH m AS" clutch--last-query))
      (clutch-result-count-total)
      (should (= clutch--page-total-rows 3)))))

(ert-deftest clutch-test-cte-result-edits-base-table-real-sqlite-workflow ()
  "Edits of a CTE result should reach the one base table row they show."
  (clutch-test--with-sqlite-result (conn result)
      '("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, team TEXT)"
        "INSERT INTO people (id, name, team) VALUES (1, 'alpha', 'a'), (2, 'alpha', 'b'), (3, 'beta', 'b')")
      ;; The key is not projected, and names repeat across rows.
      "WITH c (n, t) AS (SELECT name, team FROM people) SELECT n, t, n AS other_name FROM c ORDER BY t, n"
    (cl-flet ((table-rows ()
                (clutch-db-result-rows
                 (clutch-db-query
                  conn "SELECT id, name, team FROM people ORDER BY id")))
              (stage (column value)
                (let ((row (car clutch--result-rows)))
                  (clutch-result--apply-edit
                   0 column value row (cons nil (nth column row)))))
              (submit ()
                (cl-letf (((symbol-function 'yes-or-no-p)
                           (lambda (&rest _) t)))
                  (clutch-result-submit))))
      (should (equal clutch--result-source-table "people"))
      (stage 0 "gamma")
      (stage 2 "other")
      (should-error (submit) :type 'user-error)
      (should (= (length clutch--pending-edits) 2))
      (should (equal (cadar (table-rows)) "alpha"))
      (stage 2 "gamma")
      (clutch-result-copy-pending-sql)
      (should (string-search "SET \"name\" = 'gamma' WHERE" (current-kill 0)))
      (submit)
      (should (equal (table-rows)
                     '((1 "gamma" "a") (2 "alpha" "b") (3 "beta" "b"))))
      (clutch-test--with-minibuffer-answers '("t" "= 'b'")
        (clutch-result-apply-filter))
      (should (plist-get clutch--row-identity :indices))
      (should (equal (mapcar (lambda (row) (cl-subseq row 0 2))
                             clutch--result-rows)
                     '(("alpha" "b") ("beta" "b"))))
      (stage 0 "delta")
      (submit)
      (should (equal (table-rows)
                     '((1 "gamma" "a") (2 "delta" "b") (3 "beta" "b")))))))

(ert-deftest clutch-test-cte-result-deletes-and-inserts-real-sqlite-workflow ()
  "Deletes and inserts through a CTE result should reach its base table."
  (clutch-test--with-sqlite-result (conn result)
      '("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, team TEXT)"
        "INSERT INTO people (id, name, team) VALUES (1, 'alpha', 'a'), (2, 'alpha', 'b')")
      ;; The key is not projected, and names repeat across rows.
      "WITH c (n, t) AS (SELECT name, team FROM people) SELECT n, t FROM c ORDER BY t"
    (cl-flet ((table-rows ()
                (clutch-db-result-rows
                 (clutch-db-query
                  conn "SELECT id, name, team FROM people ORDER BY id"))))
      (cl-letf (((symbol-function 'yes-or-no-p) (lambda (&rest _) t)))
        ;; The second row shown shares its name with the first.
        (goto-char (aref clutch--row-start-positions 1))
        (clutch-result-delete-rows)
        (clutch-result-submit)
        (should (equal (table-rows) '((1 "alpha" "a"))))
        (setq-local clutch--pending-inserts
                    '((("id" . "3") ("name" . "omega") ("team" . "c"))))
        (clutch-result-submit)
        (should (equal (table-rows)
                       '((1 "alpha" "a") (3 "omega" "c"))))))))

(ert-deftest clutch-test-cte-result-edits-shown-row-past-identity-like-columns ()
  "An edit through a CTE should change the row shown whatever columns exist.
Outer SELECTs pass the identity on by name, so a column named like it must
not take its place, whether the query names it, the table has it, the
table sits in another schema, or the column is generated."
  (dolist (case
           '(("query alias"
              ("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)"
               "INSERT INTO people VALUES (1, 'alpha'), (2, 'beta')")
              "WITH c AS (SELECT \"P\".name, 2 AS clutch__rid_0 FROM people p WHERE id = 1) SELECT name FROM c"
              "people")
             ("table column"
              ("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, clutch__rid_0 INTEGER)"
               "INSERT INTO people VALUES (1, 'alpha', 2), (2, 'beta', 1)")
              "WITH c AS (SELECT * FROM people WHERE id = 1) SELECT name FROM c"
              "people")
             ("table in another schema"
              ("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)"
               "INSERT INTO people VALUES (1, 'alpha'), (2, 'beta')"
               "ATTACH DATABASE ':memory:' AS aux"
               "CREATE TABLE aux.people (id INTEGER PRIMARY KEY, name TEXT, clutch__rid_0 INTEGER)"
               "INSERT INTO aux.people VALUES (1, 'alpha', 2), (2, 'beta', 1)")
              "WITH c AS (SELECT * FROM aux.people WHERE id = 1) SELECT name FROM c"
              "aux.people")
             ("generated column"
              ("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, clutch__rid_0 INTEGER GENERATED ALWAYS AS (3 - id) VIRTUAL)"
               "INSERT INTO people (id, name) VALUES (1, 'alpha'), (2, 'beta')")
              "WITH c AS (SELECT * FROM people WHERE id = 1) SELECT name FROM c"
              "people")))
    (pcase-let ((`(,label ,setup ,sql ,table) case))
      (ert-info (label)
        (clutch-test--with-sqlite-result (conn result) setup sql
          (should (equal (mapcar #'car clutch--result-rows) '("alpha")))
          (let ((row (car clutch--result-rows)))
            (clutch-result--apply-edit
             0 0 "edited" row (cons nil (car row))))
          (cl-letf (((symbol-function 'yes-or-no-p)
                     (lambda (&rest _) t)))
            (clutch-result-submit))
          (should (equal (clutch-db-result-rows
                          (clutch-db-query
                           conn (format "SELECT id, name FROM %s ORDER BY id"
                                        table)))
                         '((1 "edited") (2 "beta"))))))))
  (dolist (source '("ID" "manager_id"))
    (clutch-test--with-sqlite-result (conn result)
        '("CREATE TABLE people (id INTEGER PRIMARY KEY, manager_id INTEGER)"
          "INSERT INTO people VALUES (1,2), (2,NULL)")
        (format "SELECT %s AS id, 1 /* no injected key */ FROM people WHERE id = 1" source)
      (clutch--goto-cell 0 0)
      (if (equal source "manager_id")
          (progn (should-error (clutch-result-delete-rows) :type 'user-error)
                 (should-not clutch--pending-deletes))
        (clutch-result-delete-rows)
        (cl-letf (((symbol-function 'yes-or-no-p) #'always)) (clutch-result-submit))
        (should (equal (clutch-db-result-rows (clutch-db-query conn "SELECT id FROM people"))
                       '((2))))))))

(ert-deftest clutch-test-insert-export-names-source-columns-real-sqlite ()
  "Copy targets the base table only when all selected columns belong to it."
  (pcase-dolist (`(,sql ,target)
                 '(("SELECT id AS k, name AS v FROM people" "people (\"id\", \"name\")")
                   ("SELECT id AS k, id AS other_k, name AS v, NAME AS other_v FROM people"
                    "people (\"id\", \"name\")")
                   ("SELECT É AS a, É AS b, é AS c FROM people" "people (\"É\", \"é\")")
                   ("WITH c (k, v) AS (SELECT id, name FROM people) SELECT * FROM c"
                    "people (\"id\", \"name\")")
                   ("SELECT id AS k, lower(name) AS v FROM people"
                    "\"MY_TABLE\" (\"k\", \"v\")")))
    (ert-info (sql)
      (clutch-test--with-sqlite-result (conn result)
          '("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, É INT DEFAULT 1, é TEXT DEFAULT 'alpha')"
            "INSERT INTO people (id, name) VALUES (1, 'alpha')")
          sql
        (should (equal (clutch-result--build-insert-statements-for-rows
                        clutch--result-rows (clutch--visible-columns))
                       (list (format "INSERT INTO %s VALUES (1, 'alpha');" target)))))))
  (let ((clutch-result-max-rows 1))
    (clutch-test--with-sqlite-result (conn result)
        '("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, label TEXT)"
          "INSERT INTO people VALUES (1, 'alpha', 'one'), (2, 'beta', 'two')")
        "SELECT name AS label, upper(name) AS calculated /* display */ FROM people ORDER BY id"
      (clutch-result-next-page)
      (clutch--goto-cell 0 0)
      (clutch-result-copy 'insert)
      (clutch-db-query conn (current-kill 0))
      (should (equal (clutch-db-result-rows
                      (clutch-db-query conn "SELECT name, label FROM people WHERE id = 3"))
                     '(("beta" nil)))))))

(ert-deftest clutch-test-column-sizing-bounds-long-value-work ()
  "Column sizing should stop measuring once the display cap is reached."
  (let ((measure (symbol-function 'string-width))
        (long (make-string 1048576 ?x))
        (clutch-column-width-max 30))
    (cl-letf (((symbol-function 'string-width)
               (lambda (text &rest args)
                 (should (< (length text) 128))
                 (apply measure text args))))
      (should (equal (clutch--compute-column-widths
                      '("value") (make-list 50 (list long))
                      '((:name "value" :type-category text)))
                     [30])))))

(ert-deftest clutch-test-capped-width-preserves-display-width ()
  "Capped measurement should preserve Unicode, controls and compositions."
  (with-temp-buffer
    (dolist (text (list "" "abc" "中文" "á🙂" "a\tb\nc"
                        (concat (make-string 80 ?\u0301) "x")
                        (compose-string (make-string 80 ?x) 0 80 ?z)))
      (dotimes (limit 40)
        (should (= (clutch--capped-string-width text limit)
                   (min limit (string-width text))))))
    (setq-local buffer-display-table (make-display-table))
    (aset buffer-display-table ?x [?a ?b ?c])
    (should (= (clutch--capped-string-width "xxxx" 8) 8))))

(ert-deftest clutch-test-cell-prefix-preserves-isolated-mark-width ()
  "Prefix scanning must honor the buffer's isolated combining-mark width."
  (let ((measure (symbol-function 'string-width)))
    (dolist (isolated-width '(0 1))
      (cl-letf (((symbol-function 'string-width)
                 (lambda (text &rest args)
                   (if (equal text "́") isolated-width
                     (apply measure text args)))))
        (should (equal (clutch--cell-visible-prefix "á" 1)
                       (if (zerop isolated-width) '("á") '("…" . t))))))))

(defun clutch-test--check-file-export (suffix &optional target-suffix)
  "Check encoding, batching and destination preservation with SUFFIX.
When TARGET-SUFFIX is non-nil, export through a link to that suffix."
  (let* ((dir (make-temp-file "clutch-export-test-" t))
         (path (expand-file-name (concat "out.csv" suffix) dir))
         (target (when target-suffix (concat "target.csv" target-suffix)))
         (rows '((1 "中文,a") (2 "x\ny") (3 "z\uFEFF😀")))
         ;; Force separate writes here to check the appending coding system.
         (clutch-result--export-write-size 0))
    (unwind-protect
        (with-temp-buffer
          (auto-compression-mode 1)
          (when target (make-symbolic-link target path))
          (setq-local clutch--result-columns '("id" "name"))
          (cl-letf (((symbol-function 'read-file-name) (lambda (&rest _) path))
                    ((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                    ((symbol-function 'clutch-result--collect-all-export-rows)
                     (lambda (_on-rows) (ert-fail "File export collected all rows"))))
            (dolist (coding '(utf-8-with-signature utf-8 gb18030
                                                   utf-16 utf-16-dos utf-16le utf-16be
                                                   utf-16le-with-signature
                                                   utf-16be-with-signature-dos))
              (cl-letf (((symbol-function 'clutch--read-delimited-export-coding-system)
                         (lambda (_) coding))
                        ((symbol-function 'clutch-result--map-export-batches)
                         (lambda (function done &optional _stream)
                           (funcall function (seq-take rows 2))
                           (funcall function (last rows))
                           (funcall done nil))))
                (clutch--export-result 'csv 'file))
              (unless (string-empty-p suffix)
                (should (equal (with-temp-buffer
                                 (set-buffer-multibyte nil)
                                 (insert-file-contents-literally path nil 0 2)
                                 (buffer-string))
                               (unibyte-string #x1f #x8b))))
              (should (equal (with-temp-buffer
                               (set-buffer-multibyte nil)
                               (let ((coding-system-for-read 'no-conversion))
                                 (insert-file-contents path))
                               (buffer-string))
                             (encode-coding-string (clutch--export-csv-content rows '("id" "name"))
                                                   coding))))
            (let ((before (with-temp-buffer
                            (insert-file-contents-literally path)
                            (buffer-string))))
              ;; A failure reported to DONE, as a failed page is, returns.
              (dolist (exit '(error quit incomplete failed))
                (cl-letf (((symbol-function 'clutch--read-delimited-export-coding-system)
                           (lambda (_) 'utf-8))
                          ((symbol-function 'clutch-result--map-export-batches)
                           (lambda (function done &optional _stream)
                             (funcall function (list (car rows)))
                             (pcase exit
                               ('error (error "Second page failed"))
                               ('quit (signal 'quit nil))
                               ('incomplete
                                (funcall function
                                         (list (list 2 (make-clutch-db-value-preview
                                                        :type 'clob :length 100
                                                        :text "preview")))))
                               ('failed (funcall done '(error "Second page failed")))))))
                  (should (eq (condition-case err
                                  (progn (clutch--export-result 'csv 'file) 'failed)
                                (error (car err)) (quit 'quit))
                              (pcase exit ('incomplete 'user-error) (_ exit))))
                  (should (equal before (with-temp-buffer
                                          (insert-file-contents-literally path)
                                          (buffer-string)))))))
            (when target (should (equal (file-symlink-p path) target)))
            (should (equal (directory-files dir nil "\\`[^.]")
                           (append (list (file-name-nondirectory path))
                                   (when target (list target)))))))
      (delete-directory dir t))))

(ert-deftest clutch-test-streamed-export-preserves-content-and-file ()
  "Check ordinary-file encoding, batching and failure preservation."
  (clutch-test--check-file-export ""))

(ert-deftest clutch-test-file-export-preserves-compression ()
  "Check gzip encoding, batching and failure preservation."
  (skip-unless (executable-find "gzip"))
  (clutch-test--check-file-export ".gz"))

(ert-deftest clutch-test-export-symlink-keeps-selected-filename-handler ()
  "The selected name controls compression even across differently named links."
  (skip-unless (executable-find "gzip"))
  (clutch-test--check-file-export ".gz" "")
  (clutch-test--check-file-export "" ".gz"))

(ert-deftest clutch-test-export-handler-writes-once-and-preserves-failures ()
  "A non-appending handler sees complete bytes and cannot damage the target."
  (let* ((dir (make-temp-file "clutch-export-handler-" t))
         (path (expand-file-name "out.clutch-test" dir))
         (rows '(("中文,a") ("last")))
         (calls 0)
         outcome handler)
    (setq handler
          (lambda (operation &rest args)
            (let ((inhibit-file-name-handlers
                   (cons handler (and (eq inhibit-file-name-operation operation)
                                      inhibit-file-name-handlers)))
                  (inhibit-file-name-operation operation))
              (if (not (eq operation 'write-region))
                  (apply operation args)
                (cl-incf calls)
                (should-not (nth 3 args))
                (let ((bytes (if (stringp (car args)) (car args)
                               (buffer-substring-no-properties
                                (car args) (cadr args)))))
                  (write-region (concat "encoded:" bytes) nil
                                (nth 2 args) nil 'silent))
                (pcase outcome
                  ('file-error (signal 'file-error '("Transform failed")))
                  ('quit (signal 'quit nil)))))))
    (unwind-protect
        (with-temp-buffer
          (dolist (result '(success file-error quit))
            (setq outcome result calls 0)
            (write-region "old\n" nil path nil 'silent)
            (set-file-modes path #o640)
            (let ((file-name-handler-alist
                   (cons (cons "\\.clutch-test\\'" handler)
                         file-name-handler-alist)))
              (cl-letf (((symbol-function 'clutch-result--map-export-batches)
                         (lambda (function done &optional _stream)
                           (funcall function (list (car rows)))
                           (funcall function (cdr rows))
                           (funcall done nil))))
                (should (eq (condition-case err
                                (progn
                                  (clutch-result--write-export-file
                                   'csv (cdr (assq 'csv clutch--result-export-kinds))
                                   path #'ignore :coding 'utf-8-with-signature
                                   :columns '("value"))
                                  'success)
                              (file-error (car err))
                              (quit 'quit))
                            result))))
            (should (= calls 1))
            (should (equal (with-temp-buffer
                             (set-buffer-multibyte nil)
                             (insert-file-contents-literally path)
                             (buffer-string))
                           (if (eq result 'success)
                               (concat "encoded:"
                                       (encode-coding-string
                                        (clutch--export-csv-content rows '("value"))
                                        'utf-8-with-signature))
                             "old\n")))
            (should (= (file-modes path) #o640))
            (should (equal (directory-files dir nil "\\`[^.]")
                           '("out.clutch-test")))))
      (delete-directory dir t))))

(ert-deftest clutch-test-streamed-export-preserves-symlinks ()
  "Export follows relative link chains and preserves their targets on failure."
  (dolist (existing '(t nil))
    (dolist (outcome '(success error quit incomplete))
      (let* ((dir (make-temp-file "clutch-export-link-" t))
             (target-dir (expand-file-name "data" dir))
             (target (expand-file-name "real.csv" target-dir))
             (link (expand-file-name "export.csv" dir))
             (middle (expand-file-name "current.csv" dir)))
        (unwind-protect
            (with-temp-buffer
              (make-directory target-dir)
              (when existing
                (write-region "old\n" nil target nil 'silent)
                (set-file-modes target #o640))
              (make-symbolic-link "data/real.csv" middle)
              (make-symbolic-link "current.csv" link)
              (setq-local clutch--result-columns '("value"))
              (cl-letf (((symbol-function 'read-file-name) (lambda (&rest _) link))
                        ((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                        ((symbol-function 'clutch--read-delimited-export-coding-system)
                         (lambda (_) 'utf-8))
                        ((symbol-function 'clutch-result--map-export-batches)
                         (lambda (function done &optional _stream)
                           (funcall function '(("new")))
                           (pcase outcome
                             ('error (error "Second page failed"))
                             ('quit (signal 'quit nil))
                             ('incomplete
                              (funcall function
                                       (list (list (make-clutch-db-value-preview
                                                    :type 'clob :length 1000
                                                    :text "preview")))))
                             (_ (funcall function '(("last")))
                                (funcall done nil))))))
                (should (eq (condition-case err
                                (progn (clutch--export-result 'csv 'file) 'success)
                              (error (car err))
                              (quit 'quit))
                            (if (eq outcome 'incomplete) 'user-error outcome))))
              (should (equal (file-symlink-p link) "current.csv"))
              (should (equal (file-symlink-p middle) "data/real.csv"))
              (if (or existing (eq outcome 'success))
                  (should (equal (with-temp-buffer
                                   (insert-file-contents target)
                                   (buffer-string))
                                 (if (eq outcome 'success)
                                     "value\nnew\nlast\n"
                                   "old\n")))
                (should-not (file-exists-p target)))
              (when existing
                (should (= (file-modes target) #o640)))
              (should (equal (directory-files dir nil "\\`[^.]")
                             '("current.csv" "data" "export.csv")))
              (should (equal (directory-files target-dir nil "\\`[^.]")
                             (when (or existing (eq outcome 'success))
                               '("real.csv")))))
          (delete-directory dir t))))))

(ert-deftest clutch-test-view-metadata-only-binary-as-preview ()
  "View a length-only JDBC BLOB as unavailable content with its actual size."
  (let ((value (car (clutch-jdbc--normalize-row '((:__type "blob" :length 3))))))
    (should (equal (string-trim-right
                    (plist-get (clutch--view-spec value '(:type-category blob)) :content))
                   "<BLOB preview; 3 total>"))))

(ert-deftest clutch-test-blob-view-switches-without-connection ()
  "View SQLite result bytes and switch formats after disconnecting."
  (clutch-test--with-sqlite-result (conn result) nil
      (concat "SELECT 'plain' AS value UNION ALL SELECT X'616263' "
              "UNION ALL SELECT CAST('[\"' || printf('%0*d', 65536, 0) || '\"]' AS BLOB) "
              "UNION ALL SELECT X'5B22FF225D' "
              "UNION ALL SELECT CAST(X'5B22' || printf('%0*d', 600, 0) || X'FF225D' AS BLOB) "
              "UNION ALL SELECT X'5B696E666F5D' "
              "UNION ALL SELECT CAST(X'5B22FF' || printf('%0*d', 65536, 0) || X'225D' AS BLOB) "
              "UNION ALL SELECT CAST(X'5B22' || printf('%0*d', 1021, 0) || "
              "X'E4B8AD' || printf('%0*d', 65536, 0) || X'225D' AS BLOB)")
    (clutch-db-disconnect conn)
    (clutch--goto-cell 0 0)
    (clutch-test--with-pop-to-buffer-capture viewer
      (call-interactively (key-binding (kbd "v")))
      (should (equal (buffer-name viewer) "*clutch-value*")))
    (dolist (case '((1 ("Text preview:\nabc") ("61 62 63"))
                    (2 ("showing first 1024 bytes")
                       ("5b 22 30 30" "showing first 256 bytes"))
                    (3 ("Hex preview:" "5b 22 ff 22 5d") ("Text preview:"))
                    (4 ("Hex preview:" "5b 22 30 30") ("Text preview:"))
                    (5 ("Text preview:\n[info]") ("5b 69 6e 66 6f 5d"))
                    (6 ("Hex preview:" "5b 22 ff") ("Text preview:"))
                    (7 ("Text preview:") ("Hex preview:"))))
      (pcase-let ((`(,row ,initial ,alternate) case))
        (ert-info ((format "SQLite result row %d" row))
          (clutch--goto-cell row 0)
          (clutch-test--with-pop-to-buffer-capture viewer
            (call-interactively (key-binding (kbd "v")))
            (should (equal (buffer-name viewer) "*clutch-blob*"))
            (with-current-buffer viewer
              (let ((original (buffer-string)))
                (dolist (part initial)
                  (should (string-search part original)))
                (call-interactively (key-binding (kbd "x")))
                (dolist (part alternate)
                  (should (string-search part (buffer-string))))
                (call-interactively (key-binding (kbd "x")))
                (should (equal (buffer-string) original))))))))))

(ert-deftest clutch-test-export-rejects-incomplete-binary-values ()
  "A BLOB byte preview is incomplete; decoded text remains usable."
  (let ((preview (car (clutch-jdbc--normalize-row
                       '((:__type "blob" :length 1000 :preview-base64 "AQID")))))
        (value (car (clutch-jdbc--normalize-row
                     '((:__type "blob" :length 4 :text "<r/>" :encoding "utf-8"))))))
    (let ((content (plist-get (clutch--view-spec preview '(:type-category blob))
                              :content)))
      (should (string-search "BLOB size: 1000 bytes" content))
      (should (string-search "01 02 03" content))
      (should (string-search "showing first 3 bytes" content)))
    (should-error (clutch--export-csv-content (list (list preview)) '("body"))
                  :type 'user-error)
    (should (equal (clutch--export-csv-content (list (list value)) '("body"))
                   "body\n<r/>\n"))))

(ert-deftest clutch-test-query-export-content-and-bounds ()
  "Direct export writes CSV/TSV without a grid, respecting SQL bounds."
  (require 'clutch-db-sqlite)
  (skip-unless (sqlite-available-p))
  (let ((conn (clutch-db-connect 'sqlite '(:database ":memory:")))
        (path (make-temp-file "clutch-query-export-")))
    (unwind-protect
        (progn
          (clutch-db-query conn "CREATE TABLE items(id INTEGER PRIMARY KEY, body TEXT)")
          (clutch-db-query conn "INSERT INTO items VALUES (1, '中文,a'), (2, 'a\"b'), (3, NULL), (4, ''), (5, 'last')")
          (dolist (case '(("SELECT id, body FROM items ORDER BY id" "csv" "utf-8-bom"
                           "id,body\n1,\"中文,a\"\n2,\"a\"\"b\"\n3,\n4,\"\"\n5,last\n" 3)
                          ("SELECT body AS payload, id AS item_id FROM items ORDER BY id LIMIT 1 OFFSET 1" "tsv" "utf-8"
                           "payload\titem_id\n\"a\"\"b\"\t2\n" 1)
                          ("WITH c AS (SELECT * FROM items) SELECT id, body FROM c WHERE 0" "csv" "utf-8"
                           "id,body\n" 1)))
            (pcase-let ((`(,sql ,format ,encoding ,expected ,query-count) case))
              (with-temp-buffer
                (clutch-mode)
                (setq-local clutch-connection conn)
                (insert "SELECT 'outside';\n" sql "; -- trailing comment\n")
                (goto-char (+ (point-min) (length "SELECT 'outside';\n") 1))
                (let ((clutch-result-max-rows 4)
                      (clutch-export-page-size 2)
                      (query (symbol-function 'clutch-db-query))
                      executed)
                  (cl-letf (((symbol-function 'read-file-name) (lambda (&rest _) path))
                            ((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                            ((symbol-function 'clutch-db-query)
                             (lambda (connection sql)
                               (push sql executed)
                               (funcall query connection sql)))
                            ((symbol-function 'clutch-result--check-pending-changes)
                             (lambda () (ert-fail "Export would discard staged edits"))))
                    (clutch-test--with-minibuffer-answers (list format encoding)
                      (call-interactively #'clutch-export-query)))
                  (should (= (length executed) query-count))
                  (should-not clutch--last-result-buffer)
                  (should-not (clutch-db--foreground-busy-p conn))
                  (should (equal (with-temp-buffer
                                   (insert-file-contents path)
                                   (buffer-string))
                                 expected))
                  (let ((bytes (with-temp-buffer
                                 (set-buffer-multibyte nil)
                                 (insert-file-contents-literally path)
                                 (buffer-string))))
                    (should (eq (string-prefix-p (unibyte-string #xef #xbb #xbf) bytes)
                                (equal encoding "utf-8-bom")))
                    (when (equal encoding "utf-8-bom")
                      (should-not (string-match-p (unibyte-string #xef #xbb #xbf)
                                                  (substring bytes 3))))))))))
      (delete-file path)
      (clutch-db-disconnect conn))))

(ert-deftest clutch-test-export-default-settings ()
  "Accept configured defaults in query and result file exports."
  (skip-unless (sqlite-available-p))
  (let* ((conn (clutch-db-connect 'sqlite '(:database ":memory:")))
         (dir (make-temp-file "clutch-export-defaults-" t))
         (source-dir (expand-file-name "source/" dir))
         (export-dir (expand-file-name "exports/" dir)))
    (unwind-protect
        (progn
          (make-directory source-dir)
          (make-directory export-dir)
          (dolist (custom '(nil t))
            (ert-info ((if custom "configured defaults" "original defaults"))
              (with-temp-buffer
                (clutch-mode)
                (setq-local clutch-connection conn
                            default-directory source-dir)
                (insert "SELECT 7 AS id, '中文' AS name, NULL AS missing, '' AS empty, 'NULL' AS marker")
                (let* ((clutch-export-default-format (if custom 'tsv 'csv))
                       (clutch-export-null-value-text (if custom "NULL" ""))
                       (clutch-csv-export-default-coding-system
                        (if custom 'utf-8 'utf-8-with-signature))
                       (clutch-export-default-directory (and custom export-dir))
                       (clutch-export-default-file-name (and custom "report.data"))
                       (path (expand-file-name (if custom "report.data" "export.csv")
                                               (if custom export-dir source-dir)))
                       (expected
                        (if custom
                            "id\tname\tmissing\tempty\tmarker\n7\t中文\tNULL\t\t\"NULL\"\n"
                          "id,name,missing,empty,marker\n7,中文,,\"\",NULL\n")))
                  (cl-letf (((symbol-function 'read-file-name)
                             (lambda (_prompt directory _default _mustmatch initial)
                               (expand-file-name initial (or directory default-directory)))))
                    (dolist (surface '(query result))
                      (if (eq surface 'query)
                          (clutch-test--with-minibuffer-answers '("" "")
                            (call-interactively #'clutch-export-query))
                        (setq-local clutch--result-columns
                                    '("id" "name" "missing" "empty" "marker")
                                    clutch--result-rows '((7 "中文" nil "" "NULL")))
                        (clutch-test--with-minibuffer-answers '("")
                          (clutch--export-result clutch-export-default-format 'file)))
                      (should (equal (with-temp-buffer
                                       (set-buffer-multibyte nil)
                                       (insert-file-contents-literally path)
                                       (buffer-string))
                                     (encode-coding-string
                                      expected clutch-csv-export-default-coding-system)))
                      (delete-file path)))
                  ;; The configured name is for CSV and TSV; SQL keeps its own.
                  (let (offered)
                    (cl-letf (((symbol-function 'read-file-name)
                               (lambda (_prompt directory _default _mustmatch initial)
                                 (setq offered (list directory initial))
                                 (expand-file-name initial directory)))
                              ((symbol-function 'clutch-result--write-export-file)
                               #'ignore)
                              ((symbol-function 'message) #'ignore))
                      (clutch--export-result 'insert 'file))
                    (should (equal offered
                                   (list (and custom export-dir) "export.sql")))))))))
      (clutch-db-disconnect conn)
      (delete-directory dir t))))

(ert-deftest clutch-test-query-export-rejects-unsupported-statements ()
  "Invalid exports and declined overwrites start no query or file writes.
An export is also refused before its prompts while a query runs on the
connection."
  (dolist (sql '("SELECT 1; SELECT 2" "DELETE FROM t" "SELECT * INTO copy FROM t"
                 "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d" "-- comment"))
    (with-temp-buffer
      (insert sql)
      (cl-letf (((symbol-function 'clutch--ensure-connection)
                 (lambda () (ert-fail "Invalid SQL reached the connection"))))
        (should-error (clutch-export-query (point-min) (point-max)) :type 'user-error))))
  (with-temp-buffer
    (insert "SELECT 1")
    (setq-local clutch-connection 'fake-conn)
    (let ((clutch--running-queries (make-hash-table :test 'eq)))
      (puthash 'fake-conn (list :buffer (current-buffer)) clutch--running-queries)
      (cl-letf (((symbol-function 'completing-read)
                 (lambda (&rest _) (ert-fail "A running query reached the prompts"))))
        (should (equal (cadr (should-error (clutch-export-query (point-min) (point-max))
                                           :type 'user-error))
                       "A query is running on this connection; C-g cancels it")))))
  (let ((path (make-temp-file "clutch-export-declined-")))
    (unwind-protect
        (with-temp-buffer
          (insert "SELECT 1")
          (setq-local clutch-connection (make-clutch-test-conn)
                      clutch--connection-params '(:backend sqlite))
          (write-region "original" nil path nil 'silent)
          (cl-letf (((symbol-function 'read-file-name) (lambda (&rest _) path))
                    ((symbol-function 'yes-or-no-p) (lambda (&rest _) nil)))
            (clutch-test--with-minibuffer-answers '("csv" "utf-8")
              (should-error (clutch-export-query (point-min) (point-max)) :type 'user-error))
            (setq-local clutch--result-columns '("id")
                        clutch--result-rows '((1)))
            (clutch-test--with-minibuffer-answers '("utf-8")
              (should-error (clutch--export-result 'csv 'file) :type 'user-error)))
          (should (equal (with-temp-buffer (insert-file-contents path) (buffer-string))
                         "original")))
      (delete-file path))))

(ert-deftest clutch-test-query-export-async-lifecycle ()
  "Direct export stays atomic on failure, cancel, kill, move and handler quit."
  (let ((another-conn (make-clutch-test-conn))
        (async-conn (make-clutch-test-conn)))
    (dolist (outcome '(success page-error cancelled cancel-refused cancel-error
                               killed moved quit incomplete))
      (ert-info ((symbol-name outcome))
        (let* ((dir (make-temp-file "clutch-query-export-async-" t))
               (path (expand-file-name "out.tsv" dir))
               (source (generate-new-buffer " *clutch-query-export*"))
               completions)
          (unwind-protect
              (clutch-test--with-async-statements finishes
                (write-region "original" nil path nil 'silent)
                (with-current-buffer source
                  (insert "SELECT id FROM t")
                  (setq-local clutch-connection async-conn)
                  (let ((clutch-export-page-size 2))
                    (cl-letf (((symbol-function 'clutch-db-sql-surface-p) (lambda (_conn _params) t))
                              ((symbol-function 'read-file-name) (lambda (&rest _) path))
                              ((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                              ((symbol-function 'clutch-db-build-paged-sql)
                               (lambda (_conn _sql page-num &rest _)
                                 (format "SELECT id FROM t PAGE %d" page-num)))
                              ((symbol-function 'message)
                               (lambda (fmt &rest args)
                                 (when (and fmt (string-prefix-p "Exported " fmt))
                                   (push (apply #'format-message fmt args)
                                         completions)))))
                      (clutch-test--with-minibuffer-answers '("tsv" "utf-8")
                        (clutch-export-query (point-min) (point-max)))
                      (funcall (cdar finishes)
                               (make-clutch-db-result :columns '((:name "id"))
                                                      :rows '((1) (2))) nil)
                      (ert-run-idle-timers)
                      (should (equal (caar finishes) "SELECT id FROM t PAGE 1"))
                      (should (equal (with-temp-buffer (insert-file-contents path)
                                                       (buffer-string)) "original"))
                      (pcase outcome
                        ((or 'cancelled 'cancel-refused 'cancel-error)
                         (cl-letf (((symbol-function 'clutch-db-interrupt-query)
                                    (lambda (_)
                                      (pcase outcome
                                        ('cancelled t)
                                        ('cancel-error
                                         (signal 'clutch-db-error '("Cancel refused")))))))
                           (clutch-cancel-query-or-quit)))
                        ('killed (kill-buffer source))
                        ('moved (setq-local clutch-connection another-conn)))
                      (let ((write (symbol-function 'write-region)))
                        (cl-letf (((symbol-function 'write-region)
                                   (lambda (&rest args)
                                     (if (eq outcome 'quit)
                                         (signal 'quit nil)
                                       (apply write args)))))
                          (if (eq outcome 'page-error)
                              (funcall (cdar finishes) nil '(clutch-db-error "query failed"))
                            (funcall (cdar finishes)
                                     (make-clutch-db-result
                                      ;; Oracle's later pages append an RN column.
                                      :columns '((:name "id") (:name "RN"))
                                      :rows (if (eq outcome 'incomplete)
                                                (list (list (make-clutch-db-value-preview
                                                             :type 'clob :length 100
                                                             :text "preview")))
                                              (if (memq outcome '(cancelled cancel-refused cancel-error))
                                                  '((3 99) (4 100))
                                                '((3 99))))) nil))
                          (should-not
                           (condition-case nil
                               (progn (ert-run-idle-timers) nil)
                             (quit t))))))))
                (should (= (length finishes) 2))
                (should-not (clutch-db--foreground-busy-p async-conn))
                (should-not (gethash async-conn clutch--running-queries))
                (should (equal completions
                               (when (eq outcome 'success)
                                 (list (format "Exported 3 rows to %s (utf-8)" path)))))
                (should (equal (with-temp-buffer (insert-file-contents path) (buffer-string))
                               (if (eq outcome 'success) "id\n1\n2\n3\n" "original")))
                (should (equal (directory-files dir nil "\\`[^.]") '("out.tsv"))))
            (when (buffer-live-p source) (kill-buffer source))
            (delete-directory dir t)))))))

(ert-deftest clutch-test-query-export-streams-when-the-backend-can ()
  "Direct export streams formatted text when the backend offers it.
It sends no paged query, asks for the format's delimiter, writes each part
in the chosen encoding and reports the rows the backend counted, and a
failed or cancelled stream leaves the destination and no temporary file
behind."
  (let ((async-conn (make-clutch-test-conn)))
    (pcase-dolist (`(,outcome ,kind)
                   '((success "tsv") (error "tsv") (cancelled "tsv")
                     (success "csv")))
      (ert-info ((format "%s %s" outcome kind))
        (let* ((dir (make-temp-file "clutch-query-export-stream-" t))
               (path (expand-file-name "out.tsv" dir))
               (source (generate-new-buffer " *clutch-query-export*"))
               (clutch-csv-delimiter ?\;)
               stream interrupted messages)
          (unwind-protect
              (clutch-test--with-async-statements finishes
                (write-region "original" nil path nil 'silent)
                (with-current-buffer source
                  (insert "SELECT id, name FROM t")
                  (setq-local clutch-connection async-conn)
                  (cl-letf (((symbol-function 'clutch-db-sql-surface-p)
                             (lambda (_conn _params) t))
                            ((symbol-function 'read-file-name) (lambda (&rest _) path))
                            ((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                            ((symbol-function 'clutch-db-delimited-export-async)
                             (lambda (&rest arguments) (setq stream arguments) t))
                            ((symbol-function 'clutch-db-interrupt-query)
                             (lambda (_conn) (setq interrupted t)))
                            ((symbol-function 'message)
                             (lambda (format &rest arguments)
                               (push (apply #'format format arguments) messages))))
                    (clutch-test--with-minibuffer-answers (list kind "utf-8-bom")
                      (clutch-export-query (point-min) (point-max)))
                    (pcase-let ((`(,conn ,sql ,delimiter ,header ,null-text
                                         ,function ,callback)
                                 stream))
                      (should (equal (list conn sql delimiter header null-text)
                                     (list async-conn "SELECT id, name FROM t"
                                           (if (equal kind "tsv") ?\t ?\;) t
                                           clutch-export-null-value-text)))
                      (funcall function "id\tname\n1\ta\n" 1)
                      (funcall function "2\t中文\n" 1)
                      (pcase outcome
                        ('success
                         (funcall callback (make-clutch-db-result :affected-rows 2) nil))
                        ('error
                         (funcall callback nil '(clutch-db-error "disk full")))
                        ('cancelled
                         (clutch-cancel-query-or-quit)
                         (should interrupted)
                         ;; A late batch must stop before even formatting its values.
                         (should (eq 'stop (funcall function
                                                    (list (list (make-clutch-db-value-preview
                                                                 :type 'blob :length 10)))
                                                    nil '("v"))))
                         (funcall callback nil
                                  '(clutch-db-error "canceling statement"))))
                      (ert-run-idle-timers))))
                (should-not finishes)
                (should-not (clutch-db--foreground-busy-p async-conn))
                (should-not (gethash async-conn clutch--running-queries))
                (should (equal (with-temp-buffer
                                 (set-buffer-multibyte nil)
                                 (insert-file-contents-literally path)
                                 (buffer-string))
                               (if (eq outcome 'success)
                                   (encode-coding-string "id\tname\n1\ta\n2\t中文\n"
                                                         'utf-8-with-signature)
                                 "original")))
                (should (equal (directory-files dir nil "\\`[^.]") '("out.tsv")))
                (when (eq outcome 'success)
                  (should (string-prefix-p "Exported 2 rows to" (car messages)))))
            (when (buffer-live-p source) (kill-buffer source))
            (delete-directory dir t)))))))

(ert-deftest clutch-test-file-export-pages-through-sqlite ()
  "Paged file output should equal complete formatting for every SQL format.
A result that cannot page on the server writes the rows it holds in the
same bounded batches."
  (require 'clutch-db-sqlite)
  (skip-unless (sqlite-available-p))
  (let ((conn (clutch-db-connect 'sqlite '(:database ":memory:")))
        (path (make-temp-file "clutch-export-pages-")))
    (unwind-protect
        (progn
          (clutch-db-query conn "CREATE TABLE items(id INTEGER PRIMARY KEY, body TEXT)")
          (clutch-db-query conn "INSERT INTO items VALUES (1, '中文,a'), (2, 'x'), (3, NULL), (4, ''), (5, 'z')")
          (clutch-test--with-result-state
              (:connection conn :base-query "SELECT id, body FROM items ORDER BY id"
               :last-query "SELECT id, body FROM items ORDER BY id"
               :columns '("id" "body")
               :column-defs '((:name "id" :type-category numeric)
                              (:name "body" :type-category text)))
            (setq-local clutch--result-source-table "items"
                        clutch--row-identity
                        (clutch-test--primary-row-identity "items" '("id") '(0)))
            (let ((clutch-result-max-rows 4)
                  (clutch-export-page-size 2)
                  (rows (clutch-db-result-rows
                         (clutch-db-query conn clutch--base-query))))
              (setq-local clutch--result-rows rows)
              (dolist (pageable '(t nil))
                (ert-info ((if pageable "server pages" "rows held locally"))
                  (setq-local clutch--result-server-pageable pageable)
                  (dolist (kind '(csv tsv insert update))
                    (dolist (omit-header '(nil t))
                      (let* ((spec (cdr (assq kind clutch--result-export-kinds)))
                             (content (plist-get spec :content))
                             (expected (if (memq kind '(csv tsv))
                                           (funcall content rows '("id" "body") omit-header)
                                         (funcall content rows)))
                             (calls 0)
                             (query (symbol-function 'clutch-db-query))
                             executed
                             (format-batch (symbol-function content)))
                        (cl-letf (((symbol-function 'read-file-name) (lambda (&rest _) path))
                                  ((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                                  ((symbol-function 'clutch--read-delimited-export-coding-system)
                                   (lambda (_) 'utf-8))
                                  ((symbol-function 'clutch-db-query)
                                   (lambda (connection sql)
                                     (push sql executed)
                                     (funcall query connection sql)))
                                  ((symbol-function content)
                                   (lambda (batch &rest args)
                                     (should (<= (length batch) 2))
                                     (cl-incf calls)
                                     (apply format-batch batch args))))
                          (clutch--export-result kind 'file omit-header))
                        (should (= calls 3))
                        (should (= (length executed) (if pageable 3 0)))
                        (should (equal expected (with-temp-buffer
                                                  (insert-file-contents path)
                                                  (buffer-string))))))))))))
      (delete-file path)
      (clutch-db-disconnect conn))))

(ert-deftest clutch-test-export-page-size-must-be-positive ()
  "Invalid page sizes fail both export paths before querying or writing data."
  (let ((path (make-temp-file "clutch-export-invalid-size-")))
    (unwind-protect
        (dolist (size '(0 -1 1.5 nil))
          (let ((clutch-export-page-size size))
            (write-region "original" nil path nil 'silent)
            (cl-letf (((symbol-function 'read-file-name) (lambda (&rest _) path)))
              (with-temp-buffer
                (setq-local clutch-connection (make-clutch-test-conn)
                            clutch--connection-params '(:backend sqlite))
                (insert "SELECT id FROM t")
                (clutch-test--with-minibuffer-answers '("csv" "utf-8")
                  (should-error (clutch-export-query (point-min) (point-max))
                                :type 'user-error)))
              (clutch-test--with-result-state
                  (:connection (make-clutch-test-conn)
                   :base-query "SELECT id FROM t" :server-pageable t)
                (should-error
                 (clutch-result--map-export-batches #'ignore #'ignore)
                 :type 'user-error)))
            (should (equal (with-temp-buffer
                             (insert-file-contents path) (buffer-string))
                           "original"))))
      (delete-file path))))

(ert-deftest clutch-test-export-ends-once-when-its-failure-cannot-be-shown ()
  "An export should end once even when showing a page's failure fails.
Its connection is released and its completion runs once, as a batch ends
when its continuation fails."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (clutch-test--with-async-statements finishes
        (clutch-test--init-result-state
         (list :columns '("id") :rows '((1)) :connection async-conn
               :base-query "SELECT id FROM t" :server-pageable t
               :result-max-rows 2))
        (let (completions)
          (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_conn _sql page-num &rest _)
                       (format "SELECT id FROM t PAGE %d" page-num)))
                    ((symbol-function 'clutch--present-statement-outcome)
                     (lambda (&rest _) (error "Display failed")))
                    ((symbol-function 'message) #'ignore))
            (clutch-result--read-query-batches "SELECT id FROM t" "SELECT id FROM t" 2
                                         #'ignore
                                         (lambda (err) (push err completions)))
            (funcall (cdar finishes) nil '(clutch-db-error "connection reset"))
            (ignore-errors (ert-run-idle-timers))
            (should (= (length completions) 1))
            (should-not (clutch-db--foreground-busy-p async-conn))))))))

(ert-deftest clutch-test-query-activity-calls-its-end-function-once ()
  "A query activity calls the function it was given once, however often it ends."
  (let ((clutch-db--foreground-connections (make-hash-table :test 'eq))
        (calls 0)
        interrupt)
    (with-temp-buffer
      (cl-letf (((symbol-function 'clutch--update-mode-line) #'ignore)
                ((symbol-function 'clutch--execution-refresh-start) #'ignore)
                ((symbol-function 'redisplay)
                 (lambda (&rest _) (when interrupt (signal 'quit nil)))))
        (let ((activity (clutch--begin-query-activity
                         'conn nil (lambda () (cl-incf calls)))))
          (should (clutch-db--foreground-busy-p 'conn))
          (clutch--end-query-activity activity)
          (clutch--end-query-activity activity)
          (should (= calls 1))
          (should-not (clutch-db--foreground-busy-p 'conn)))
        (setq interrupt t)
        (should (eq 'quit (condition-case nil (clutch--begin-query-activity 'conn)
                            (quit 'quit))))
        (should-not (clutch-db--foreground-busy-p 'conn))
        (should-not clutch--execution-start-time)))))

(defvar clutch-test--export-buffers nil
  "Buffers that `clutch-test--start-export' made in the running test.")

(defmacro clutch-test--with-global-export-limits (gc read &rest body)
  "Run BODY with the global GC threshold GC and process read size READ.
Both globals are put back afterwards, whatever BODY does, and the buffers
BODY started exports in are killed."
  (declare (indent 2) (debug t))
  `(let ((saved-gc (default-toplevel-value 'gc-cons-threshold))
         (saved-read (default-toplevel-value 'read-process-output-max))
         (clutch-test--export-buffers nil))
     (unwind-protect
         (progn
           (set-default-toplevel-value 'gc-cons-threshold ,gc)
           (set-default-toplevel-value 'read-process-output-max ,read)
           ,@body)
       (set-default-toplevel-value 'gc-cons-threshold saved-gc)
       (set-default-toplevel-value 'read-process-output-max saved-read)
       (mapc #'kill-buffer clutch-test--export-buffers))))

(defun clutch-test--start-export (query connection done)
  "Start an export of QUERY on CONNECTION in a new result buffer.
DONE is called with the outcome when the export ends.  Return the buffer,
which `clutch-test--with-global-export-limits' kills."
  (let ((buffer (generate-new-buffer " *clutch-export-limits*")))
    (push buffer clutch-test--export-buffers)
    (with-current-buffer buffer
      (clutch-test--init-result-state
       (list :columns '("id") :rows '((1)) :connection connection
             :base-query query :server-pageable t :result-max-rows 2))
      (clutch-result--read-query-batches query query 2 #'ignore done))
    buffer))

(ert-deftest clutch-test-export-raises-runtime-limits-while-it-runs ()
  "An export raises the GC threshold and process read size until it ends.
Garbage collection took most of the time of a large export at Emacs's
default threshold, and Emacs 29 reads from a process 4 KB at a time.  Every
way an export ends restores the limits, one the user already set higher
is kept, and one changed while the export ran is left as it was changed."
  (let ((async-conn (make-clutch-test-conn)))
    (dolist (ending '(success failure cancel))
      (ert-info ((format "ended by %s" ending))
        (clutch-test--with-global-export-limits 800000 4096
          (clutch-test--with-async-statements finishes
            (let (completions)
              (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
                         (lambda (_conn _sql page-num &rest _)
                           (format "SELECT id FROM t PAGE %d" page-num)))
                        ((symbol-function 'clutch-db-interrupt-query) (lambda (_conn) t))
                        ((symbol-function 'clutch--present-statement-outcome) #'ignore)
                        ((symbol-function 'message) #'ignore))
                (with-current-buffer
                    (clutch-test--start-export "SELECT id FROM t" async-conn
                                               (lambda (err) (push err completions)))
                  (should (>= gc-cons-threshold (* 16 1024 1024)))
                  (should (>= read-process-output-max 65536))
                  (pcase ending
                    ('success
                     (funcall (cdar finishes) (make-clutch-db-result :rows '((1))) nil))
                    ('failure
                     (funcall (cdar finishes) nil '(clutch-db-error "connection reset")))
                    ('cancel
                     (clutch-cancel-query-or-quit)
                     (funcall (cdar finishes) (make-clutch-db-result :rows '((1))) nil)))
                  (ert-run-idle-timers)
                  (should (= (length completions) 1))
                  (should (= gc-cons-threshold 800000))
                  (should (= read-process-output-max 4096)))))))))
    (clutch-test--with-global-export-limits (* 256 1024 1024) (* 1024 1024)
      (clutch-test--with-async-statements finishes
        (let (completions)
          (cl-letf (((symbol-function 'clutch--present-statement-outcome) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (with-current-buffer
                (clutch-test--start-export "SELECT id FROM t" async-conn
                                           (lambda (err) (push err completions)))
              (should (= gc-cons-threshold (* 256 1024 1024)))
              ;; Changed while the export ran: not ours to put back.
              (set-default-toplevel-value 'gc-cons-threshold (* 64 1024 1024))
              (funcall (cdar finishes) nil '(clutch-db-error "boom"))
              (ert-run-idle-timers)
              (should (= gc-cons-threshold (* 64 1024 1024)))
              (should (= read-process-output-max (* 1024 1024))))))))))

(ert-deftest clutch-test-export-limits-last-until-the-last-export-ends ()
  "Concurrent exports share the raised limits until the last one ends.
The first export to end used to put the lower values back under the other."
  (let ((conn-a (make-clutch-test-conn))
        (conn-b (make-clutch-test-conn)))
    (clutch-test--with-global-export-limits 800000 4096
      (clutch-test--with-async-statements finishes
        (let (a-done b-done)
          (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_conn sql page-num &rest _)
                       (format "%s PAGE %d" sql page-num)))
                    ((symbol-function 'clutch--present-statement-outcome) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (clutch-test--start-export "SELECT a" conn-a (lambda (err) (push err a-done)))
            (clutch-test--start-export "SELECT b" conn-b (lambda (err) (push err b-done)))
            (should (equal (mapcar #'car finishes)
                           '("SELECT b PAGE 0" "SELECT a PAGE 0")))
            (funcall (cdr (assoc "SELECT a PAGE 0" finishes))
                     (make-clutch-db-result :rows '((1))) nil)
            (ert-run-idle-timers)
            (should (= (length a-done) 1))
            (should-not b-done)
            (should (>= gc-cons-threshold (* 16 1024 1024)))
            (should (>= read-process-output-max 65536))
            (funcall (cdr (assoc "SELECT b PAGE 0" finishes))
                     (make-clutch-db-result :rows '((1))) nil)
            (ert-run-idle-timers)
            (should (= (length b-done) 1))
            (should (= gc-cons-threshold 800000))
            (should (= read-process-output-max 4096))))))))

(ert-deftest clutch-test-export-limits-ignore-temporary-bindings ()
  "An export that ends under a temporary binding still restores the globals.
Checked against the binding in force, it found its own raised values gone
and left them raised for good once the binding ended."
  (let ((async-conn (make-clutch-test-conn)))
    (clutch-test--with-global-export-limits 800000 4096
      (clutch-test--with-async-statements finishes
        (let (completions)
          (cl-letf (((symbol-function 'clutch--present-statement-outcome) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (clutch-test--start-export "SELECT id FROM t" async-conn
                                       (lambda (err) (push err completions)))
            (let ((gc-cons-threshold (* 5 1024 1024))
                  (read-process-output-max 8192))
              (funcall (cdar finishes) (make-clutch-db-result :rows '((1))) nil)
              (ert-run-idle-timers))
            (should (= (length completions) 1))
            (should (= (default-toplevel-value 'gc-cons-threshold) 800000))
            (should (= (default-toplevel-value 'read-process-output-max) 4096))))))))

(ert-deftest clutch-test-export-stops-when-its-result-loses-its-connection ()
  "An export whose result lost its connection should stop without showing the page.
The disconnect that cleared the result's connection also closed it, and the
page in flight then failed; showing that failure would put an error page in
a buffer that holds no connection, or holds another one."
  (let ((async-conn (make-clutch-test-conn)))
    (clutch-test--with-result-state
        (:columns '("id") :rows '((1)) :connection async-conn
                  :base-query "SELECT id FROM t" :server-pageable t :result-max-rows 2)
      (clutch-test--with-async-statements finishes
        (let (shown completions)
          (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_conn _sql page-num &rest _)
                       (format "SELECT id FROM t PAGE %d" page-num)))
                    ((symbol-function 'clutch--connection-alive-p)
                     (lambda (conn) (not (eq conn async-conn))))
                    ((symbol-function 'clutch--show-execution-error)
                     (lambda (&rest _) (setq shown t) "failed"))
                    ((symbol-function 'message) #'ignore))
            (clutch-result--read-query-batches "SELECT id FROM t" "SELECT id FROM t" 2
                                         #'ignore
                                         (lambda (err) (push err completions)))
            ;; A disconnect elsewhere clears the result's connection.
            (with-temp-buffer
              (clutch--invalidate-derived-buffers async-conn))
            (funcall (cdar finishes) nil
                     '(clutch-db-error
                       "Disconnected while the statement ran; its outcome is unknown"))
            (ert-run-idle-timers)
            (should-not shown)
            (should (= (length completions) 1))
            (should (string-match-p "connection changed"
                                    (error-message-string (car completions))))
            (should-not (clutch-db--foreground-busy-p async-conn))))))))

(ert-deftest clutch-test-export-stops-when-its-result-moves-during-a-synchronous-page ()
  "An export should stop when its result loses its connection during a page.
A backend that waits on the network synchronously runs timers while a page
runs, and a disconnect from one of them clears the result's connection."
  (require 'clutch-db-sqlite)
  (skip-unless (sqlite-available-p))
  (let ((conn (clutch-db-connect 'sqlite '(:database ":memory:")))
        (run-db-query (symbol-function 'clutch--run-db-query))
        pages completions)
    (unwind-protect
        (progn
          (clutch-db-query conn "CREATE TABLE n(i INTEGER PRIMARY KEY)")
          (clutch-db-query conn "INSERT INTO n VALUES (1), (2), (3), (4)")
          (clutch-test--with-result-state
              (:connection conn :base-query "SELECT i FROM n ORDER BY i"
               :last-query "SELECT i FROM n ORDER BY i"
               :server-pageable t :columns '("i"))
            (cl-letf (((symbol-function 'clutch--run-db-query)
                       (lambda (&rest args)
                         (push (nth 1 args) pages)
                         (prog1 (apply run-db-query args)
                           ;; A timer that runs while the page waits
                           ;; disconnects the result's connection.
                           (with-temp-buffer
                             (clutch--invalidate-derived-buffers conn)))))
                      ((symbol-function 'message) #'ignore))
              (clutch-result--read-query-batches
               "SELECT i FROM n ORDER BY i" "SELECT i FROM n ORDER BY i" 2
               #'ignore (lambda (err) (push err completions)))))
          (should (= (length pages) 1))
          (should (= (length completions) 1))
          (should (string-match-p "connection changed"
                                  (error-message-string (car completions)))))
      (clutch-db-disconnect conn))))

(ert-deftest clutch-test-file-export-of-many-pages-keeps-a-flat-stack ()
  "An export should fetch many synchronous pages without nesting them.
SQLite runs each page before its callback returns, which a recursive page
loop turns into a stack as deep as the pages are many."
  (require 'clutch-db-sqlite)
  (skip-unless (sqlite-available-p))
  (let ((conn (clutch-db-connect 'sqlite '(:database ":memory:")))
        (path (make-temp-file "clutch-export-many-"))
        exported)
    (unwind-protect
        (progn
          (clutch-db-query conn "CREATE TABLE n(i INTEGER PRIMARY KEY)")
          (clutch-db-query
           conn "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 800) INSERT INTO n SELECT i FROM c")
          (clutch-test--with-result-state
              (:connection conn :base-query "SELECT i FROM n ORDER BY i"
               :last-query "SELECT i FROM n ORDER BY i"
               :server-pageable t :columns '("i"))
            ;; Far fewer frames than pages: a page that nested the next
            ;; would run out of depth long before the last.
            (let ((clutch-export-page-size 1)
                  (max-lisp-eval-depth 1000))
              (cl-letf (((symbol-function 'message) #'ignore))
                (clutch-result--write-export-file
                 'csv (cdr (assq 'csv clutch--result-export-kinds)) path
                 (lambda (row-count) (setq exported row-count))
                 :coding 'utf-8 :columns '("i")))))
          (should (eql exported 800)))
      (delete-file path)
      (clutch-db-disconnect conn))))

(ert-deftest clutch-test-collect-all-export-rows-contract ()
  "Export row collection should page, reuse local rows, and reconnect when needed."
  (dolist (case '(("plain limit"
                   "SELECT id FROM t LIMIT 2" nil ((1) (2)) 100)
                  ("sorted limit"
                   "SELECT id FROM t LIMIT 3" ("id" . "DESC")
                   ((3) (2) (1)) 2)))
    (pcase-let ((`(,label ,query ,order-by ,rows ,max-rows) case))
      (ert-info ((format "nonpageable: %s" label))
        ;; The shared backend fails any query, so the rows must be local.
        (clutch-test--with-result-state
            (:connection (make-clutch-test-conn)
             :base-query query
             :last-query query
             :order-by order-by
             :server-pageable nil
             :rows rows)
          (let ((clutch-result-max-rows max-rows)
                collected)
            (clutch-result--collect-all-export-rows
             (lambda (all) (setq collected all)))
            (should (equal collected rows)))))))
  (ert-info ("reconnect before querying")
    (clutch-test--with-result-state
        (:connection 'stale-conn
         :base-query "SELECT id FROM t LIMIT 1"
         :last-query "SELECT id FROM t LIMIT 1"
         :server-pageable t)
      (let (ensured captured-conn)
        (cl-letf (((symbol-function 'clutch--ensure-connection)
                   (lambda ()
                     (setq ensured t)
                     (setq-local clutch-connection 'new-conn)))
                  ((symbol-function 'clutch-db-query)
                   (lambda (conn _sql)
                     (setq captured-conn conn)
                     (make-clutch-db-result :rows '((1))))))
          (let (collected)
            (clutch-result--collect-all-export-rows
             (lambda (all) (setq collected all)))
            (should (equal collected '((1)))))
          (should ensured)
          (should (eq captured-conn 'new-conn)))))))

(ert-deftest clutch-test-execute-select-detects-primary-key-before-first-render ()
  "Primary-key identity should be ready before the first result render."
  (let ((refresh (symbol-function 'clutch--refresh-display))
        (captured-identity :unset))
    (cl-letf (((symbol-function 'clutch--refresh-display)
               (lambda (&rest args)
                 (when (eq captured-identity :unset)
                   (setq captured-identity clutch--row-identity))
                 (apply refresh args))))
      (clutch-test--with-sqlite-result (conn result)
          '("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)"
            "INSERT INTO users VALUES (1, 'a')")
          "SELECT * FROM users"
        (should (eq (plist-get captured-identity :kind) 'primary-key))
        (should (equal (plist-get captured-identity :source-indices) '(0)))
        (should clutch--result-server-pageable)
        (should clutch--result-server-rewritable)))))

(ert-deftest clutch-test-result-pages-fetch-one-row-lookahead ()
  "Result pages should fetch one extra row to distinguish exact last pages.
The first page and the next page both trim that row before rendering, and
a full page has a next page only when a row follows it."
  (let ((clutch-result-max-rows 2))
    (dolist (case '(("(1), (2)" nil) ("(1), (2), (3), (4), (5)" t)))
      (pcase-let ((`(,values ,more) case))
        (ert-info ((format "rows: %s" values))
          (clutch-test--with-sqlite-result (conn result)
              (list "CREATE TABLE t (id INTEGER PRIMARY KEY)"
                    (concat "INSERT INTO t VALUES " values))
              "SELECT id FROM t ORDER BY id"
            (should (equal (mapcar #'car clutch--result-rows) '(1 2)))
            (should (eq (and clutch--page-has-more t) more))
            (should (= clutch--page-offset 0))
            (when more
              (clutch-result-next-page)
              (should (equal (mapcar #'car clutch--result-rows) '(3 4)))
              (should clutch--page-has-more)
              (should (= clutch--page-offset 2))
              (should (= clutch--page-current 1)))))))))

(ert-deftest clutch-test-execute-select-page-tailed-queries-stay-flat ()
  "Page-tailed SELECT shapes should execute directly without wrapper paging."
  (dolist (case `((offset
                   "SELECT id FROM users OFFSET 20"
                   ((:name "id"))
                   ((1))
                   nil)
                  (complex-limit
                   "SELECT c.*, cc.* FROM table_a AS c JOIN table_b AS cc ON c.id = cc.id LIMIT 10"
                   ((:name "id") (:name "name") (:name "id"))
                   ((1 "a" 1) (2 "b" 2))
                   ((1 "a" 1) (2 "b" 2)))
                  (duplicate-label-limit
                   "SELECT id AS dup, name AS dup FROM users LIMIT 10"
                   ((:name "dup") (:name "dup"))
                   ((1 "a"))
                   nil)))
    (pcase-let ((`(,label ,sql ,columns ,rows ,expected-rows) case))
      (ert-info ((format "case: %s" label))
        (let ((clutch--source-window (selected-window))
              (clutch--row-identity-cache (make-hash-table :test 'eq))
              (result-name "*clutch-test-result*")
              captured-sql)
          (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (&rest _args)
                       (error "Should not wrap page-tailed query results")))
                    ((symbol-function 'clutch-db-row-identity-candidates)
                     (lambda (&rest _args) nil))
                    ((symbol-function 'clutch--run-db-query)
                     (lambda (_conn query)
                       (setq captured-sql query)
                       (make-clutch-db-result
                        :columns columns
                        :rows rows))))
            (clutch-test--with-result-buffer (result-name)
              (clutch-test--execute-and-present sql 'fake-conn)
              (should (equal captured-sql sql))
              (with-current-buffer result-name
                (should-not clutch--result-server-pageable)
                (should-not clutch--result-server-rewritable)
                (should-not clutch--page-has-more)
                (when (eq label 'complex-limit)
                  (should-not clutch--result-source-table))
                (when expected-rows
                  (should (equal clutch--result-rows expected-rows)))))))))))

(ert-deftest clutch-test-execute-simple-limit-select-retains-edit-source ()
  "A simple SELECT with LIMIT should retain its staged-edit source table."
  (clutch-test--with-sqlite-result (conn result)
      '("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)"
        "INSERT INTO users VALUES (1, 'alice'), (2, 'bob')")
      "SELECT id, name FROM users LIMIT 1"
    ;; Adding the row identity keeps the query's limit.
    (should (equal (mapcar #'car clutch--result-rows) '(1)))
    (should-not clutch--result-server-pageable)
    (should-not clutch--result-server-rewritable)
    (should (equal clutch--result-source-table "users"))
    (should (equal (clutch--result-source-table-or-user-error "edit cell")
                   "users"))
    (should (eq (plist-get clutch--row-identity :kind) 'primary-key))))

(ert-deftest clutch-test-execute-select-duplicate-labels-are-not-rewritable ()
  "Duplicate result labels should remain pageable but not relation-rewritable."
  (clutch-test--with-sqlite-result (conn result)
      '("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)"
        "INSERT INTO users VALUES (1, 'a')")
      "SELECT id AS dup, name AS dup FROM users"
    (should clutch--result-server-pageable)
    (should-not clutch--result-server-rewritable)))

(ert-deftest clutch-test-execute-select-honors-result-context-overrides ()
  "Internal filter SQL should keep the verified relation source capabilities."
  (let ((clutch--row-identity-cache (make-hash-table :test 'eq))
        (clutch--source-window (selected-window))
        (result-context
         '(:server-pageable t
           :row-identity-prep
           (:sql "SELECT id, name, `id` AS `clutch__rid_0` FROM users")))
        (result-name "*clutch-test-result*")
        (sql "SELECT * FROM (SELECT id, name FROM users) AS _clutch_filter WHERE id > 1")
        captured-base-sql)
    (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
               (lambda (_conn base-sql _page-num _page-size
                              &optional _order-by _page-offset)
                 (setq captured-base-sql base-sql)
                 base-sql))
              ((symbol-function 'clutch-db-row-identity-candidates)
               (lambda (&rest _args)
                 (error "Should use context row identity prep")))
              ((symbol-function 'clutch--run-db-query)
               (lambda (_conn _query)
                 (make-clutch-db-result
                  :columns '((:name "id") (:name "name"))
                  :rows '((2 "bob"))))))
      (clutch-test--with-result-buffer (result-name)
        (clutch-test--execute-and-present sql 'fake-conn result-context)
        (should (string-match-p "`id` AS `clutch__rid_0`"
                                captured-base-sql))))))

(ert-deftest clutch-test-query-confirmation-policy ()
  "Confirmation should follow the high-risk policy and the statement's risk.
High-risk SQL, TRUNCATE included, requires one typed confirmation by
default, which proceeds only for the exact token YES; the policy can ask a
simple question instead, or nothing.  A DELETE in or after a WITH clause
asks as a plain DELETE does."
  (should (eq (default-value 'clutch-high-risk-query-confirmation) 'typed))
  ;; Each typed answer is one typed prompt; SIMPLE counts the others.
  (dolist (case
           '((typed "UPDATE users SET x=1" ("NO") 0 cancelled)
             (typed "UPDATE users SET x=1" ("YES") 0 nil)
             (typed "TRUNCATE TABLE users" ("YES") 0 nil)
             (yes-or-no "TRUNCATE TABLE users" () 1 nil)
             (nil "TRUNCATE TABLE users" () 0 nil)
             (typed "WITH d AS (DELETE FROM users RETURNING id) SELECT * FROM d"
                    ("YES") 0 nil)
             (typed "WITH d AS (DELETE FROM users WHERE id = 1 RETURNING id) SELECT * FROM d"
                    () 1 nil)
             (typed "WITH old AS (SELECT 1) DELETE FROM users WHERE id = 1"
                    () 1 nil)
             (typed "WITH i AS (INSERT INTO users VALUES (1) RETURNING id) SELECT * FROM i"
                    () 0 nil)))
    (pcase-let ((`(,policy ,sql ,typed ,simple ,cancelled) case))
      (ert-info ((format "%s policy, answers %S: %s" policy typed sql))
        (let ((clutch-high-risk-query-confirmation policy)
              (asked 0))
          (cl-letf (((symbol-function 'yes-or-no-p)
                     (lambda (&rest _args) (cl-incf asked) t)))
            (clutch-test--with-minibuffer-answers typed
              (if cancelled
                  (should-error (clutch--confirm-query-execution sql)
                                :type 'user-error)
                (should-not (clutch--confirm-query-execution sql)))))
          (should (= asked simple)))))))

(ert-deftest clutch-test-preview-execution-sql-uses-result-pending-batch ()
  "Preview in result mode should show generated SQL for staged result changes."
  (clutch-test--with-isolated-metadata-caches
    (clutch-test--with-result-state
        (:connection (make-clutch-test-conn
                      :table "users"
                      :columns '((:name "id" :type "int")
                                 (:name "name" :type "text")
                                 (:name "note" :type "text")))
         :columns '("id" "name" "note")
         :source-table "users"
         :rows '((1 "alice" "x") (2 "bob" "y"))
         :row-identity (clutch-test--primary-row-identity "users" '("id") '(0))
         :pending-inserts '((("id" . "3") ("name" . "cat") ("note" . "NULL")))
         :pending-edits (list (cons (cons (vector 1) 1) "lynx"))
         :pending-deletes (list (vector 2)))
      (let (captured)
        (cl-letf (((symbol-function 'clutch--preview-sql-buffer)
                   (lambda (sql &optional _product) (setq captured sql))))
          (clutch-result--preview-sql)
          (should (equal captured
                         (mapconcat #'identity
                                    '("INSERT INTO \"users\" (\"id\", \"name\", \"note\") VALUES ('3', 'cat', 'NULL');"
                                      "UPDATE \"users\" SET \"name\" = 'lynx' WHERE \"id\" = 1;"
                                      "DELETE FROM \"users\" WHERE \"id\" = 2;")
                                    "\n"))))))))

(ert-deftest clutch-test-execute-page-reapplies-active-local-sort ()
  "Paging should apply an active local sort to each newly loaded page."
  (let ((clutch-result-max-rows 3))
    (clutch-test--with-sqlite-result (conn result)
        '("CREATE TABLE complex_result (id INTEGER PRIMARY KEY, score INTEGER)"
          "INSERT INTO complex_result VALUES (1, 30), (2, 10), (3, 20), (4, 30), (5, 10), (6, 20)")
        ;; Duplicate labels keep the sort local.
        "SELECT id AS score, score AS score FROM complex_result ORDER BY id"
      (clutch-result--sort "score" nil 1)
      (clutch-result-next-page)
      (should (equal (mapcar #'car clutch--result-rows) '(5 6 4)))
      (should (= clutch--local-sort-column-index 1))
      (should (equal (mapcar #'car clutch--local-sort-original-rows)
                     '(4 5 6))))))

(ert-deftest clutch-test-count-total-refuses-limited-and-locking-queries ()
  "Counting must respect pagination and locks, including locks in a subquery."
  (dolist (case '(("SELECT * FROM t LIMIT 10" nil "Server-side count")
                  ("SELECT * FROM t FOR UPDATE" t "lock additional rows")
                  ("SELECT * FROM (SELECT * FROM t FOR /* row */ KEY SHARE) q" t "lock additional rows")))
    (pcase-let ((`(,sql ,pageable ,reason) case))
      (clutch-test--with-result-state
          (:connection (make-clutch-test-conn) :server-pageable pageable :base-query sql)
        (should (string-match-p reason (error-message-string
                                        (should-error (clutch-result-count-total) :type 'user-error))))))))

(ert-deftest clutch-test-row-locking-select-runs-verbatim-and-skips-rewrites ()
  "Row-locking SELECTs must not gain pagination tails or replay locks."
  (require 'clutch-db-mysql)
  (let ((mysql-default (make-mysql-conn :status-flags #x0002))
        (mysql-nbe (make-mysql-conn :status-flags #x0202)))
    (pcase-dolist (`(,conn ,sql)
                   `((,mysql-default "SELECT id FROM items WHERE note = 'don\\'t' FOR UPDATE")
                     (,mysql-default "SELECT id FROM items FOR # lock\nUPDATE")
                     (,mysql-nbe "SELECT id FROM items WHERE note = 'abc\\' FOR UPDATE")))
      (ert-info (sql)
        (let (executed outcome)
          (cl-letf (((symbol-function 'clutch-db-live-p) (lambda (_) t))
                    ((symbol-function 'clutch-db-query-async) (lambda (&rest _) nil))
                    ((symbol-function 'clutch-db-query)
                     (lambda (_conn sent)
                       (push sent executed)
                       (make-clutch-db-result
                        :connection conn
                        :columns '((:name "id" :type-category numeric))
                        :rows '((1)))))
                    ((symbol-function 'clutch--prepare-row-identity-query)
                     (lambda (_conn s) (list :sql s))))
            (clutch--execute-statement-attempt sql conn t nil nil
                                               (lambda (res) (setq outcome res))))
          (should (equal executed (list sql)))
          (should-not (plist-get outcome :server-pageable))))))
  (with-temp-buffer
    (insert "SELECT id FROM items FOR UPDATE")
    (goto-char (point-min))
    (setq-local clutch-connection (make-clutch-test-conn :backend 'pg))
    (cl-letf (((symbol-function 'clutch--ensure-connection) #'ignore))
      (should (string-match-p
               "row-locking"
               (error-message-string
                (should-error (clutch-export-query (point-min) (point-max))
                              :type 'user-error))))
      (should (string-match-p
               "row-locking"
               (error-message-string
                (should-error (clutch-explain-plan (point-min) (point-max) t)
                              :type 'user-error)))))))

(ert-deftest clutch-test-result-query-commands-ensure-connection-before-query ()
  "Result query commands should reconnect before querying."
  (dolist (command '(page count))
    (ert-info ((format "command: %s" command))
      (with-temp-buffer
        (let (ensured captured-conn)
          (setq-local clutch-connection 'stale-conn
                      clutch--base-query "SELECT * FROM t"
                      clutch--result-server-pageable t
                      clutch--result-server-rewritable t
                      clutch-result-max-rows 100)
          (cl-letf (((symbol-function 'clutch--ensure-connection)
                     (lambda ()
                       (setq ensured t)
                       (setq-local clutch-connection 'new-conn)))
                    ((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_conn _sql _page-num _page-size
                              &optional _order-by _page-offset)
                       "SELECT * FROM paged"))
                    ((symbol-function 'clutch-db-build-count-sql)
                     (lambda (_conn _sql) "SELECT COUNT(*)"))
                    ((symbol-function 'clutch-db-query)
                     (lambda (conn _sql)
                       (setq captured-conn conn)
                       (make-clutch-db-result :columns nil :rows '((3)))))
                    ((symbol-function 'clutch--refresh-display) #'ignore)
                    ((symbol-function 'clutch--refresh-footer-line) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (pcase command
              ('page (clutch-result--execute-page 0))
              ('count
               (clutch-result-count-total)
               (should (= clutch--page-total-rows 3))))
            (should ensured)
            (should (eq captured-conn 'new-conn))))))))

(ert-deftest clutch-test-execute-page-remembers-error-details-and-debug-event ()
  "Paging failures should populate `current-buffer' error details and trace.
The page stays, and the message says so."
  (let ((clutch-debug-mode t)
        (raw-message "Connection refused (host=db.example.com, port=3306)")
        messages)
    (clutch--clear-debug-capture)
    (clutch-test--with-sqlite-result (conn result)
        '("CREATE TABLE t (id INTEGER PRIMARY KEY)" "INSERT INTO t VALUES (1)")
        "SELECT * FROM t"
      (cl-letf (((symbol-function 'message)
                 (lambda (format-string &rest args)
                   (push (apply #'format format-string args) messages)))
                ((symbol-function 'clutch-db-query)
                 (lambda (_conn _sql)
                   (signal 'clutch-db-error (list raw-message)))))
        (let ((display-summary
               (clutch--humanize-db-error raw-message)))
          (clutch-result--execute-page 0)
          (should (equal (mapcar #'car clutch--result-rows) '(1)))
          (should (string-suffix-p "(result unchanged)" (car messages)))
          (let* ((details clutch--buffer-error-details)
                 (diag (plist-get details :diag))
                 (debug-text (clutch-test--debug-buffer-string)))
            (should details)
            (should (eq (plist-get details :backend) 'sqlite))
            (should (equal (plist-get details :summary)
                           (clutch--humanize-db-error raw-message)))
            (should (equal (plist-get diag :raw-message) raw-message))
            (should (equal (plist-get (plist-get diag :context) :sql)
                           "SELECT * FROM t"))
            (should (string-match-p "Phase: error" debug-text))
            (should (string-match-p
                     (regexp-quote display-summary) debug-text))))))))

(ert-deftest clutch-test-execute-dml-skips-debug-backend-lookup-when-disabled ()
  "DML execution should not consult debug-only backend state when debug is off."
  (with-temp-buffer
    (let ((clutch-debug-mode nil)
          rendered)
      (cl-letf (((symbol-function 'clutch-db-backend-key)
                 (lambda (_conn)
                   (error "Debug-disabled path should not resolve backend key")))
                ((symbol-function 'clutch--run-db-query)
                 (lambda (_conn _sql)
                   (make-clutch-db-result :affected-rows 1)))
                ((symbol-function 'clutch-result--display)
                 (lambda (result sql _elapsed)
                   (setq rendered (list result sql)))))
        (should (clutch-test--execute-and-present
                 "UPDATE demo SET enabled = 1 WHERE id = 1" 'fake-conn))
        (should (equal (cadr rendered)
                       "UPDATE demo SET enabled = 1 WHERE id = 1"))
        (should (= (clutch-db-result-affected-rows (car rendered)) 1))))))

(ert-deftest clutch-test-result-sql-commands-use-effective-filtered-query ()
  "Result SQL commands should consume the active filtered query.
Result workflows reuse the filtered SQL, not just display the filter, and
the filter wraps the base query, not the last query run."
  :tags '(:smoke)
  (dolist (command '(effective-query rerun preview))
    (ert-info ((format "command: %s" command))
      (with-temp-buffer
        (clutch-result-mode)
        (let ((filtered
               "SELECT * FROM (SELECT * FROM t) AS _clutch_filter WHERE id = 1")
              captured)
          (setq-local clutch-connection 'fake-conn
                      clutch--base-query "SELECT * FROM t"
                      clutch--last-query "SELECT * FROM t WHERE id > 0"
                      clutch--where-filter "id = 1")
          (cl-letf (((symbol-function 'clutch--execute)
                     (lambda (sql &optional context)
                       (setq captured (list sql context))))
                    ((symbol-function 'clutch--preview-sql-buffer)
                     (lambda (sql &optional _product)
                       (setq captured sql))))
            (pcase command
              ('effective-query
               (should (equal (clutch-result--effective-query) filtered)))
              ('rerun
               (clutch-result-rerun)
               (should (equal (car captured) filtered))
               ;; The filter goes with it, so the new result keeps it.
               (should (equal (plist-get (nth 1 captured) :where-filter)
                              "id = 1")))
              ('preview
               (clutch-result--preview-sql)
               (should (equal captured filtered))))))))))

(ert-deftest clutch-test-oracle-console-keeps-plsql-units ()
  (with-temp-buffer
    (clutch-mode)
    (setq-local clutch-connection (make-clutch-jdbc-conn :driver 'oracle))
    (let ((clutch-high-risk-query-confirmation 'typed))
      (cl-letf (((symbol-function 'read-string) (lambda (&rest _) "no")))
        ;; Compiling a stored procedure does not execute its body.
        (should-not (clutch--confirm-query-execution
                     "CREATE OR REPLACE PROCEDURE p AS BEGIN NULL; DELETE FROM logs; END;"))
        (should-error (clutch--confirm-query-execution "BEGIN UPDATE demo SET val=1 WHERE id=1; DELETE FROM logs; END;")
                      :type 'user-error))
      (cl-letf (((symbol-function 'yes-or-no-p) (lambda (&rest _) nil)))
        (dolist (body '("DELETE FROM logs WHERE id=1;" "NULL; DELETE FROM logs WHERE id=1;"
                        "IF flag THEN DELETE FROM logs WHERE id=1; END IF;"
                        "IF flag THEN NULL; ELSE DELETE FROM logs WHERE id=1; END IF;"
                        "FOR i IN 1..2 LOOP DELETE FROM logs WHERE id=i; END LOOP;"))
          (should-error (clutch--confirm-query-execution
                         (concat "BEGIN " body " END;"))
                        :type 'user-error))
        (should-not (clutch--confirm-query-execution
                     "BEGIN UPDATE demo SET val=CASE WHEN val=1 THEN 2 ELSE 3 END WHERE id=1; END;"))))
    (let ((sql "SELECT 1 FROM dual WHERE 'x'=q'[it's;fine]'"))
      (with-temp-buffer
        (clutch-repl-mode)
        (setq-local clutch-connection (make-clutch-jdbc-conn :driver 'oracle))
        (should-not (clutch-repl--input-complete-p sql))
        (should (clutch-repl--input-complete-p (concat sql ";")))))
    (dolist (block '("DECLARE s VARCHAR2(80) := q'[it's;\n/\nstill text]';\n\nBEGIN NULL; END;"
                     "-- install\nCREATE OR /* note */ REPLACE PROCEDURE p AS BEGIN NULL; END;"))
      (erase-buffer)
      (insert block)
      (search-backward "NULL")
      (pcase-let ((`(,beg . ,end) (clutch--dwim-bounds-at-point)))
        (should (equal (buffer-substring-no-properties beg end) block)))
      (should (equal (mapcar #'car (clutch--split-statement-specs
                                    (concat "SELECT 1 FROM dual;\n" block "\n / \nSELECT 2 FROM dual;")))
                     (list "SELECT 1 FROM dual" block "SELECT 2 FROM dual"))))))

(ert-deftest clutch-test-cassandra-dwim-keeps-a-whole-batch ()
  "Point inside a batch must select the batch, even without a final semicolon."
  (let ((batch "BEGIN BATCH\nINSERT INTO t (id) VALUES (1);\n\nINSERT INTO t (id) VALUES (2)\nAPPLY BATCH"))
    (dolist (suffix '("" ";\nSELECT * FROM t;"))
      (with-temp-buffer
        (clutch-mode)
        (setq-local clutch-connection (make-clutch-jdbc-conn :driver 'cassandra))
        (insert batch suffix)
        (search-backward "INSERT")
        (pcase-let ((`(,beg . ,end) (clutch--dwim-bounds-at-point)))
          (should (equal (buffer-substring-no-properties beg end) batch)))))))

(ert-deftest clutch-test-statement-bounds-leave-trailing-comments-behind ()
  "Point on a statement or on its trailing comment picks that statement.
The previous line's comment used to lead the next statement, so the flash
covered it and point at the end of that line picked the next statement."
  (with-temp-buffer
    (insert "UPDATE a SET n = 1; -- first\nUPDATE b SET n = 2; -- second\n")
    (cl-flet ((picked (needle)
                (goto-char (point-min))
                (search-forward needle)
                (let ((bounds (clutch--dwim-bounds-at-point)))
                  (buffer-substring-no-properties (car bounds) (cdr bounds)))))
      (should (equal (picked "UPDATE a") "UPDATE a SET n = 1"))
      (should (equal (picked "first") "UPDATE a SET n = 1"))
      (should (equal (picked "UPDATE b") "UPDATE b SET n = 2"))
      (should (equal (picked "second") "UPDATE b SET n = 2")))))

(ert-deftest clutch-test-preview-leaves-the-result-buffer-selected ()
  "\\`C-c C-c' after previewing SQL should submit from the result buffer.
The preview is in `sql-mode', where \\`C-c C-c' sends to an SQL process."
  (clutch-test--with-result-state (:base-query "UPDATE t SET a = 1 WHERE id = 1")
    (let ((result (current-buffer)))
      (unwind-protect
          (save-window-excursion
            (delete-other-windows)
            (split-window)
            (switch-to-buffer result)
            (call-interactively
             (oref (clutch-test--transient-suffix-for-key 'clutch-result-dispatch "x")
                   command))
            (should (eq (window-buffer (selected-window)) result))
            (should (eq (key-binding (kbd "C-c C-c")) #'clutch-result-submit))
            (should (get-buffer-window "*clutch-preview*")))
        (when-let* ((preview (get-buffer "*clutch-preview*")))
          (kill-buffer preview))))))

(ert-deftest clutch-test-preview-sql-buffer-uses-local-connection-product ()
  "SQL previews should use their source dialect without changing the default."
  (let ((default-product (default-value 'sql-product)))
    (unwind-protect
        (save-window-excursion
          (clutch--preview-sql-buffer
           "SELECT NVL(name, 0) FROM DUAL" 'oracle)
          (with-current-buffer "*clutch-preview*"
            (font-lock-ensure)
            (should (local-variable-p 'sql-product))
            (should (eq sql-product 'oracle))
            (goto-char (point-min))
            (search-forward "NVL")
            (should (get-text-property (match-beginning 0) 'face)))
          (should (eq (default-value 'sql-product) default-product)))
      (when-let* ((preview (get-buffer "*clutch-preview*")))
        (kill-buffer preview)))))

(ert-deftest clutch-test-statement-breaks-respect-mysql-backslash-escapes ()
  "A MySQL escaped quote must not end the literal and split the statement.
Splitting there would send the fragment before the semicolon as a whole
statement."
  (let* ((sql "UPDATE t SET note = 'it\\'s here; keep' WHERE id = 1; SELECT 2;")
         (mysql (clutch-db-sql-dialect 'mysql))
         (inside (string-search "; keep" sql)))
    ;; Only the two real terminators, both outside the literal.
    (should (equal (clutch-db-sql-statement-breaks sql mysql)
                   (list (string-search ";" sql (string-search "id = 1" sql))
                         (1- (length sql)))))
    ;; Without the dialect the escaped quote is read as the literal's end, so
    ;; the semicolon inside the value is taken for a statement terminator.
    (should (member inside (clutch-db-sql-statement-breaks sql)))
    (should-not (member inside (clutch-db-sql-statement-breaks sql mysql)))
    ;; A trailing backslash keeps its standard meaning where the dialect has
    ;; no backslash escape, so the literal still ends at the closing quote.
    (should (= (length (clutch-db-sql-statement-breaks
                        "SELECT 'a\\'; SELECT 2;"))
               2))
    (should (equal (clutch-db-sql-mask-literal-or-comment
                    "SELECT 'a\\'b' FROM t" mysql)
                   "SELECT '    ' FROM t"))))

(ert-deftest clutch-test-sql-dialect-rules ()
  "Dialect lookup should only claim rules a product actually has."
  (should (equal (clutch-db-sql-dialect 'postgres) '(:dollar-quotes t)))
  (should (equal (clutch-db-sql-dialect 'mysql) '(:backslash-escapes t :hash-comments t)))
  (dolist (product '(sqlite ms))
    (should (plist-get (clutch-db-sql-dialect product) :bracket-identifiers)))
  (should (equal (clutch-db-sql-dialect 'oracle) '(:plsql t :oracle-quotes t)))
  (dolist (product '(db2 nil))
    (should-not (clutch-db-sql-dialect product))))

(ert-deftest clutch-test-statement-breaks-ignore-postgresql-dollar-quotes ()
  "Dollar-quoted function bodies should remain one executable statement."
  (dolist (case '(("$$" . "PERFORM 1; PERFORM 2;")
                  ("$body$" . "SELECT ';'; RETURN;")))
    (let* ((pg (clutch-db-sql-dialect 'postgres))
           (delimiter (car case))
           (body (cdr case))
           (sql (format (concat "CREATE FUNCTION f() RETURNS void AS %s%s%s "
                                "LANGUAGE plpgsql; SELECT 2;")
                        delimiter body delimiter))
           (body-open (string-search delimiter sql))
           (body-close (+ (string-search delimiter sql
                                          (+ body-open (length delimiter)))
                          (length delimiter)))
           (breaks (clutch-db-sql-statement-breaks sql pg)))
      (ert-info ((format "delimiter: %s" delimiter))
        (should (= (length breaks) 2))
        (should (cl-every (lambda (offset) (>= offset body-close)) breaks)))))
  (should (= (length (clutch-db-sql-statement-breaks
                      "SELECT $1; SELECT 2;" (clutch-db-sql-dialect 'postgres)))
             2))
  (should (= (length (clutch-db-sql-statement-breaks
                      "SELECT $tag$; SELECT 2;"))
             2))
  (should (= (length (clutch-db-sql-statement-breaks
                      "SELECT foo$tag$; SELECT 2;"
                      (clutch-db-sql-dialect 'postgres)))
             2))
  (string-match "needle" "needle")
  (let ((saved-match-data (match-data)))
    (clutch-db-sql-statement-breaks
     (concat "SELECT " (mapconcat #'identity
                                  (make-list 4000 "$1") ",") ";")
     (clutch-db-sql-dialect 'postgres))
    (should (equal (match-data) saved-match-data))))

(ert-deftest clutch-test-postgresql-statement-bounds-enable-dollar-quotes ()
  "Query bounds should enable dollar quotes only for PostgreSQL products."
  (let ((sql (concat "CREATE FUNCTION f() RETURNS void AS $$"
                     "PERFORM 1; PERFORM 2;"
                     "$$ LANGUAGE plpgsql; SELECT 2;")))
    (with-temp-buffer
      (insert sql)
      (search-backward "PERFORM 1")
      (let ((clutch--conn-sql-product 'postgres))
        (pcase-let ((`(,beg . ,end) (clutch--statement-bounds-at-point)))
          (should (equal (string-trim
                          (buffer-substring-no-properties beg end))
                         (substring sql 0 (string-search "; SELECT" sql)))))))))

(ert-deftest clutch-test-execute-params-fallback-renders-params-into-the-sql ()
  "Fallback parameter execution should render each parameter into its SQL.
Scalars render via escape helpers.  A parameter whose JSON serialization
fails signals before any SQL is sent."
  (let ((conn (make-clutch-test-conn))
        (payload (make-hash-table :test 'equal)))
    (puthash "key" "value" payload)
    (pcase-dolist (`(,sql ,params ,sent)
                   `(("UPDATE demo SET name = ?, age = ? WHERE note IS ?"
                      ("alice" 7 nil)
                      "UPDATE demo SET name = 'alice', age = 7 WHERE note IS NULL")
                     ("INSERT INTO demo(payload) VALUES (?)" (,payload) nil)))
      (ert-info (sql)
        (let (captured-sql)
          (cl-letf (((symbol-function 'json-serialize)
                     (lambda (_value)
                       (signal 'wrong-type-argument '("json serialization failed"))))
                    ((symbol-function 'clutch-db-query)
                     (lambda (_conn sql)
                       (setq captured-sql sql)
                       'ok)))
            (if sent
                (should (eq (clutch-db-execute-params conn sql params) 'ok))
              (should (string-match-p
                       "Cannot serialize parameter value as JSON"
                       (cadr (should-error
                              (clutch-db-execute-params conn sql params)
                              :type 'clutch-db-error)))))
            (should (equal captured-sql sent))))))))

(ert-deftest clutch-test-execute-statements-remembers-error-details ()
  "Batch statement failures should store details for early and final errors."
  (dolist (case '((nil
                   "INSERT INTO first VALUES (1);\nINSERT INTO second VALUES (2);"
                   "INSERT INTO first VALUES (1)" 1 "first")
                  (("CREATE TABLE ok_rows (n INT)")
                   "INSERT INTO ok_rows VALUES (1);\nINSERT INTO broken_rows VALUES (2);"
                   "INSERT INTO broken_rows VALUES (2)" 2 "broken_rows")))
    (pcase-let ((`(,setup ,sql ,broken-sql ,statement-index ,table) case))
      (clutch-test--with-sqlite-connection conn
        (let ((clutch-debug-mode t)
              (missing (concat "no such table: " table))
              result)
          (clutch--clear-debug-capture)
          (unwind-protect
              (save-window-excursion
                (with-temp-buffer
                  (clutch-mode)
                  (setq-local clutch-connection conn
                              clutch--connection-params
                              '(:backend sqlite :database ":memory:"))
                  (dolist (statement setup)
                    (clutch-db-query conn statement))
                  (insert sql)
                  (let ((signaled (should-error (clutch-execute-buffer)
                                                :type 'user-error)))
                    (setq result clutch--last-result-buffer)
                    (should (eq clutch-connection conn))
                    (should (string-match-p
                             (format "\\`Statement %d failed: .*%s"
                                     statement-index missing)
                             (cadr signaled)))
                    (let* ((details clutch--buffer-error-details)
                           (diag (plist-get details :diag))
                           (debug-text (clutch-test--debug-buffer-string)))
                      ;; The page leads with the summary of the database's message.
                      (with-current-buffer result
                        (should (string-prefix-p
                                 (clutch--humanize-db-error
                                  (plist-get diag :raw-message))
                                 (buffer-string))))
                      (should (eq (plist-get details :backend) 'sqlite))
                      (should (string-match-p missing
                                              (plist-get diag :raw-message)))
                      (should (equal (plist-get (plist-get diag :context) :sql)
                                     broken-sql))
                      (should (string-match-p "Phase: error" debug-text))
                      (should (string-match-p (concat "Summary: .*" missing)
                                              debug-text))))))
            (when (buffer-live-p result)
              (kill-buffer result))))))))

(ert-deftest clutch-test-execution-error-renders-result-without-message ()
  "Single-statement execution errors should not duplicate details in messages."
  (with-temp-buffer
    (insert "SELECT * FROM missing_users")
    (let ((raw-message "Table 'demo.missing_users' doesn't exist")
          err messages)
      (condition-case caught
          (signal 'clutch-db-error (list raw-message))
        (clutch-db-error
         (setq err caught)))
      (unwind-protect
          (save-window-excursion
            (cl-letf (((symbol-function 'message)
                       (lambda (fmt &rest args)
                         (push (apply #'format fmt args) messages))))
              ;; Showing the error page selects it; stay in this buffer.
              (save-selected-window
                (clutch--present-statement-outcome
                 "SELECT * FROM missing_users" 'fake-conn
                 (list :error err :elapsed 0.012 :source-buffer (current-buffer))
                 (cons (point-min) (point-max))))
              (with-current-buffer clutch--last-result-buffer
                (should (derived-mode-p 'clutch-result-mode))
                (should (string-match-p "missing_users" (buffer-string))))
              (should-not messages)
              (should (overlayp clutch--executed-sql-overlay))
              (should (string-match-p
                       "Last failed SQL"
                       (overlay-get clutch--executed-sql-overlay 'help-echo)))
              (let* ((before (overlay-get clutch--executed-sql-overlay 'before-string))
                     (display (get-text-property 0 'display before)))
                (if (display-graphic-p)
                    (should (equal display
                                   '(left-fringe clutch-executed-sql-dot
                                                 clutch-failed-sql-marker-face)))
                  (should (equal (car display) '(margin left-margin)))
                  (should (equal (cadr display) "●"))
                  (should (eq (get-text-property 0 'face (cadr display))
                              'clutch-failed-sql-marker-face))))))
        (when (buffer-live-p clutch--last-result-buffer)
          (kill-buffer clutch--last-result-buffer))))))

(ert-deftest clutch-test-display-error-result-renders-result-buffer ()
  "SQL errors should render in the result buffer without source overlays."
  (let ((source (generate-new-buffer " *clutch-error-source*"))
        result-buf)
    (unwind-protect
        (save-window-excursion
          (with-current-buffer source
            (setq-local clutch-connection (make-clutch-test-conn :live nil)
                        clutch--connection-params '(:backend oracle :database "db")
                        clutch--conn-sql-product 'oracle)
            (insert "SELECT missing_col FROM dual")
            (save-selected-window
              (setq result-buf
                    (clutch-result--display-error
                     clutch-connection
                     (buffer-string)
                     "ORA-00904: invalid column name"
                     "ORA-00904: \"MISSING_COL\": invalid identifier"
                     0.012
                     "invalid column name")))
            (should (get-buffer-window result-buf))
            (should-not (overlays-in (point-min) (point-max)))
            (with-current-buffer result-buf
              (should (derived-mode-p 'clutch-result-mode))
              (should (equal clutch--connection-params
                             '(:backend oracle :database "db")))
              (should-not truncate-lines)
              (should word-wrap)
              (let ((text (buffer-string)))
                (should-not (string-match-p "\\`ERROR\n" text))
                (should (string-match-p "Hint: invalid column name" text))
                (should (string-match-p "invalid column name" text))
                (should (string-match-p "ORA-00904" text))
                (should-not (string-match-p "Details" text))
                (should-not (string-match-p "SELECT missing_col FROM dual" text))
                (should (string-match-p "Failed in" text))))))
      (when (buffer-live-p result-buf)
        (kill-buffer result-buf))
      (when (buffer-live-p source)
        (kill-buffer source)))))

(ert-deftest clutch-test-execute-and-mark-skips-success-overlay-on-error ()
  "Failed execution should not mark SQL as successfully executed."
  (with-temp-buffer
    (insert "SELECT bad_col FROM dual")
    (let ((marked nil))
      (cl-letf (((symbol-function 'clutch--execute) (lambda (&rest _) nil))
                ((symbol-function 'clutch--mark-executed-sql-region)
                 (lambda (&rest _) (setq marked t))))
        (clutch--execute-and-mark (buffer-string) (point-min) (point-max))
        (should-not marked)))))

(ert-deftest clutch-test-executed-sql-overlay-marks-statement-start-line ()
  "Executed SQL should use a start-line marker instead of a body highlight."
  (with-temp-buffer
    (insert "  SELECT 1;\n  SELECT 2;")
    (clutch--mark-executed-sql-region (point-min) (point-max))
    (should (overlayp clutch--executed-sql-overlay))
    (should (= (overlay-start clutch--executed-sql-overlay) 3))
    (let* ((before (overlay-get clutch--executed-sql-overlay 'before-string))
           (display (get-text-property 0 'display before)))
      (if (display-graphic-p)
          (should (equal display
                         '(left-fringe clutch-executed-sql-dot
                                       clutch-executed-sql-marker-face)))
         (should (equal (car display) '(margin left-margin)))
         (should (equal (cadr display) "●"))
         (should (eq (get-text-property 0 'face (cadr display))
                    'clutch-executed-sql-marker-face))))
    (should-not (overlay-get clutch--executed-sql-overlay 'modification-hooks))))

(ert-deftest clutch-test-executed-sql-mark-goes-with-deleted-statement ()
  "Deleting the executed statement's text removes its margin mark."
  (with-temp-buffer
    (insert "SELECT 1;\nSELECT 2;")
    (clutch--mark-executed-sql-region (point-min) 10)
    (let ((overlay clutch--executed-sql-overlay))
      (delete-region 5 8)
      (should (overlay-buffer overlay))
      (delete-region (point-min) 10)
      (should-not (overlay-buffer overlay)))))

(ert-deftest clutch-test-execute-quit-retires-only-a-connection-it-cannot-interrupt ()
  "Only a quit during the database call should retire the connection.
A quit while confirming keeps the session, and so does a quit during the
call when a backend interrupt succeeds."
  (pcase-dolist (`(,phase ,interrupted ,retired ,error-message)
                 `((confirm nil nil nil)
                   (query nil t ,clutch--transaction-outcome-unknown-message)
                   (query t nil nil)))
    (ert-info ((format "quit while %s, interrupted: %s" phase interrupted))
      (with-temp-buffer
        (clutch-test--with-sqlite-connection conn
          (let ((clutch--tx-state-cache (make-hash-table :test 'eq)))
            (setq-local clutch-connection conn)
            (puthash conn 'dirty clutch--tx-state-cache)
            (cl-letf (((symbol-function 'clutch--confirm-query-execution)
                       (lambda (_sql)
                         (when (eq phase 'confirm) (signal 'quit nil))))
                      ((symbol-function 'clutch--prepare-row-identity-query)
                       (lambda (&rest _args)
                         (should clutch--execution-refresh-timer)
                         (signal 'quit nil)))
                      ;; SQLite cannot interrupt a query; other backends can.
                      ((symbol-function 'clutch-db-interrupt-query)
                       (lambda (_conn) interrupted)))
              (if (eq phase 'confirm)
                  (should (eq (condition-case nil
                                  (clutch--execute "SELECT 1")
                                (quit 'quit))
                              'quit))
                (should (equal (cadr (should-error (clutch--execute "SELECT 1")
                                                   :type 'user-error))
                               error-message)))
              (if retired
                  (should-not (clutch-db-live-p conn))
                (should (clutch-db-live-p conn)))
              (should (eq clutch-connection conn))
              ;; Retirement keeps the dirty flag as lost-transaction evidence;
              ;; the next transaction command consumes it and refuses to run.
              (should (gethash conn clutch--tx-state-cache))
              (should-not clutch--execution-start-time))))))))

(ert-deftest clutch-test-execute-db-error-preserves-dead-reconnect-anchor ()
  "Query errors should retain a dead connection for the next reconnect."
  (with-temp-buffer
    (clutch-test--with-sqlite-connection conn
      (let ((clutch--tx-state-cache (make-hash-table :test 'eq))
            details-cleared)
        (setq-local clutch-connection conn)
        (puthash conn 'dirty clutch--tx-state-cache)
        (unwind-protect
            (save-window-excursion
              (cl-letf (((symbol-function 'clutch-db-query)
                         ;; The connection dies with its query.
                         (lambda (connection _sql)
                           (clutch-db-disconnect connection)
                           (signal 'clutch-db-error '("query timed out"))))
                        ;; Retiring clears error details, which SQLite does not keep.
                        ((symbol-function 'clutch-db-clear-error-details)
                         (lambda (connection)
                           (setq details-cleared connection))))
                (clutch--execute "SELECT SLEEP(60)"))
              (should (eq clutch-connection conn))
              (should-not (clutch-db-live-p conn))
              (should (eq details-cleared conn))
              (should-not clutch--execution-start-time)
              (with-current-buffer clutch--last-result-buffer
                (should (string-match-p "query timed out" (buffer-string)))
                (should (string-match-p
                         (regexp-quote clutch--transaction-outcome-unknown-message)
                         (buffer-string)))))
          (when (buffer-live-p clutch--last-result-buffer)
            (kill-buffer clutch--last-result-buffer)))))))

(ert-deftest clutch-test-replacement-connection-keeps-the-commit-mode ()
  "Replacement preserves commit mode and discards an unusable new connection."
  (clutch-test--with-isolated-metadata-caches
    (let* ((old (make-clutch-test-conn))
           (new (make-clutch-test-conn))
           (clutch--tx-state-cache (make-hash-table :test 'eq))
           calls
           (record (lambda (conn auto) (push (list conn auto) calls))))
      (cl-letf (((symbol-function 'clutch--build-conn) (lambda (_params) new)))
        (advice-add 'clutch-db-set-auto-commit :before record)
        (unwind-protect
            (progn
              (pcase-dolist (`(,old-mode ,new-mode ,expected)
                             '((manual auto (nil)) (auto manual (t))
                               (manual manual nil) (auto auto nil)
                               (manual nil nil) (nil manual (t))))
                (ert-info ((format "%s -> %s" old-mode new-mode))
                  (setf (clutch-test-conn-commit-mode old) old-mode
                        (clutch-test-conn-commit-mode new) new-mode)
                  (setq calls nil)
                  (should (eq (clutch--build-replacement-conn old nil) new))
                  (should (equal calls
                                 (mapcar (lambda (auto) (list new auto)) expected)))
                  (should (eq (clutch-test-conn-commit-mode new)
                              (and new-mode (if (eq old-mode 'manual) 'manual 'auto))))))
              ;; Schema-switch replacement uses the same mode-preserving path.
              (setf (clutch-test-conn-commit-mode old) 'manual
                    (clutch-test-conn-commit-mode new) 'auto)
              (setq calls nil)
              (cl-letf (((symbol-function 'clutch--finalize-rebound-connection) #'ignore))
                (should (eq (clutch--replace-connection old nil 'postgres) new)))
              (should (equal calls (list (list new nil))))
              (should (clutch-db-manual-commit-p new))
              (should-not (clutch-db-live-p old)))
          (advice-remove 'clutch-db-set-auto-commit record))
        (dolist (failure '((clutch-db-error "Lost connection") (quit)))
          (setf (clutch-test-conn-live old) t
                (clutch-test-conn-commit-mode old) 'manual
                (clutch-test-conn-commit-mode new) 'auto
                (clutch-test-conn-live new) t)
          (cl-letf (((symbol-function 'clutch-db-set-auto-commit)
                     (lambda (_conn _auto) (signal (car failure) (cdr failure)))))
            (should (equal (condition-case err
                               (clutch--build-replacement-conn old nil)
                             ((error quit) err))
                           failure)))
          (should-not (clutch-db-live-p new))
          (should (clutch-db-live-p old)))))))

(ert-deftest clutch-test-dead-query-reconnects-on-next-command-without-replay ()
  "A dead query preserves its session anchor and is never replayed."
  (clutch-test--with-isolated-metadata-caches
    (let* ((params '(:backend oracle :database "ORCL"))
           (first "UPDATE items SET n = 1 WHERE id = 1")
           (next "UPDATE items SET n = 2 WHERE id = 1")
           (old (make-clutch-test-conn
                 :params params
                 :queries (list (cons first (lambda (conn)
                                              (clutch-db-disconnect conn)
                                              (signal 'clutch-db-error '("socket lost")))))))
           (new (make-clutch-test-conn
                 :params params
                 :queries (list (cons next (make-clutch-db-result :affected-rows 1)))))
           (source (generate-new-buffer " *clutch-reconnect-source*"))
           (attached (generate-new-buffer " *clutch-reconnect-attached*"))
           (clutch--tx-state-cache (make-hash-table :test 'eq))
           (clutch--problem-records-by-conn (make-hash-table :test 'eq))
           (clutch--schema-cache-updated-hook '(clutch--handle-schema-cache-updated))
           (clutch--metadata-state-changed-hook '(clutch--refresh-schema-status-ui))
           allow-revert
           (builds 0)
           (reverts 0))
      (unwind-protect
          (clutch-test--with-result-buffer (" *clutch-dead-query-result*")
            (dolist (buffer (list source attached))
              (with-current-buffer buffer
                (setq-local clutch-connection old
                            clutch--connection-params params
                            clutch--conn-sql-product 'oracle)))
            (with-current-buffer source (setq-local clutch--query-buffer-local-p t))
            (with-current-buffer attached
              (setq-local revert-buffer-function
                          (lambda (&rest _)
                            (should allow-revert)
                            (cl-incf reverts))))
            (cl-letf (((symbol-function 'clutch--build-conn)
                       (lambda (actual-params)
                         (should (equal actual-params params))
                         (cl-incf builds)
                         new))
                      ((symbol-function 'clutch--prime-schema-cache) #'ignore))
              (with-current-buffer source
                (clutch--execute first)
                (should-not (clutch-test-conn-queries old))
                (should (= builds 0))
                (should (= reverts 0))
                (should (eq clutch-connection old))
                (should-not (clutch-db-live-p old))
                (setq allow-revert t)
                (clutch--execute next)))
            (should (= builds 1))
            (should (= reverts 1))
            (should-not (clutch-test-conn-queries new))
            (dolist (buffer (list source attached))
              (should (eq (buffer-local-value 'clutch-connection buffer) new))))
        (dolist (buffer (list source attached))
          (when (buffer-live-p buffer) (kill-buffer buffer)))))))

(ert-deftest clutch-test-execute-retries-only-safe-clean-preflight-failures ()
  "Retry once only after a proven pre-execution failure in a clean session."
  (dolist (case '((auto auto nil 1 nil)
                  (manual-clean manual nil 1 nil)
                  (manual-dirty manual dirty 0 clutch-db-execution-not-started)
                  (auto-dirty auto dirty 0 clutch-db-execution-not-started)
                  (unreachable auto nil 0 clutch-db-execution-not-started)
                  (ambiguous-first-failure auto nil 0 clutch-db-error)
                  (second-failure auto nil 1 clutch-db-error)))
    (pcase-let ((`(,label ,mode ,state ,expected-reconnects ,expected-error) case))
      (ert-info ((format "case: %s" label))
        (with-temp-buffer
          (let* ((sql "UPDATE items SET n = 1")
                 (old (make-clutch-test-conn :commit-mode mode))
                 (new (make-clutch-test-conn :commit-mode mode))
                 (clutch-connection old)
                 (clutch--tx-state-cache (make-hash-table :test 'eq))
                 (clutch-db--foreground-connections (make-hash-table :test 'eq))
                 (reconnects 0))
            (puthash old state clutch--tx-state-cache)
            (setf (clutch-test-conn-queries old)
                  (list (cons sql (lambda (conn)
                                    (should (clutch-db--foreground-busy-p conn))
                                    (clutch-db-disconnect conn)
                                    (signal (if (eq label 'ambiguous-first-failure)
                                                'clutch-db-error
                                              'clutch-db-execution-not-started)
                                            '("idle validation failed")))))
                  (clutch-test-conn-queries new)
                  (list (cons sql (lambda (conn)
                                    (should (clutch-db--foreground-busy-p conn))
                                    (if (eq label 'second-failure)
                                        (signal 'clutch-db-error '("second attempt failed"))
                                      (make-clutch-db-result :affected-rows 1))))))
            (cl-letf (((symbol-function 'clutch--confirm-query-execution)
                       (lambda (&rest _) (ert-fail "Retry must not confirm again")))
                      ((symbol-function 'clutch-db-unreachable-namespace)
                       (lambda (_conn) (and (eq label 'unreachable) "att.main")))
                      ((symbol-function 'clutch--try-reconnect)
                       (lambda () (cl-incf reconnects) (setq clutch-connection new))))
              (let ((outcome (clutch-test--await-outcome
                              (lambda (k)
                                (clutch--execute-statement sql old nil nil k)))))
                (should (= reconnects expected-reconnects))
                (should-not (clutch-test-conn-queries old))
                (should (= (length (clutch-test-conn-queries new))
                           (- 1 expected-reconnects)))
                (should (eq (plist-get outcome :connection)
                            (if (zerop expected-reconnects) old new)))
                (should (eq (car-safe (plist-get outcome :error)) expected-error))
                (should-not (clutch-db--foreground-busy-p old))
                (should-not (clutch-db--foreground-busy-p new))))))))))

(ert-deftest clutch-test-batch-continues-on-the-reconnected-connection ()
  "Statements after an idle reconnect in a batch should use the new connection."
  (with-temp-buffer
    (let* ((first "UPDATE a SET n = 1")
           (second "UPDATE b SET n = 2")
           (old (make-clutch-test-conn
                 :queries (list (cons first (lambda (conn)
                                              (clutch-db-disconnect conn)
                                              (signal 'clutch-db-execution-not-started
                                                      '("idle validation failed")))))))
           (new (make-clutch-test-conn
                 :queries (list (cons first (make-clutch-db-result :affected-rows 1))
                                (cons second (make-clutch-db-result :affected-rows 1)))))
           (clutch-connection old)
           (clutch-high-risk-query-confirmation nil)
           (clutch--tx-state-cache (make-hash-table :test 'eq))
           (clutch-db--foreground-connections (make-hash-table :test 'eq)))
      (cl-letf (((symbol-function 'clutch--try-reconnect)
                 (lambda () (setq clutch-connection new))))
        (clutch--execute-statements (list first second)))
      (should-not (clutch-test-conn-queries old))
      (should-not (clutch-test-conn-queries new))
      (should (eq clutch-connection new))
      (should-not (clutch-db--foreground-busy-p old))
      (should-not (clutch-db--foreground-busy-p new)))))

(ert-deftest clutch-test-batch-stops-when-its-buffer-moves-during-a-synchronous-statement ()
  "A batch must stop if its buffer moves while synchronous SQL waits."
  (with-temp-buffer
    (let* ((source (current-buffer))
           (other (make-clutch-test-conn))
           (conn (make-clutch-test-conn
                  :queries
                  (list (cons "UPDATE a SET n = 1"
                              (lambda (_conn)
                                (with-current-buffer source
                                  (setq clutch-connection other))
                                (make-clutch-db-result :affected-rows 1))))))
           (clutch-connection conn)
           (clutch-high-risk-query-confirmation nil)
           (clutch--tx-state-cache (make-hash-table :test 'eq))
           (clutch-db--foreground-connections (make-hash-table :test 'eq))
           messages)
      (cl-letf (((symbol-function 'message)
                 (lambda (format-string &rest args)
                   (push (apply #'format format-string args) messages))))
        (clutch--execute-statements '("UPDATE a SET n = 1" "UPDATE b SET n = 2")))
      (should-not (clutch-test-conn-queries conn))
      (should (eq clutch-connection other))
      (should (member "1 statement executed, then stopped: the connection changed"
                      messages))
      (should-not (clutch-db--foreground-busy-p conn)))))

(ert-deftest clutch-test-batch-stops-when-its-buffer-switches-connection ()
  "A batch should stop rather than follow its buffer to another connection."
  (let ((conn-a (make-clutch-test-conn))
        (conn-b (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection conn-a)
      (clutch-test--with-async-statements finishes
        (let (sent messages)
          (cl-letf (((symbol-function 'clutch-db-result-query-p) #'ignore)
                    ((symbol-function 'clutch-db-query-async)
                     (lambda (conn sql callback)
                       (push (cons conn sql) sent)
                       (push (cons sql callback) finishes)
                       t))
                    ((symbol-function 'message)
                     (lambda (format-string &rest args)
                       (push (apply #'format format-string args) messages))))
            (clutch--execute-statements '("UPDATE t SET n = 1" "UPDATE t SET n = 2"))
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (setq-local clutch-connection conn-b)
            (ert-run-idle-timers)
            (should (equal sent (list (cons conn-a "UPDATE t SET n = 1"))))
            (should (member "1 statement executed, then stopped: the connection changed"
                            messages))
            (should-not (clutch-db--foreground-busy-p conn-a))))))))

(ert-deftest clutch-test-batch-reports-a-statement-that-failed-after-its-buffer-moved ()
  "A batch statement that fails after its buffer moved should only be reported.
The disconnect that moved the buffer closed the connection, so the statement
in flight failed with an unknown outcome; drawing that put an error page in
a result buffer of another connection, or of none.  A statement that
succeeds after its buffer moved leaves the marker of one the buffer runs."
  (let ((conn-a (make-clutch-test-conn))
        (conn-b (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection conn-a)
      (clutch-test--with-async-statements finishes
        (let ((a-alive t) shown messages)
          (cl-letf (((symbol-function 'clutch--connection-alive-p)
                     (lambda (conn) (or a-alive (not (eq conn conn-a)))))
                    ((symbol-function 'clutch--show-execution-error)
                     (lambda (&rest _) (setq shown t) "failed"))
                    ((symbol-function 'clutch--retire-query-connection) #'ignore)
                    ((symbol-function 'message)
                     (lambda (format-string &rest args)
                       (push (apply #'format format-string args) messages))))
            (clutch--execute-statements '("UPDATE t SET n = 1" "UPDATE t SET n = 2"))
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (ert-run-idle-timers)
            ;; Statement 2 runs; a disconnect then clears the buffer's connection.
            (setq a-alive nil)
            (setq-local clutch-connection nil)
            (funcall (cdar finishes) nil
                     '(clutch-db-error
                       "Disconnected while the statement ran; its outcome is unknown"))
            (ert-run-idle-timers)
            (should-not shown)
            (should (cl-some
                     (lambda (text)
                       (string-match-p
                        "\\`1 statement executed, then stopped: the connection changed; statement 2: .*outcome is unknown"
                        text))
                     messages))
            (should-not (clutch-db--foreground-busy-p conn-a))))))
    (with-temp-buffer
      (insert "UPDATE a SET n = 1;\nUPDATE b SET n = 2;\nSELECT 3;")
      (setq-local clutch-connection conn-a)
      (clutch-test--with-async-statements finishes
        (cl-letf (((symbol-function 'message) #'ignore))
          (clutch--execute-statements
           (clutch--split-statement-specs (buffer-substring 1 41) 1))
          (setq-local clutch-connection conn-b)
          (clutch--execute-and-mark "SELECT 3;" 41 (point-max))
          ;; conn-a's first statement succeeds while SELECT 3 runs on conn-b.
          (funcall (cdr (car (last finishes)))
                   (make-clutch-db-result :affected-rows 1) nil)
          (ert-run-idle-timers)
          (should (string-prefix-p
                   "Running"
                   (overlay-get clutch--executed-sql-overlay 'help-echo))))))))

(ert-deftest clutch-test-idle-retry-runs-only-on-its-reconnected-connection ()
  "An idle retry should run only on the connection its reconnect built.
There it plans row identity anew rather than reuse the old connection's
plan.  After a reply that came once the statement started, a reconnect or
a retry that fails before it runs ends the statement with its error.  A
buffer that the reconnect's wait killed or moved elsewhere is not retried
on, and a statement it started elsewhere keeps its marker."
  (let ((async-conn (make-clutch-test-conn))
        (conn-b (make-clutch-test-conn))
        (new-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection (make-clutch-test-conn))
      (clutch-test--with-async-statements finishes
        (let (outcome)
          (cl-letf (((symbol-function 'clutch-db-interrupt-query) (lambda (_) t))
                    ((symbol-function 'clutch--try-reconnect)
                     (lambda () (setq clutch-connection new-conn))))
            (clutch--execute-statement "UPDATE items SET n = 1" clutch-connection nil nil
                                       (lambda (value) (setq outcome value)))
            (clutch-cancel-query-or-quit)
            (clutch-db-disconnect clutch-connection)
            (funcall (cdar finishes) nil
                     '(clutch-db-execution-not-started "idle validation failed"))
            (ert-run-idle-timers)
            (should (= (length finishes) 1))
            (should (plist-get outcome :cancelled))))))
    (with-temp-buffer
      (let* ((old (make-clutch-test-conn
                   :queries (list (cons "stale-plan"
                                        (lambda (conn)
                                          (clutch-db-disconnect conn)
                                          (signal 'clutch-db-execution-not-started
                                                  '("idle validation failed")))))))
             (new (make-clutch-test-conn
                   :queries (list (cons "fresh-plan"
                                        (make-clutch-db-result :columns ["id"] :rows '((1)))))))
             (clutch-connection old)
             prepared-connections)
        (cl-letf (((symbol-function 'clutch--prepare-row-identity-query)
                   (lambda (conn sql)
                     (should (equal sql "SELECT * FROM items"))
                     (push conn prepared-connections)
                     '(:sql "fresh-plan")))
                  ((symbol-function 'clutch--try-reconnect)
                   (lambda () (setq clutch-connection new))))
          (let ((outcome
                 (clutch-test--await-outcome
                  (lambda (k)
                    (clutch--execute-statement
                     "SELECT * FROM items" old t nil k
                     '(:row-identity-prep (:sql "stale-plan") :server-pageable nil))))))
            (should (eq (plist-get outcome :connection) new))
            (should-not (clutch-test-conn-queries old))
            (should-not (clutch-test-conn-queries new))
            (should (equal prepared-connections (list new)))))))
    (dolist (failing '(reconnect retry))
      (with-temp-buffer
        (insert "SELECT 1")
        (setq-local clutch-connection async-conn)
        (clutch-test--with-async-statements finishes
          (let ((alive t) shown)
            (cl-letf (((symbol-function 'clutch--connection-alive-p)
                       (lambda (conn) (or alive (not (eq conn async-conn)))))
                      ((symbol-function 'clutch--try-reconnect)
                       (lambda ()
                         (when (eq failing 'reconnect)
                           (signal 'clutch-db-error '("Connection refused")))
                         (setq-local clutch-connection new-conn)))
                      ((symbol-function 'clutch-db-query-async)
                       (lambda (conn sql callback)
                         (when (eq conn new-conn)
                           (error "Dispatch failed"))
                         (push (cons sql callback) finishes)
                         t))
                      ((symbol-function 'clutch-result--display-error)
                       (lambda (&rest args) (setq shown args) nil)))
              (clutch--execute-and-mark (buffer-string) (point-min) (point-max))
              (setq alive nil)
              (funcall (cdar finishes) nil
                       '(clutch-db-execution-not-started "connection invalidated"))
              ;; The reply is handled in a timer, outside any command.
              (let ((debug-on-error nil))
                (ert-run-idle-timers))
              (should-not (clutch-db--foreground-busy-p async-conn))
              (should-not (clutch-db--foreground-busy-p new-conn))
              (should-not clutch--execution-start-time)
              (should (string-prefix-p
                       "Last failed"
                       (overlay-get clutch--executed-sql-overlay 'help-echo)))
              (should (string-match-p (if (eq failing 'reconnect)
                                          "Connection refused"
                                        "Dispatch failed")
                                      (format "%S" shown))))))))
    (pcase-dolist (`(,reconnects ,starts) '((nil t) (t t) (t nil)))
      (with-temp-buffer
        (insert "SELECT 1;\nSELECT 2;")
        (setq-local clutch-connection async-conn)
        (clutch-test--with-async-statements finishes
          (let ((source (current-buffer)) (alive t) shown)
            (cl-letf (((symbol-function 'clutch--connection-alive-p)
                       (lambda (conn) (or alive (not (eq conn async-conn)))))
                      ((symbol-function 'clutch--try-reconnect)
                       ;; The reconnect's wait runs a timer that moves the
                       ;; buffer to conn-b, and maybe starts SELECT 2 there.
                       (lambda ()
                         (let (moved)
                           (run-with-timer
                            0 nil (lambda ()
                                    (with-current-buffer source
                                      (setq-local clutch-connection conn-b)
                                      (when starts
                                        (clutch--execute-and-mark "SELECT 2;" 11 20)))
                                    (setq moved t)))
                           (while (not moved)
                             (accept-process-output nil 0.01)))
                         (if reconnects
                             new-conn
                           (signal 'clutch-db-error '("Reconnect failed")))))
                      ((symbol-function 'clutch-result--display-error)
                       (lambda (&rest args) (setq shown args) nil)))
              (clutch--execute-and-mark "SELECT 1;" 1 10)
              (setq alive nil)
              (funcall (cdar finishes) nil
                       '(clutch-db-execution-not-started "connection invalidated"))
              (let ((debug-on-error nil))
                (ert-run-idle-timers))
              (should-not shown)
              (should (= (length finishes) (if starts 2 1)))
              (should-not (clutch-db--foreground-busy-p async-conn))
              (should (string-prefix-p
                       (if starts "Running" "Last failed")
                       (overlay-get clutch--executed-sql-overlay 'help-echo))))))))
    (let ((source (generate-new-buffer " *clutch-retry-killed*")))
      (with-current-buffer source
        (insert "SELECT 1;")
        (setq-local clutch-connection async-conn))
      (clutch-test--with-async-statements finishes
        (let ((alive t))
          (cl-letf (((symbol-function 'clutch--connection-alive-p)
                     (lambda (conn) (or alive (not (eq conn async-conn)))))
                    ((symbol-function 'clutch--try-reconnect)
                     ;; The reconnect's wait runs a timer that kills the buffer.
                     (lambda ()
                       (run-with-timer 0 nil #'kill-buffer source)
                       (while (buffer-live-p source)
                         (accept-process-output nil 0.01))
                       t)))
            (with-current-buffer source
              (clutch--execute-and-mark "SELECT 1;" 1 10))
            (setq alive nil)
            (funcall (cdar finishes) nil
                     '(clutch-db-execution-not-started "connection invalidated"))
            (let ((debug-on-error nil))
              (ert-run-idle-timers))
            (should (= (length finishes) 1))
            (should-not (clutch-db--foreground-busy-p async-conn))))))))

(defmacro clutch-test--with-async-statements (finishes-var &rest body)
  "Run BODY with statements finishing only when callbacks in FINISHES-VAR run.
Each started statement pushes (SQL . CALLBACK) onto FINISHES-VAR.
Use the shared test backend for connection state.  Result classification and
high-risk prompts have their own tests; UI and transaction hooks run."
  (declare (indent 1) (debug (symbolp body)))
  `(let ((clutch-db--foreground-connections (make-hash-table :test 'eq))
         (clutch--running-queries (make-hash-table :test 'eq))
         (clutch--execution-refresh-timer nil)
         (clutch-high-risk-query-confirmation nil)
         (,finishes-var nil))
     (unwind-protect
         (cl-letf (((symbol-function 'clutch-db-result-query-p) #'ignore)
                   ((symbol-function 'clutch-db-query-async)
                    (lambda (_conn sql callback)
                      (push (cons sql callback) ,finishes-var)
                      t)))
           ,@body)
       (clutch--execution-refresh-stop))))

(ert-deftest clutch-test-statement-waits-for-a-background-request ()
  "A statement sent while background metadata holds the connection waits for it.
The driver refuses a command on a connection with a request in flight."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection async-conn)
      (clutch-test--with-async-statements finishes
        (let* ((held t)
               (probe (lambda (_orig _conn) held)))
          (advice-add 'clutch-db-request-in-flight-p :around probe)
          (unwind-protect
              (progn
                (run-with-timer 0.2 nil (lambda () (setq held nil)))
                (clutch--execute-statement "SELECT 1" async-conn t nil #'ignore)
                (should-not held)
                (should (equal (mapcar #'car finishes) '("SELECT 1"))))
            (advice-remove 'clutch-db-request-in-flight-p probe)))))))

(ert-deftest clutch-test-result-context-interruption-keeps-the-successful-reply ()
  "A failed context lookup must not lose a successful asynchronous query.
An interrupted lookup ran before the activity guard, leaving its timer
and foreground reservation behind instead of presenting the result."
  (let ((async-conn (make-clutch-test-conn)))
    (dolist (failure '(clutch-db-error quit))
      (with-temp-buffer
        (setq-local clutch-connection async-conn)
        (clutch-test--with-async-statements finishes
          (let (presented)
            (cl-letf (((symbol-function 'clutch-db-resolution-context)
                       (lambda (_conn) (signal failure '("Context unavailable"))))
                      ((symbol-function 'clutch--present-statement-outcome)
                       (lambda (_sql _conn outcome &rest _)
                         (setq presented outcome))))
              (clutch--execute "SELECT 1")
              (funcall (cdar finishes)
                       (make-clutch-db-result :columns '((:name "value"))
                                              :rows '((1))) nil)
              (condition-case nil (ert-run-idle-timers) (quit nil))
              (should presented)
              (should (equal (clutch-db-result-rows (plist-get presented :result))
                             '((1))))
              (should (eq (plist-get presented :resolution-context) 'unknown))
              (should-not clutch--execution-start-time)
              (should (zerop (hash-table-count clutch-db--foreground-connections)))
              (should (zerop (hash-table-count clutch--running-queries))))))))))

(ert-deftest clutch-test-quit-in-the-command-loop-cancels-the-running-query ()
  "A quit that reaches the command loop comes back as \\`C-g'.
On MS-Windows a \\`C-g' typed while Emacs is busy quits whatever runs
next, such as redisplay, instead of being read as a key.  While the
buffer's query runs, the quit is delivered as the key again, whose
command cancels the query once.  Another error, a buffer without a
running query, a buffer where \\`C-g' runs another command and a query
already being cancelled get no key."
  (let ((async-conn (make-clutch-test-conn))
        (other-conn (make-clutch-test-conn)))
    (should (advice-function-member-p #'clutch--query-command-error
                                      (default-value 'command-error-function)))
    (with-temp-buffer
      (clutch-mode)
      (setq-local clutch-connection async-conn)
      (clutch-test--with-async-statements _finishes
        ;; Only this handler runs, not others on the global value, such as
        ;; Transient's while a menu is open.
        (let* (reported-caller
               (command-error-function
                (lambda (_data _context caller) (setq reported-caller caller)))
               unread-command-events interrupts)
          (add-function :around command-error-function #'clutch--query-command-error)
          (cl-letf (((symbol-function 'clutch-db-interrupt-query)
                     (lambda (conn) (push conn interrupts) t)))
            (clutch--run-db-query-async async-conn "SELECT 1" nil #'ignore)
            (funcall command-error-function '(error "Other") "" 'other-command)
            (should (eq reported-caller 'other-command))
            (funcall command-error-function '(clutch-query-interrupted) "" 'clutch--handle-query-quit)
            (should-not reported-caller)
            (with-temp-buffer
              (funcall command-error-function '(quit) "" nil))
            (with-temp-buffer
              (setq-local clutch-connection other-conn)
              (clutch--run-db-query-async other-conn "SELECT 2" nil #'ignore)
              (funcall command-error-function '(quit) "" nil))
            (should-not unread-command-events)
            (funcall command-error-function '(quit) "" nil)
            (should (equal unread-command-events '(?\C-g)))
            ;; The command loop reads it as the key.
            (call-interactively
             (key-binding (vector (pop unread-command-events))))
            (should (equal interrupts (list async-conn)))
            (funcall command-error-function '(quit) "" nil)
            (should-not unread-command-events)))))))

(ert-deftest clutch-test-indirect-execute-runs-in-a-buffer-holding-its-connection ()
  "SQL from an indirect edit should run in a buffer that holds its connection.
Closing the edit shows a buffer of another kind, such as source code, which
holds no connection for the statement to belong to."
  (let ((console (generate-new-buffer " *clutch-test-console*"))
        (code (generate-new-buffer " *clutch-test-code*"))
        (indirect (generate-new-buffer " *clutch-test-indirect*"))
        ran-in)
    (unwind-protect
        (progn
          (with-current-buffer console
            (setq-local clutch-connection 'indirect-conn))
          (with-current-buffer indirect
            (clutch--indirect-mode 1)
            (setq-local clutch-connection 'indirect-conn)
            (insert "SELECT 1"))
          (switch-to-buffer code)
          (switch-to-buffer indirect)
          (cl-letf (((symbol-function 'clutch--execute)
                     (lambda (sql &rest _)
                       (setq ran-in (list (current-buffer) sql)))))
            (with-current-buffer indirect
              (clutch-indirect-execute)))
          (should-not (buffer-live-p indirect))
          (should (equal ran-in (list console "SELECT 1"))))
      (dolist (buffer (list console code indirect))
        (when (buffer-live-p buffer)
          (kill-buffer buffer))))))

(ert-deftest clutch-test-indirect-execute-runs-in-the-edit-holding-its-connection-alone ()
  "SQL from an indirect edit that alone holds its connection should run there.
Connecting in the edit leaves no other buffer to run the SQL in.  The edit is
buried instead of killed, since its statement's reply needs it."
  (let ((code (generate-new-buffer " *clutch-test-code*"))
        (indirect (generate-new-buffer " *clutch-test-indirect*"))
        ran-in)
    (unwind-protect
        (progn
          (with-current-buffer indirect
            (setq-local clutch-connection 'edit-conn)
            (insert "SELECT 41"))
          (switch-to-buffer code)
          (switch-to-buffer indirect)
          (cl-letf (((symbol-function 'clutch--execute)
                     (lambda (sql &rest _)
                       (setq ran-in (list (current-buffer) sql)))))
            (with-current-buffer indirect
              (clutch-indirect-execute)))
          (should (buffer-live-p indirect))
          (should (equal ran-in (list indirect "SELECT 41"))))
      (dolist (buffer (list code indirect))
        (when (buffer-live-p buffer)
          (kill-buffer buffer))))))

(ert-deftest clutch-test-indirect-execute-runs-in-a-session-of-its-own ()
  "SQL from an indirect edit should run in a session the edit connected.
The edit ran it in any other buffer that held the connection, such as the
edit's own result buffer, and killed the edit.  Once that session is
gone, the edit runs SQL where a connection is, as it did before."
  (let ((console (generate-new-buffer " *clutch-test-console*"))
        (result (generate-new-buffer " *clutch-test-result*"))
        (code (generate-new-buffer " *clutch-test-code*"))
        (indirect (generate-new-buffer " *clutch-test-indirect*"))
        ran-in)
    (unwind-protect
        (progn
          (with-current-buffer console
            (setq-local clutch-connection 'console-conn))
          (with-current-buffer result
            (setq-local clutch-connection 'own-conn))
          (with-current-buffer indirect
            (clutch--indirect-mode 1)
            (setq-local clutch-connection 'own-conn
                        clutch--connected-here t)
            (insert "SELECT 1"))
          (cl-letf (((symbol-function 'clutch--find-connection)
                     (lambda () 'console-conn))
                    ((symbol-function 'clutch--execute)
                     (lambda (sql &rest _)
                       (setq ran-in (list (current-buffer) sql)))))
            (switch-to-buffer code)
            (switch-to-buffer indirect)
            (clutch-indirect-execute)
            (should (buffer-live-p indirect))
            (should (equal ran-in (list indirect "SELECT 1")))
            (with-current-buffer indirect
              (setq-local clutch-connection nil))
            (with-current-buffer result
              (setq-local clutch-connection nil))
            (switch-to-buffer indirect)
            (clutch-indirect-execute)
            (should-not (buffer-live-p indirect))
            (should (equal ran-in (list console "SELECT 1")))))
      (dolist (buffer (list console result code indirect))
        (when (buffer-live-p buffer)
          (kill-buffer buffer))))))

(ert-deftest clutch-test-edit-indirect-holds-the-params-of-its-connection ()
  "An indirect edit opened outside Clutch should hold its connection's params.
It held a console's connection but none of its parameters, so once the
console followed a namespace switch it held only that namespace, and
reconnecting from it failed with \"Connection params require :backend\"."
  (let ((console (generate-new-buffer " *clutch-test-console*"))
        (params '(:backend mysql :host "db" :database "app"))
        indirect)
    (unwind-protect
        (progn
          (with-current-buffer console
            (setq-local clutch-connection 'live-conn
                        clutch--connection-params params
                        clutch--conn-sql-product 'mysql
                        clutch--session-target 'console-target))
          (cl-letf (((symbol-function 'clutch--connection-alive-p)
                     (lambda (conn) (eq conn 'live-conn)))
                    ((symbol-function 'clutch--update-mode-line) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (with-temp-buffer
              (insert "SELECT 1")
              (clutch-edit-indirect)
              (setq indirect (current-buffer))))
          (with-current-buffer indirect
            (should (eq clutch-connection 'live-conn))
            (should (equal clutch--connection-params params))
            (should (eq clutch--conn-sql-product 'mysql))
            (should (eq clutch--session-target 'console-target))))
      (dolist (buffer (list console indirect))
        (when (buffer-live-p buffer)
          (kill-buffer buffer))))))

(ert-deftest clutch-test-statement-reply-after-its-buffer-moved-is-only-reported ()
  "A statement's reply after its buffer left its connection should only be reported.
Drawing it put the old connection's error page in the result buffer that the
buffer's new connection names, and bound that buffer to the old connection.
Nor does it mark its statement over one the buffer now runs."
  (let ((conn-a (make-clutch-test-conn))
        (conn-b (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection conn-a)
      (clutch-test--with-async-statements finishes
        (let ((a-alive t) rendered messages)
          (cl-letf (((symbol-function 'clutch--connection-alive-p)
                     (lambda (conn) (or a-alive (not (eq conn conn-a)))))
                    ((symbol-function 'clutch--retire-query-connection) #'ignore)
                    ((symbol-function 'clutch-result--display-error)
                     (lambda (&rest _) (setq rendered t) nil))
                    ((symbol-function 'message)
                     (lambda (format-string &rest args)
                       (push (apply #'format format-string args) messages))))
            (clutch--execute "UPDATE t SET n = 1 WHERE id = 1")
            ;; Disconnected and connected elsewhere while the reply waits.
            (setq a-alive nil)
            (setq-local clutch-connection conn-b)
            (funcall (cdar finishes) nil
                     '(clutch-db-error
                       "Disconnected while the statement ran; its outcome is unknown"))
            (ert-run-idle-timers)
            (should-not rendered)
            (should (cl-some (lambda (text) (string-match-p "outcome is unknown" text))
                             messages))
            (should-not (clutch-db--foreground-busy-p conn-a))))))
    (with-temp-buffer
      (insert "SELECT 1;\nSELECT 2;")
      (setq-local clutch-connection conn-a)
      (clutch-test--with-async-statements finishes
        (cl-letf (((symbol-function 'message) #'ignore))
          (clutch--execute-and-mark "SELECT 1;" 1 10)
          (setq-local clutch-connection conn-b)
          (clutch--execute-and-mark "SELECT 2;" 11 20)
          ;; conn-a answers while the buffer runs SELECT 2 on conn-b.
          (funcall (cdr (car (last finishes)))
                   (make-clutch-db-result :affected-rows 1) nil)
          (ert-run-idle-timers)
          (should (string-prefix-p
                   "Running"
                   (overlay-get clutch--executed-sql-overlay 'help-echo)))
          (should (equal (buffer-substring-no-properties
                          (overlay-start clutch--executed-sql-overlay)
                          (overlay-end clutch--executed-sql-overlay))
                         "SELECT 2;")))))))

(ert-deftest clutch-test-redis-select-moves-the-session-to-its-database ()
  "A Redis SELECT should move the session to the database it selects.
A reconnect selected the database the connection was opened with, and the
cached keys and their metadata stayed that database's."
  (require 'redis)
  (require 'clutch-redis)
  (with-temp-buffer
    ;; The client reports the database that the SELECT moves it to, as
    ;; redis.el does once the server accepts it.
    (let ((conn (make-clutch-redis-conn :client (make-redis-conn :database "0")))
          primed)
      (setq-local clutch-connection conn)
      (setq-local clutch--connection-params '(:backend redis :database 0))
      (clutch-test--with-async-statements finishes
        (let ((clutch--schema-cache (make-hash-table :test 'eq)))
          (puthash conn 'keys-of-database-0 clutch--schema-cache)
          (cl-letf (((symbol-function 'redis-live-p) (lambda (_client) t))
                    ((symbol-function 'clutch-result--display-select) #'ignore)
                    ((symbol-function 'clutch--prime-schema-cache)
                     (lambda (connection) (setq primed connection))))
            (clutch--execute "SELECT 1")
            (setf (redis-conn-database (clutch-redis-conn-client conn)) "1")
            (funcall (cdar finishes)
                     (make-clutch-db-result :columns '((:name "value"))
                                            :rows '(("OK")))
                     nil)
            (ert-run-idle-timers)
            (should (equal (plist-get clutch--connection-params :database) "1"))
            (should-not (gethash conn clutch--schema-cache))
            (should (eq primed conn))))))))

(ert-deftest clutch-test-namespace-follow-up-replaces-metadata-only-when-it-moved ()
  "Following a possible switch should replace metadata only when it moved.
A PostgreSQL COMMIT or ROLLBACK is followed in case it undid a search_path,
and replacing the metadata after every one reloaded the schema for nothing,
also after the first one on a console whose parameters had no path yet.
The parameters take the namespace either way.  A DuckDB USE of another
database can keep a schema named main, and comparing the schema alone kept
the cached tables of the database left."
  (with-temp-buffer
    (let (schema scope (cleared 0) (primed 0))
      (setq-local clutch-connection 'ns-conn)
      (setq-local clutch--connection-params '(:backend pg))
      (cl-letf (((symbol-function 'clutch-db-update-namespace-params)
                 (lambda (_conn params)
                   (plist-put (copy-sequence params) :search-path schema)))
                ((symbol-function 'clutch-db-current-schema)
                 (lambda (_conn) schema))
                ((symbol-function 'clutch-db-metadata-scope)
                 (lambda (_conn) scope))
                ((symbol-function 'clutch--update-mode-line) #'ignore)
                ((symbol-function 'clutch--clear-connection-metadata-caches)
                 (lambda (_conn) (cl-incf cleared)))
                ((symbol-function 'clutch--prime-schema-cache)
                 (lambda (_conn) (cl-incf primed))))
        (pcase-dolist (`(,label (,shown ,shown-scope) (,new-schema ,new-scope) ,moved)
                       '(("nothing moved" ("public" nil) ("public" nil) nil)
                         ("schema moved" ("public" nil) ("alt" nil) t)
                         ("same catalog" ("main" ((catalog . "home")))
                          ("main" ((catalog . "home"))) nil)
                         ("another catalog" ("main" ((catalog . "home")))
                          ("main" ((catalog . "att"))) t)))
          (ert-info (label)
            (setq-local clutch--connection-render-state (list :namespace shown))
            (setq scope shown-scope)
            (let ((before (clutch--namespace-before 'ns-conn)))
              (setq schema new-schema
                    scope new-scope
                    cleared 0
                    primed 0)
              (clutch--sync-statement-metadata 'ns-conn nil before t))
            (should (equal (plist-get clutch--connection-params :search-path)
                           new-schema))
            (should (= cleared (if moved 1 0)))
            (should (= primed (if moved 1 0)))))
        ;; A connection lost right after its statement cannot answer.
        (cl-letf (((symbol-function 'clutch-db-update-namespace-params)
                   (lambda (_conn _params)
                     (signal 'clutch-db-error '("connection lost"))))
                  ((symbol-function 'message) #'ignore))
          (clutch--sync-statement-metadata
           'ns-conn nil (clutch--namespace-before 'ns-conn) t))
        (should (equal (plist-get clutch--connection-params :search-path)
                       "main"))))))

(ert-deftest clutch-test-repl-reply-after-the-repl-moved-draws-no-result ()
  "A REPL statement's reply after the REPL left its connection draws no result.
Showing the SELECT put the old connection's rows in the result buffer that
the REPL's new connection names, bound to the old connection."
  (let ((conn-a (make-clutch-test-conn))
        (conn-b (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection conn-a)
      (clutch-test--with-async-statements finishes
        (let (displayed output)
          (cl-letf (((symbol-function 'clutch-result--display-select)
                     (lambda (&rest _) (setq displayed t)))
                    ((symbol-function 'clutch-repl--output)
                     (lambda (text) (push text output)))
                    ((symbol-function 'message) #'ignore))
            (clutch-repl--execute-and-print "SELECT 1")
            (setq-local clutch-connection conn-b)
            (funcall (cdar finishes)
                     (make-clutch-db-result :columns '((:name "1")) :rows '((1)))
                     nil)
            (ert-run-idle-timers)
            (should-not displayed)
            (should (string-match-p "not shown" (car output)))))))))

(ert-deftest clutch-test-async-execute-presents-after-completion ()
  "An asynchronous statement should hold its connection until it finishes.
Its marker shows that it ran even when presenting its result fails."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (insert "UPDATE t SET n = 1 WHERE id = 1")
      (setq-local clutch-connection async-conn)
      (clutch-test--with-async-statements finishes
        (let (displayed)
          (cl-letf (((symbol-function 'clutch-result--display)
                     (lambda (result _sql _elapsed) (setq displayed result))))
            (clutch--execute-and-mark (buffer-string) (point-min) (point-max))
            (should (equal (mapcar #'car finishes) (list (buffer-string))))
            (should (clutch-db--foreground-busy-p async-conn))
            (should (string-prefix-p
                     "Running"
                     (overlay-get clutch--executed-sql-overlay 'help-echo)))
            (should (eq (overlay-get clutch--executed-sql-overlay 'face)
                        'clutch-running-sql-face))
            (should (= (overlay-start clutch--executed-sql-overlay) (point-min)))
            (should (= (overlay-end clutch--executed-sql-overlay) (point-max)))
            (should-error (clutch--execute "SELECT 2") :type 'user-error)
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (should-not displayed)
            (ert-run-idle-timers)
            (should (= (clutch-db-result-affected-rows displayed) 1))
            (should-not (gethash async-conn clutch--running-queries))
            (should-not (clutch-db--foreground-busy-p async-conn))
            (should-not clutch--execution-start-time)
            (should (string-prefix-p
                     "Last executed"
                     (overlay-get clutch--executed-sql-overlay 'help-echo)))
            (should-not (overlay-get clutch--executed-sql-overlay 'face))
            (should (= (overlay-start clutch--executed-sql-overlay) (point-min)))
            (should (= (overlay-end clutch--executed-sql-overlay) (point-max)))))))
    (with-temp-buffer
      (insert "UPDATE t SET n = 1 WHERE id = 1")
      (setq-local clutch-connection async-conn)
      (clutch-test--with-async-statements finishes
        (cl-letf (((symbol-function 'clutch-result--display)
                   (lambda (&rest _) (error "Presenting failed"))))
          (clutch--execute-and-mark (buffer-string) (point-min) (point-max))
          (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
          ;; The error then ends the timer, as it would outside a test.
          (let ((debug-on-error nil))
            (ert-run-idle-timers))
          (should (string-prefix-p
                   "Last executed"
                   (overlay-get clutch--executed-sql-overlay 'help-echo))))))))

(ert-deftest clutch-test-page-load-keeps-result-until-it-succeeds ()
  "A page load should leave the page, its sort and staging until it succeeds.
It runs without blocking, staging waits for it, and a failure leaves the
result as it was.  So does \[clutch-cancel-query-or-quit], also when the
backend refuses the cancel or fails to send it and the page then arrives."
  (let ((async-conn (make-clutch-test-conn)))
    (clutch-test--with-result-state
        (:columns '("id" "name")
                  :rows '((1 "a") (2 "b"))
                  :connection async-conn
                  :base-query "SELECT id, name FROM t"
                  :server-pageable t
                  :server-rewritable t)
      (clutch-test--with-async-statements finishes
        (let (messages)
          (cl-letf (((symbol-function 'clutch-db-sql-surface-p) (lambda (&rest _) t))
                    ((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (&rest _) "SELECT id, name FROM t ORDER BY name DESC"))
                    ((symbol-function 'clutch--refresh-display) #'ignore)
                    ((symbol-function 'message)
                     (lambda (format-string &rest args)
                       (push (apply #'format format-string args) messages))))
            (clutch-result--sort "name" t)
            (should (= (length finishes) 1))
            (should-not clutch--sort-column)
            (should-not clutch--order-by)
            (should (equal clutch--result-rows '((1 "a") (2 "b"))))
            (should (string-match-p
                     "A query is running"
                     (error-message-string
                      (should-error (clutch-edit--require-sql-staged-mutation
                                     "Edit / re-edit")
                                    :type 'user-error))))
            ;; An edit opened before the page load cannot be staged either.
            (should (string-match-p
                     "A query is running"
                     (error-message-string
                      (should-error (clutch-result--apply-edit
                                     0 1 "z" (car (clutch--result-display-rows))
                                     '(nil . "a"))
                                    :type 'user-error))))
            (funcall (cdar finishes) nil '(clutch-db-error "relation does not exist"))
            (ert-run-idle-timers)
            (should-not clutch--sort-column)
            (should-not clutch--order-by)
            (should (equal clutch--result-rows '((1 "a") (2 "b"))))
            (should (string-suffix-p "(result unchanged)" (car messages)))
            (clutch-result--sort "name" t)
            (funcall (cdar finishes)
                     (make-clutch-db-result :columns clutch--result-column-defs
                                            :rows '((2 "b") (1 "a")))
                     nil)
            (ert-run-idle-timers)
            (should (equal clutch--sort-column "name"))
            (should (equal clutch--order-by '("name" . "DESC")))
            (should (equal clutch--result-rows '((2 "b") (1 "a"))))
            (should (equal (car messages) "Sorted by name DESC"))
            (dolist (interrupt (list #'ignore
                                     (lambda (_conn)
                                       (signal 'clutch-db-error '("cancel failed")))))
              (cl-letf (((symbol-function 'clutch-db-interrupt-query) interrupt))
                (clutch-result--sort "name" nil)
                (clutch-cancel-query-or-quit)
                (funcall (cdar finishes)
                         (make-clutch-db-result :columns clutch--result-column-defs
                                                :rows '((1 "a") (2 "b")))
                         nil)
                (ert-run-idle-timers)
                (should (equal clutch--order-by '("name" . "DESC")))
                (should (equal clutch--result-rows '((2 "b") (1 "a"))))
                (should (string-suffix-p "(result unchanged)" (car messages)))))))))))

(ert-deftest clutch-test-page-load-leaves-a-result-of-another-connection ()
  "A page that arrives once its buffer shows another connection's result is dropped.
Showing it there would pair one database's rows with another's connection,
and an edit would then change the other database by the first one's keys.
A failure is dropped too: its error page would replace that result and bind
the buffer to the closed connection."
  (let ((async-conn (make-clutch-test-conn))
        (other-conn (make-clutch-test-conn)))
    (dolist (reply (list (list (make-clutch-db-result :rows '((3) (4))) nil)
                         (list nil '(clutch-db-error "connection closed"))))
      (setf (clutch-test-conn-live async-conn) t)
      (clutch-test--with-result-state
          (:columns '("id") :rows '((1) (2)) :connection async-conn
                    :base-query "SELECT id FROM t" :server-pageable t :result-max-rows 2)
        (clutch-test--with-async-statements finishes
          (let (shown)
            (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
                       (lambda (&rest _) "SELECT id FROM t PAGE 1"))
                      ((symbol-function 'clutch--show-execution-error)
                       (lambda (&rest _) (setq shown t) "failed"))
                      ((symbol-function 'clutch--refresh-display) #'ignore)
                      ((symbol-function 'message) #'ignore))
              (clutch-result--execute-page 1)
              (setf (clutch-test-conn-live async-conn) nil)
              (apply (cdar finishes) reply)
              ;; Before the reply is handled, the buffer shows another result.
              (setq-local clutch-connection other-conn
                          clutch--result-rows '((10) (20)))
              (ert-run-idle-timers)
              (should-not shown)
              (should (equal clutch--result-rows '((10) (20))))
              (should (eq clutch-connection other-conn)))))))))

(ert-deftest clutch-test-query-activity-reply-needs-its-buffer-on-its-connection ()
  "A reply should reach its handler only while its buffer holds its connection.
That is the connection the reply came from, which an idle reconnect puts in
the buffer in place of the reserved one.  A buffer that holds another
connection, or none, ends the activity and calls MOVED; a killed buffer ends
it and says so; a handler that exits nonlocally ends it too."
  (let ((clutch-db--foreground-connections (make-hash-table :test 'eq))
        messages)
    (cl-letf (((symbol-function 'clutch--update-mode-line) #'ignore)
              ((symbol-function 'clutch--execution-refresh-start) #'ignore)
              ((symbol-function 'message)
               (lambda (format-string &rest args)
                 (push (apply #'format format-string args) messages))))
      (cl-flet ((reply (buffer-holds reply-from &optional kill handle)
                  (let ((buffer (generate-new-buffer " *clutch-reply*"))
                        activity events)
                    (with-current-buffer buffer
                      (setq-local clutch-connection 'old-conn)
                      (setq activity (clutch--begin-query-activity 'old-conn))
                      (setq-local clutch-connection buffer-holds))
                    (when kill
                      (kill-buffer buffer))
                    (condition-case nil
                        (clutch--query-activity-reply
                         activity reply-from
                         (or handle (lambda () (push 'handled events)))
                         :moved (lambda () (push 'moved events)))
                      (error (push 'signalled events)))
                    (when (buffer-live-p buffer)
                      (kill-buffer buffer))
                    (list (nreverse events)
                          (and (plist-get activity :ended) t)))))
        (should (equal (reply 'old-conn 'old-conn) '((handled) nil)))
        (should (equal (reply 'new-conn 'new-conn) '((handled) nil)))
        (should (equal (reply 'other-conn 'old-conn) '((moved) t)))
        (should (equal (reply nil 'old-conn) '((moved) t)))
        (should (equal (reply 'old-conn 'old-conn t) '(nil t)))
        (should (member "Query finished after its buffer was killed" messages))
        (should (equal (reply 'old-conn 'old-conn nil
                              (lambda () (error "Boom")))
                       '((signalled) t)))))))

(ert-deftest clutch-test-query-activity-end-keeps-a-later-ones-time ()
  "Ending a query activity should leave the time of a later one in its buffer.
A page load that ends after its buffer moved to another connection and
started loading a page there cleared the time of that running load."
  (let ((async-conn (make-clutch-test-conn))
        (other-conn (make-clutch-test-conn)))
    (clutch-test--with-result-state
        (:columns '("id") :rows '((1) (2)) :connection async-conn
                  :base-query "SELECT id FROM t" :server-pageable t :result-max-rows 2)
      (clutch-test--with-async-statements finishes
        (cl-letf (((symbol-function 'clutch-db-build-paged-sql)
                   (lambda (&rest _) "SELECT id FROM t PAGE 1"))
                  ((symbol-function 'clutch--refresh-display) #'ignore)
                  ((symbol-function 'message) #'ignore))
          (clutch-result--execute-page 1)
          (funcall (cdar finishes) nil '(clutch-db-error "connection closed"))
          (setq-local clutch-connection other-conn)
          (clutch-result--execute-page 1)
          (ert-run-idle-timers)
          (should (gethash other-conn clutch--running-queries))
          (should clutch--execution-start-time)
          (funcall (cdar finishes)
                   (make-clutch-db-result :columns clutch--result-column-defs
                                          :rows '((3) (4)))
                   nil)
          (ert-run-idle-timers)
          (should-not clutch--execution-start-time))))))

(ert-deftest clutch-test-last-page-counts-rows-first ()
  "The last page of an uncounted result should load once the count arrives.
C-g during the count of a last-page move should stop the page load.
The cancel may meet a count that has already finished; the move stops
there, and the result keeps its rows and its unknown total."
  (let ((async-conn (make-clutch-test-conn)))
    (pcase-dolist (`(,cancel ,sent ,total)
                   '((nil ("SELECT id FROM t PAGE 2" "SELECT count(*) FROM t") 5)
                     (t ("SELECT count(*) FROM t") nil)))
      (ert-info ((format "cancelled: %s" cancel))
        (clutch-test--with-result-state
            (:columns '("id") :rows '((1) (2)) :connection async-conn
                      :base-query "SELECT id FROM t" :server-pageable t :server-rewritable t
                      :page-total-rows nil :result-max-rows 2)
          (clutch-test--with-async-statements finishes
            (cl-letf (((symbol-function 'clutch-db-build-count-sql)
                       (lambda (&rest _) "SELECT count(*) FROM t"))
                      ((symbol-function 'clutch-db-build-paged-sql)
                       (lambda (_conn _sql page-num &rest _)
                         (format "SELECT id FROM t PAGE %d" page-num)))
                      ((symbol-function 'clutch-db-interrupt-query) (lambda (_conn) t))
                      ((symbol-function 'clutch--refresh-display) #'ignore)
                      ((symbol-function 'clutch--refresh-footer-line) #'ignore)
                      ((symbol-function 'message) #'ignore))
              (clutch-result-last-page)
              (should (equal (mapcar #'car finishes) '("SELECT count(*) FROM t")))
              (when cancel
                (clutch-cancel-query-or-quit))
              (funcall (cdar finishes) (make-clutch-db-result :rows '((5))) nil)
              (ert-run-idle-timers)
              (should (equal (mapcar #'car finishes) sent))
              (should (equal clutch--page-total-rows total))
              (should (equal clutch--result-rows '((1) (2))))
              (if cancel
                  (should-not (clutch-db--foreground-busy-p async-conn))
                ;; The page load counts its own time once the count's has ended.
                (should clutch--execution-start-time)))))))))

(ert-deftest clutch-test-last-page-confirms-staged-edits-before-async-work ()
  "M-> confirms discarding staged edits before querying and handles async cancels."
  (let ((async-conn (make-clutch-test-conn)))
    ;; Declining upfront sends no count query and signals cleanly.
    (clutch-test--with-result-state
        (:columns '("id") :rows '((1) (2)) :connection async-conn
                  :base-query "SELECT id FROM t" :server-pageable t :server-rewritable t
                  :pending-edits '(((0 . 0) . "edited"))
                  :page-total-rows nil :result-max-rows 2)
      (setq-local clutch--page-has-more t)
      (let ((prompts 0))
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'yes-or-no-p)
                     (lambda (_prompt) (cl-incf prompts) nil)))
            (should-error (clutch-result-last-page) :type 'user-error)
            (should (= prompts 1))
            (should-not finishes)))))
    ;; Duplicate-column queries also confirm upfront before scanning rows.
    (clutch-test--with-result-state
        (:columns '("id" "id") :rows '((1 1) (2 2)) :connection async-conn
                  :base-query "SELECT id, id FROM t" :server-pageable t :server-rewritable nil
                  :pending-edits '(((0 . 0) . "edited"))
                  :page-total-rows nil :result-max-rows 2)
      (setq-local clutch--page-has-more t)
      (let ((prompts 0) streamed)
        (cl-letf (((symbol-function 'yes-or-no-p)
                   (lambda (_prompt) (cl-incf prompts) nil))
                  ((symbol-function 'clutch-db-stream-rows-async)
                   (lambda (&rest _) (setq streamed t) t)))
          (should-error (clutch-result-last-page) :type 'user-error)
          (should (= prompts 1))
          (should-not streamed))))
    ;; Accepting upfront prompts once, not again when the count arrives.
    (clutch-test--with-result-state
        (:columns '("id") :rows '((1) (2)) :connection async-conn
                  :base-query "SELECT id FROM t" :server-pageable t :server-rewritable t
                  :pending-edits '(((0 . 0) . "edited"))
                  :page-total-rows nil :result-max-rows 2)
      (setq-local clutch--page-has-more t)
      (let ((prompts 0))
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'yes-or-no-p)
                     (lambda (_prompt) (cl-incf prompts) t))
                    ((symbol-function 'clutch-db-build-count-sql)
                     (lambda (&rest _) "SELECT count(*) FROM t"))
                    ((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_conn _sql page-num &rest _)
                       (format "SELECT id FROM t PAGE %d" page-num)))
                    ((symbol-function 'clutch--refresh-display) #'ignore)
                    ((symbol-function 'clutch--refresh-footer-line) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (clutch-result-last-page)
            (should (= prompts 1))
            (funcall (cdar finishes) (make-clutch-db-result :rows '((5))) nil)
            (ert-run-idle-timers)
            (should (= prompts 1))
            (should (equal (mapcar #'car finishes)
                           '("SELECT id FROM t PAGE 2" "SELECT count(*) FROM t")))))))
    ;; An async user-error in an on-result continuation is reported, not escaped.
    (clutch-test--with-result-state
        (:columns '("id") :rows '((1) (2)) :connection async-conn
                  :base-query "SELECT id FROM t" :server-pageable t :server-rewritable t
                  :pending-edits '(((0 . 0) . "edited"))
                  :page-total-rows nil :result-max-rows 2)
      (setq-local clutch--page-has-more nil)
      (let (messages)
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'yes-or-no-p) (lambda (_prompt) nil))
                    ((symbol-function 'clutch-db-build-count-sql)
                     (lambda (&rest _) "SELECT count(*) FROM t"))
                    ((symbol-function 'clutch--refresh-footer-line) #'ignore)
                    ((symbol-function 'message)
                     (lambda (fmt &rest args)
                       (when fmt (push (apply #'format fmt args) messages)))))
            (clutch-result-last-page)
            (funcall (cdar finishes) (make-clutch-db-result :rows '((5))) nil)
            (ert-run-idle-timers)
            (should (member "Page change cancelled" messages))
            (should (= clutch--page-total-rows 5))))))))

(ert-deftest clutch-test-oracle-duplicate-column-join-console-to-last-page ()
  "An Oracle duplicate-column JOIN should open from a console and navigate through M->."
  (require 'clutch-db-jdbc)
  (let* ((oracle-conn (make-clutch-jdbc-conn :driver 'oracle :params '(:driver oracle)))
         (clutch--running-queries (make-hash-table :test 'eq))
         (clutch-db--foreground-connections (make-hash-table :test 'eq))
         (sql "SELECT a.id, b.id FROM a JOIN b ON a.id = b.id ORDER BY a.id")
         (batches '(((1 10) (2 20)) ((3 30) (4 40)) ((5 50))))
         (clutch-result-max-rows 2)
         (console (generate-new-buffer " *clutch-oracle-console*"))
         (result-buf nil)
         query-sqls
         stream-batches-read)
    (unwind-protect
        (cl-letf (((symbol-function 'clutch--connection-alive-p) (lambda (_) t))
                  ((symbol-function 'clutch--ensure-connection) #'ignore)
                  ((symbol-function 'clutch-db-live-p) (lambda (_) t))
                  ((symbol-function 'clutch-db-resolution-context) (lambda (_) 'oracle))
                  ((symbol-function 'clutch-db-metadata-scope) (lambda (_) '("APP")))
                  ((symbol-function 'clutch-db-row-identity-candidates) (lambda (&rest _) nil))
                  ((symbol-function 'clutch--load-fk-info) #'ignore)
                  ((symbol-function 'clutch-result--show-buffer) #'ignore)
                  ((symbol-function 'clutch--refresh-display) #'ignore)
                  ((symbol-function 'clutch--refresh-footer-line) #'ignore)
                  ((symbol-function 'message) #'ignore)
                  ((symbol-function 'clutch-db-query-async)
                   (lambda (_conn sent callback)
                     (push sent query-sqls)
                     (funcall callback nil
                              '(clutch-db-error "ORA-00918: column ambiguously defined"
                                                (:diag (:vendor-code 918))))
                     t))
                  ((symbol-function 'clutch-db-stream-rows-async)
                   (lambda (_conn sent on-rows outcome)
                     (if (string-match-p "\\bSELECT id FROM a JOIN b\\b" sent)
                         (funcall outcome nil
                                  '(clutch-db-error "ORA-00918: column ambiguously defined"
                                                    (:diag (:vendor-code 918))))
                       (let ((read 0))
                         (cl-loop for batch in batches
                                  do (cl-incf read)
                                  until (eq (funcall on-rows batch) 'stop))
                         (push read stream-batches-read)
                         (funcall outcome
                                  (make-clutch-db-result
                                   :connection oracle-conn
                                   :columns '((:name "ID" :type-category numeric)
                                              (:name "ID" :type-category numeric))
                                   :rows nil)
                                  nil)))
                     t)))
          ;; 1. Console execution hits ORA-00918 on ROWNUM page 0 and falls back
          ;;    to a bounded stream that stops once page-size + 1 rows arrive.
          (with-current-buffer console
            (setq-local clutch-connection oracle-conn
                        clutch--connection-params '(:driver oracle)
                        clutch--conn-sql-product 'oracle)
            (clutch--execute sql)
            (clutch-test--await-queries)
            (setq result-buf clutch--last-result-buffer))
          (should (buffer-live-p result-buf))
          (should (= (length query-sqls) 1))
          (should (string-match-p "ROWNUM <= 3" (car query-sqls)))
          ;; Stopped on batch 2 (rows 3-4) without reading batch 3.
          (should (equal stream-batches-read '(2)))
          (with-current-buffer result-buf
            (should clutch--result-server-pageable)
            (should-not clutch--result-server-rewritable)
            (should clutch--page-has-more)
            (should (equal clutch--result-columns '("ID" "ID")))
            (should (equal clutch--result-rows '((1 10) (2 20))))
            ;; 2. Next page streams window (2 . 3) without ROWNUM.
            (clutch-result-next-page)
            (clutch-test--await-queries)
            (should (= (length query-sqls) 1))
            (should (= clutch--page-current 1))
            (should (equal clutch--result-rows '((3 30) (4 40))))
            (should clutch--page-has-more)
            ;; 3. M-> counts via stream and loads the last window.
            (clutch-result-last-page)
            (clutch-test--await-queries)
            (should (= clutch--page-total-rows 5))
            (should (= clutch--page-current 2))
            (should (= clutch--page-offset 3))
            (should (equal clutch--result-rows '((4 40) (5 50))))
            (should-not clutch--page-has-more)
            ;; 4. P then M-> again (with total cached) still avoids ROWNUM.
            (clutch-result-prev-page)
            (clutch-test--await-queries)
            (should (= clutch--page-current 1))
            (should (equal clutch--result-rows '((3 30) (4 40))))
            (clutch-result-last-page)
            (clutch-test--await-queries)
            (should (= (length query-sqls) 1))
            (should (= clutch--page-current 2))
            (should (= clutch--page-offset 3))
            (should (equal clutch--result-rows '((4 40) (5 50))))
            (should-not clutch--page-has-more)
            (should-error (clutch-result-last-page) :type 'user-error))
          ;; 5. A genuinely ambiguous Oracle query still reports ORA-00918.
          (let (outcome)
            (with-current-buffer console
              (clutch--execute-statement-attempt
               "SELECT id FROM a JOIN b ON a.id = b.id" oracle-conn t nil nil
               (lambda (res) (setq outcome res)))
              (clutch-test--await-queries))
            (should (plist-get outcome :error))
            (should (string-match-p "ORA-00918"
                                    (clutch-db--error-message (plist-get outcome :error))))
            (should-not (clutch-db--foreground-busy-p oracle-conn))))
      (when (buffer-live-p result-buf) (kill-buffer result-buf))
      (when (buffer-live-p console) (kill-buffer console)))))

(ert-deftest clutch-test-mysql-hash-comment-limit-pagination-workflow ()
  "MySQL # comment mentioning LIMIT must paginate consistently across open, N, M->, and export."
  (let* ((mysql-conn (make-clutch-test-conn :backend 'mysql :params '(:driver mysql)))
         (clutch--running-queries (make-hash-table :test 'eq))
         (clutch-db--foreground-connections (make-hash-table :test 'eq))
         (sql "SELECT id FROM page_probe # LIMIT is intentionally absent\nORDER BY id")
         (clutch-result-max-rows 2)
         (console (generate-new-buffer " *clutch-mysql-hash-console*"))
         (result-buf nil))
    (setf (clutch-test-conn-queries mysql-conn)
          (cl-loop for (query column rows) in
                   `((,(concat sql " LIMIT 3 OFFSET 0") "id" ((1) (2) (3)))
                     (,(concat sql " LIMIT 3 OFFSET 2") "id" ((3) (4) (5)))
                     ("SELECT COUNT(*) FROM (SELECT id FROM page_probe # LIMIT is intentionally absent\n) AS _clutch_count"
                      "COUNT(*)" ((7)))
                     (,(concat sql " LIMIT 3 OFFSET 5") "id" ((6) (7))))
                   collect (cons query (make-clutch-db-result
                                        :connection mysql-conn
                                        :columns (list (list :name column :type-category 'numeric))
                                        :rows rows))))
    (unwind-protect
        (cl-letf (((symbol-function 'clutch-db-row-identity-candidates) (lambda (&rest _) nil))
                  ((symbol-function 'clutch--load-fk-info) #'ignore)
                  ((symbol-function 'clutch-result--show-buffer) #'ignore)
                  ((symbol-function 'clutch-db-query-async)
                   (lambda (conn query callback)
                     (funcall callback (clutch-db-query conn query) nil)
                     t)))
          (with-current-buffer console
            (setq-local clutch-connection mysql-conn
                        clutch--connection-params '(:driver mysql)
                        clutch--conn-sql-product 'mysql)
            (clutch--execute sql)
            (clutch-test--await-queries)
            (setq result-buf clutch--last-result-buffer))
          (should (buffer-live-p result-buf))
          (with-current-buffer result-buf
            (should clutch--result-server-pageable)
            (should (= clutch--page-current 0))
            (should (equal clutch--result-rows '((1) (2))))
            (should clutch--page-has-more)
            (clutch-result-next-page)
            (clutch-test--await-queries)
            (should (= clutch--page-current 1))
            (should (equal clutch--result-rows '((3) (4))))
            (should clutch--page-has-more)
            (clutch-result-last-page)
            (clutch-test--await-queries)
            (should (= clutch--page-total-rows 7))
            (should (= clutch--page-current 3))
            (should (= clutch--page-offset 5))
            (should (equal clutch--result-rows '((6) (7))))
            (should-not clutch--page-has-more)
            ;; Export must also see that # LIMIT is a comment and request paged batches.
            (let (export-page-size)
              (cl-letf (((symbol-function 'clutch-result--read-query-batches)
                         (lambda (_eff _query page-size _on-batch done &optional _stream)
                           (setq export-page-size page-size)
                           (funcall done nil))))
                (clutch-result--map-export-batches #'ignore #'ignore))
              (should (integerp export-page-size))))
          (should-not (clutch-test-conn-queries mysql-conn))
          ;; Pair real MySQL # comments before FROM (must skip hidden keys so
          ;; FROM stays intact) with a '#' string literal (must keep hidden keys
          ;; so non-PK columns remain editable).
          (let ((comment-before-from
                 "SELECT 1 AS marker # loaded into the report\nFROM page_probe")
                (literal-hash
                 "SELECT title, CONCAT('#', id) AS ticket FROM tickets ORDER BY id")
                (clutch--row-identity-cache (make-hash-table :test 'eq))
                (clutch-result-max-rows 10)
                sent-pair)
            (cl-letf (((symbol-function 'clutch-db-row-identity-candidates)
                       (lambda (_conn table &rest _)
                         (should (member table '("page_probe" "tickets")))
                         (list (list :kind 'primary-key :name "PRIMARY" :columns '("id")))))
                      ((symbol-function 'clutch-db-query-async)
                       (lambda (conn sent callback)
                         (push sent sent-pair)
                         (funcall callback
                                  (if (string-search "FROM tickets" sent)
                                      (make-clutch-db-result
                                       :connection conn
                                       :columns '((:name "title" :type-category text)
                                                  (:name "ticket" :type-category text)
                                                  (:name "clutch__rid_0" :type-category numeric))
                                       :rows '(("Bug" "#41" 41) ("Fix" "#42" 42)))
                                    (make-clutch-db-result
                                     :connection conn
                                     :columns '((:name "marker" :type-category numeric))
                                     :rows '((1) (1) (1))))
                                  nil)
                         t)))
              (with-current-buffer console
                (clutch--execute comment-before-from)
                (clutch-test--await-queries))
              (should (equal (car sent-pair)
                             (concat comment-before-from " LIMIT 11 OFFSET 0")))
              (with-current-buffer result-buf
                (should (equal clutch--result-rows '((1) (1) (1)))))
              (with-current-buffer console
                (clutch--execute literal-hash)
                (clutch-test--await-queries))
              (should (string-match-p
                       "AS \"clutch__rid_0\" FROM tickets ORDER BY id\n? LIMIT 11 OFFSET 0\\'"
                       (car sent-pair)))
              (with-current-buffer result-buf
                (should clutch--row-identity)
                (should (equal (plist-get clutch--row-identity :indices) '(2)))
                (should (equal (clutch--column-names-for-indices
                                (clutch--visible-columns))
                               '("title" "ticket")))
                (should (equal (plist-get (nth 0 clutch--result-column-defs)
                                          :source-column)
                               "title"))))))
      (when (buffer-live-p result-buf) (kill-buffer result-buf))
      (when (buffer-live-p console) (kill-buffer console)))))

(ert-deftest clutch-test-async-execute-drops-outcome-of-killed-buffer ()
  "A statement finishing after its buffer is killed should only be reported."
  (let ((async-conn (make-clutch-test-conn)))
    (let ((buffer (generate-new-buffer " *clutch-async-source*"))
          messages displayed)
      (clutch-test--with-async-statements finishes
        (cl-letf (((symbol-function 'clutch-result--display)
                   (lambda (&rest _args) (setq displayed t)))
                  ((symbol-function 'message)
                   (lambda (format-string &rest args)
                     (push (apply #'format format-string args) messages))))
          (with-current-buffer buffer
            (setq-local clutch-connection async-conn)
            (clutch--execute "UPDATE t SET n = 1 WHERE id = 1"))
          (kill-buffer buffer)
          (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
          (ert-run-idle-timers)
          (should-not displayed)
          (should (member "Query finished after its buffer was killed" messages))
          (should-not (gethash async-conn clutch--running-queries))
          (should-not (clutch-db--foreground-busy-p async-conn)))))))

(ert-deftest clutch-test-batch-redisplays-once-per-interval ()
  "A batch draws its first statement at once, then at most once per interval.
Each forced redisplay costs milliseconds, and two per statement made up
half the run time of a script of thousands of short statements.  The clock
is controlled, so the result does not depend on the speed of the machine."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (dotimes (i 4)
        (insert (format "UPDATE t SET n = %d;\n" i)))
      (setq-local clutch-connection async-conn)
      (let ((now 1000.0)
            (redisplays 0))
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'clutch-result--display) #'ignore)
                    ((symbol-function 'message) #'ignore)
                    ((symbol-function 'float-time) (lambda (&rest _) now))
                    ((symbol-function 'redisplay)
                     (lambda (&rest _) (cl-incf redisplays))))
            (cl-flet ((finish ()
                        (funcall (cdar finishes)
                                 (make-clutch-db-result :affected-rows 1) nil)
                        (ert-run-idle-timers)))
              (clutch--execute-statements
               (clutch--split-statement-specs (buffer-string) (point-min)))
              ;; The activity redisplays once itself, and the first statement
              ;; is drawn at once.
              (should (= redisplays 2))
              ;; Within the interval the next statements draw nothing.
              (finish)
              (finish)
              (should (= redisplays 2))
              ;; Once it has passed, the next statement draws again.
              (setq now (+ now 1.0))
              (finish)
              (should (= redisplays 3)))))))))

(ert-deftest clutch-test-batch-markers-stay-on-their-statement-lines ()
  "Each statement of a batch is marked on its own line.
A comment after the previous semicolon used to pull the marker, and the
text sent, onto the line above."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (insert "UPDATE a SET n = 1; -- first\nUPDATE b SET n = 2; -- second\n")
      (setq-local clutch-connection async-conn)
      (clutch-test--with-async-statements finishes
        (cl-letf (((symbol-function 'clutch-result--display) #'ignore)
                  ((symbol-function 'message) #'ignore))
          (clutch--execute-statements
           (clutch--split-statement-specs (buffer-string) (point-min)))
          (should (equal (mapcar #'car finishes) '("UPDATE a SET n = 1")))
          (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
          (ert-run-idle-timers)
          (should (equal (mapcar #'car finishes)
                         '("UPDATE b SET n = 2" "UPDATE a SET n = 1")))
          (should (= (line-number-at-pos
                      (overlay-start clutch--executed-sql-overlay))
                     2))
          (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
          (ert-run-idle-timers)
          (should (= (line-number-at-pos
                      (overlay-start clutch--executed-sql-overlay))
                     2)))))))

(ert-deftest clutch-test-async-markers-follow-edits-while-running ()
  "Status markers should stay on their statement while the buffer is edited.
While it runs or is being cancelled, its background covers just its text.
A statement deleted while it runs leaves no marker behind."
  (let ((async-conn (make-clutch-test-conn)))
    (cl-flet ((marker-line ()
                (save-excursion
                  (goto-char (overlay-start clutch--executed-sql-overlay))
                  (buffer-substring-no-properties
                   (line-beginning-position) (line-end-position))))
              (marked-text ()
                (buffer-substring-no-properties
                 (overlay-start clutch--executed-sql-overlay)
                 (overlay-end clutch--executed-sql-overlay))))
      (with-temp-buffer
        (insert "SELECT 1;\nUPDATE t SET n = 1;\n")
        (setq-local clutch-connection async-conn)
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'clutch-result--display) #'ignore)
                    ((symbol-function 'clutch-db-interrupt-query) (lambda (_conn) t)))
            (clutch--execute-and-mark "UPDATE t SET n = 1;" 11 (point-max))
            (goto-char (point-min))
            (insert "-- typed while it runs\n")
            (save-excursion
              (goto-char (overlay-start clutch--executed-sql-overlay))
              (insert "-- typed at its start\n"))
            (should (equal (marked-text) "UPDATE t SET n = 1;"))
            (clutch-cancel-query-or-quit)
            (should (equal (marker-line) "UPDATE t SET n = 1;"))
            (should (equal (marked-text) "UPDATE t SET n = 1;"))
            (should (eq (overlay-get clutch--executed-sql-overlay 'face)
                        'clutch-cancelling-sql-face))
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (ert-run-idle-timers)
            (should (equal (marker-line) "UPDATE t SET n = 1;")))))
      (with-temp-buffer
        (insert "SELECT 1;  \nUPDATE t SET n = 1;\n")
        (setq-local clutch-connection async-conn)
        (goto-char (point-min))
        (search-forward "UPDATE")
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'clutch-result--display) #'ignore))
            (clutch-execute-dwim (point) (point))
            (goto-char (point-min))
            (end-of-line)
            (insert "-- typed while it runs")
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (ert-run-idle-timers)
            (should (equal (marker-line) "UPDATE t SET n = 1;")))))
      (with-temp-buffer
        (insert "UPDATE a SET n = 1;\nUPDATE b SET n = 2;\n")
        (setq-local clutch-connection async-conn)
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'clutch-result--display) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (clutch--execute-statements
             (clutch--split-statement-specs (buffer-string) (point-min)))
            (goto-char (point-min))
            (insert "-- typed while the first one runs\n")
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (ert-run-idle-timers)
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (ert-run-idle-timers)
            (should (equal (marker-line) "UPDATE b SET n = 2;")))))
      (with-temp-buffer
        (insert "SELECT 1;\nUPDATE t SET n = 1;\n")
        (setq-local clutch-connection async-conn)
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'clutch-result--display) #'ignore))
            (clutch--execute-and-mark "UPDATE t SET n = 1;" 11 (point-max))
            (delete-region 11 (point-max))
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (ert-run-idle-timers)
            (should-not clutch--executed-sql-overlay)))))))

(ert-deftest clutch-test-execute-at-point-flashes-the-statement ()
  "The statement picked at point should flash first.
SQLite runs it synchronously, which blocks pulse's timers and redisplay,
so the flash is drawn before it runs.  Point stays and no region becomes
active.  The flash marks the picked statement before any confirmation,
so a declined statement has flashed too.  SQL run without a source
region, as from the REPL, does not flash, and
`clutch-pulse-statement-at-point' set to nil turns the flash off."
  (require 'clutch-db-sqlite)
  (skip-unless (sqlite-available-p))
  (let* ((conn (clutch-db-connect 'sqlite '(:database ":memory:")))
         events
         (record-query (lambda (_conn sql) (push (cons 'query sql) events))))
    ;; Emacs 32 replaces a generic's lazy dispatcher on its first call,
    ;; which drops a `cl-letf' wrapper but keeps advice.
    (advice-add 'clutch-db-query :before record-query)
    (unwind-protect
        (with-temp-buffer
          (clutch-mode)
          (setq-local clutch-connection conn)
          (insert "SELECT 1 AS a;\nSELECT 2 AS b;\n")
          (goto-char (point-min))
          (search-forward "SELECT 2")
          (cl-letf (((symbol-function 'pulse-momentary-highlight-region)
                     (lambda (beg end &rest _)
                       (push (cons 'pulse (buffer-substring-no-properties beg end))
                             events)))
                    ((symbol-function 'redisplay)
                     (lambda (&rest _) (push 'redisplay events)))
                    ((symbol-function 'clutch-result--display) #'ignore))
            (let ((point (point)))
              (call-interactively #'clutch-execute-dwim)
              (should (= (point) point))
              (should-not (region-active-p)))
            (let ((sent (seq-drop-while (lambda (event)
                                          (not (eq (car-safe event) 'pulse)))
                                        (reverse events))))
              (should (equal (seq-take sent 2) '((pulse . "SELECT 2 AS b") redisplay)))
              (should (string-prefix-p "SELECT 2 AS b" (cdr (assq 'query sent)))))
            (setq events nil)
            (clutch--execute "SELECT 3")
            (should-not (assq 'pulse events))
            (setq events nil)
            (let ((clutch-pulse-statement-at-point nil))
              (call-interactively #'clutch-execute-dwim))
            (should (string-prefix-p "SELECT 2 AS b" (cdr (assq 'query events))))
            (should-not (assq 'pulse events))
            (setq events nil)
            (goto-char (point-max))
            (insert "DELETE FROM t WHERE id = 1;")
            (cl-letf (((symbol-function 'yes-or-no-p) #'ignore))
              (should-error (call-interactively #'clutch-execute-dwim)
                            :type 'user-error))
            (should (equal (assq 'pulse events)
                           '(pulse . "DELETE FROM t WHERE id = 1")))
            (should-not (assq 'query events))))
      (advice-remove 'clutch-db-query record-query)
      (clutch-db-disconnect conn))))

(ert-deftest clutch-test-execute-chosen-text-does-not-flash ()
  "A region, the buffer and each statement of a batch should not flash.
The user chose that text, so it needs no flash to show what runs."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (insert "UPDATE a SET n = 1;\nUPDATE b SET n = 2;\n")
      (setq-local clutch-connection async-conn)
      (let ((transient-mark-mode t)
            flashes)
        (clutch-test--with-async-statements finishes
          (cl-letf (((symbol-function 'pulse-momentary-highlight-region)
                     (lambda (beg end &rest _)
                       (push (buffer-substring-no-properties beg end) flashes)))
                    ((symbol-function 'clutch-result--display) #'ignore)
                    ((symbol-function 'message) #'ignore))
            (cl-flet ((finish ()
                        (funcall (cdar finishes)
                                 (make-clutch-db-result :affected-rows 1) nil)
                        (ert-run-idle-timers)))
              (clutch-execute-buffer)
              (finish)
              (finish)
              (should (equal (mapcar #'car finishes)
                             '("UPDATE b SET n = 2" "UPDATE a SET n = 1")))
              (goto-char (point-min))
              (set-mark (line-end-position))
              (call-interactively #'clutch-execute-dwim)
              (finish)
              (should (equal (caar finishes) "UPDATE a SET n = 1"))
              (should (= (length finishes) 3))
              (should-not flashes))))))))

(ert-deftest clutch-test-async-statements-run-one-after-another ()
  "A batch should send each statement after the previous one finishes."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection async-conn)
      (clutch-test--with-async-statements finishes
        (let (messages)
          (cl-letf (((symbol-function 'clutch--show-execution-error)
                     (lambda (&rest _args) "duplicate key"))
                    ((symbol-function 'message)
                     (lambda (format-string &rest args)
                       (push (apply #'format format-string args) messages))))
            (clutch--execute-statements
             '("INSERT INTO t VALUES (1)"
               "INSERT INTO t VALUES (2)"
               "INSERT INTO t VALUES (3)"))
            (should (equal (mapcar #'car finishes) '("INSERT INTO t VALUES (1)")))
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            (ert-run-idle-timers)
            (should (equal (mapcar #'car finishes)
                           '("INSERT INTO t VALUES (2)"
                             "INSERT INTO t VALUES (1)")))
            (funcall (cdar finishes) nil '(clutch-db-error "duplicate key"))
            (ert-run-idle-timers)
            (should (= (length finishes) 2))
            (should (cl-find-if (lambda (text)
                                  (string-prefix-p
                                   "Statement 2 failed: duplicate key" text))
                                messages))
            (should-not (clutch-db--foreground-busy-p async-conn))))))))

(ert-deftest clutch-test-async-batch-stops-when-cancel-meets-a-finished-statement ()
  "C-g should stop a batch even when its statement finishes first.
A statement's result can arrive before the cancel; that statement keeps
its outcome and the next one does not run, even if cancellation fails."
  (let ((async-conn (make-clutch-test-conn)))
    (dolist (cancel-result '(t nil error))
      (ert-info ((format "Cancel result: %S" cancel-result))
        (with-temp-buffer
          (clutch-mode)
          (setq-local clutch-connection async-conn)
          (insert "UPDATE t SET n = 1 WHERE id = 1; DELETE FROM t WHERE id = 2;")
          (clutch-test--with-async-statements finishes
            (let (messages recorded)
              (cl-letf (((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                        ((symbol-function 'clutch-db-interrupt-query)
                         (lambda (_conn)
                           (if (eq cancel-result 'error)
                               (signal 'clutch-db-error '("Cancel refused"))
                             cancel-result)))
                        ((symbol-function 'clutch--record-tx-state-after-query)
                         (lambda (_conn sql) (push sql recorded)))
                        ((symbol-function 'message)
                         (lambda (format-string &rest args)
                           (push (apply #'format format-string args) messages))))
                (call-interactively #'clutch-execute-buffer)
                (call-interactively #'clutch-cancel-query-or-quit)
                (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
                (ert-run-idle-timers)
                (should (equal (mapcar #'car finishes)
                               '("UPDATE t SET n = 1 WHERE id = 1")))
                (should (equal recorded '("UPDATE t SET n = 1 WHERE id = 1")))
                (should (member "1 statement executed, then cancelled" messages))
                (should-not (gethash async-conn clutch--running-queries))
                (should-not (clutch-db--foreground-busy-p async-conn))))))))))

(ert-deftest clutch-test-confirmed-cancel-is-not-reported-as-a-problem ()
  "Only a confirmed cancellation is quiet after C-g."
  (dolist (code '(1013 12592))
    (with-temp-buffer
      (clutch-mode)
      (setq-local clutch-connection (make-clutch-test-conn :backend 'oracle))
      (clutch-test--with-async-statements finishes
        (let (messages)
          (cl-letf (((symbol-function 'clutch-db-interrupt-query) (lambda (_) t))
                    ((symbol-function 'clutch-result--display-error) #'ignore)
                    ((symbol-function 'message)
                     (lambda (format-string &rest args)
                       (push (apply #'format format-string args) messages))))
            (clutch--execute "SELECT 1 FROM DUAL")
            (call-interactively #'clutch-cancel-query-or-quit)
            (funcall (cdar finishes) nil
                     `(clutch-db-error ,(format "ORA-%05d" code)
                       (:backend jdbc :diag (:category "cancel" :vendor-code ,code))))
            (ert-run-idle-timers)
            (if (= code 1013)
                (progn
                  (should (equal messages '("Query cancelled")))
                  (should-not clutch--buffer-error-details))
              (should (string-match-p "ORA-12592"
                                      (plist-get clutch--buffer-error-details :summary))))
            (should-not (clutch-db--foreground-busy-p clutch-connection))))))))

(ert-deftest clutch-test-async-batch-releases-its-connection-on-a-quit ()
  "A quit while a batch starts its next statement should end the batch.
Otherwise the connection stays reserved and the mode line keeps counting."
  (let ((async-conn (make-clutch-test-conn)))
    (with-temp-buffer
      (setq-local clutch-connection async-conn)
      (clutch-test--with-async-statements finishes
        (let ((execute (symbol-function 'clutch--execute-statement))
              (calls 0))
          (cl-letf (((symbol-function 'message) #'ignore)
                    ((symbol-function 'clutch--execute-statement)
                     (lambda (&rest args)
                       (if (= (cl-incf calls) 2)
                           (signal 'quit nil)
                         (apply execute args)))))
            (clutch--execute-statements
             '("UPDATE t SET n = 1 WHERE id = 1" "UPDATE t SET n = 2 WHERE id = 2"))
            (funcall (cdar finishes) (make-clutch-db-result :affected-rows 1) nil)
            ;; ERT does not fail a test that quits, so take the quit here.
            (condition-case nil (ert-run-idle-timers) (quit nil))
            (should (= calls 2))
            (should-not (clutch-db--foreground-busy-p async-conn))))))))

(ert-deftest clutch-test-async-batch-failure-after-buffer-kill-says-nothing-odd ()
  "A batch statement that fails after its buffer is killed should not say nil."
  (let ((async-conn (make-clutch-test-conn)))
    (let ((source (generate-new-buffer " *clutch-batch-killed*"))
          messages)
      (clutch-test--with-async-statements finishes
        (cl-letf (((symbol-function 'message)
                   (lambda (format-string &rest args)
                     (push (apply #'format format-string args) messages))))
          (with-current-buffer source
            (setq-local clutch-connection async-conn)
            (clutch--execute-statements
             '("UPDATE t SET n = 1 WHERE id = 1" "UPDATE t SET n = 2 WHERE id = 2")))
          (kill-buffer source)
          (funcall (cdar finishes) nil '(clutch-db-error "connection reset"))
          (ert-run-idle-timers)
          (should-not (member "nil" messages))
          (should-not (clutch-db--foreground-busy-p async-conn)))))))

(ert-deftest clutch-test-cancel-command-cancels-a-running-query-or-quits ()
  "C-g should ask once to cancel the running query and otherwise quit."
  (dolist (accepted '(nil t))
    (with-temp-buffer
      (setq-local clutch-connection 'async-conn)
      (let ((clutch--running-queries (make-hash-table :test 'eq))
            interrupts)
        (cl-letf (((symbol-function 'clutch--update-mode-line) #'ignore)
                  ((symbol-function 'message) #'ignore)
                  ((symbol-function 'clutch-db-interrupt-query)
                   (lambda (conn) (push conn interrupts) accepted)))
          (cl-flet ((press ()
                      (condition-case nil
                          (progn (clutch-cancel-query-or-quit) 'cancelled)
                        (quit 'quit))))
            (should (eq (press) 'quit))
            (puthash 'async-conn
                     (list :buffer (current-buffer) :region nil :cancelling nil)
                     clutch--running-queries)
            (should (eq (press) 'cancelled))
            (should (plist-get (gethash 'async-conn clutch--running-queries)
                               :cancelling))
            (should (eq (press) 'quit))
            (should (equal interrupts '(async-conn)))))))))

(ert-deftest clutch-test-present-outcome-uses-executing-connection ()
  "Presentation should use the connection that produced the outcome."
  (let ((result (make-clutch-db-result :columns ["id"] :rows '((1))))
        displayed-connection)
    (cl-letf (((symbol-function 'clutch-result--display-select)
               (lambda (connection &rest _args)
                 (setq displayed-connection connection))))
      (clutch--present-statement-outcome
       "SELECT 1" 'old-conn
       (list :connection 'new-conn
             :result result
             :result-query-p t
             :source-buffer (current-buffer)))
      (should (eq displayed-connection 'new-conn)))))

(ert-deftest clutch-test-handle-query-quit-remembers-interrupt-error-details-and-debug-event ()
  "Interrupt RPC failures should record details and retain reconnect anchors."
  (with-temp-buffer
    (clutch-test--with-sqlite-connection conn
      (let ((clutch-debug-mode t)
            (clutch-connection conn)
            (raw-message "Connection refused (host=db.example.com, port=3306)")
            (captured-message nil)
            (record (generate-new-buffer " *clutch-abandoned-record*")))
        (unwind-protect
            (progn
              (clutch--clear-debug-capture)
              (with-current-buffer record
                (clutch-record-mode)
                (setq-local clutch-connection conn
                            clutch--connection-render-state
                            '(:connected-p t)))
              (cl-letf (((symbol-function 'clutch-db-interrupt-query)
                         (lambda (_conn)
                           (signal 'clutch-db-error (list raw-message))))
                        ((symbol-function 'message)
                         (lambda (fmt &rest args)
                           (setq captured-message (apply #'format fmt args)))))
                (should-error (clutch--handle-query-quit clutch-connection)
                              :type 'clutch-query-interrupted)
                (let* ((summary (clutch--humanize-db-error raw-message))
                       (message-summary
                        (clutch--humanize-db-error raw-message))
                       (details clutch--buffer-error-details)
                       (diag (plist-get details :diag))
                       (context (plist-get diag :context))
                       (debug-text (clutch-test--debug-buffer-string)))
                  (should-not (clutch-db-live-p conn))
                  (should details)
                  (should (eq (plist-get details :backend) 'sqlite))
                  (should (equal (plist-get details :summary) summary))
                  (should (equal (plist-get diag :raw-message) raw-message))
                  (should (plist-member context :sql))
                  (should-not (plist-get context :sql))
                  (should
                   (equal captured-message
                          (format
                           "Interrupt failed: %s"
                           (clutch--debug-workflow-message message-summary))))
                  (dolist (expected
                           `(,(concat "Operation: cancel\nPhase: error")
                             ,(concat "Summary: " message-summary)
                             "Operation: interrupt\nPhase: disconnect"))
                    (should (string-match-p (regexp-quote expected) debug-text)))
                  (with-current-buffer record
                    (should (eq clutch-connection conn))
                    (should
                     (string-match-p
                      "DISCONNECTED"
                      (substring-no-properties
                       (clutch--header-with-disconnect-badge "Record"))))))))
          (when (buffer-live-p record)
            (kill-buffer record)))))))

(ert-deftest clutch-test-execute-uses-backend-result-query-p ()
  "Execute should let the backend classify non-SQL result-set queries."
  (let (captured outcome)
    (cl-letf (((symbol-function 'clutch--confirm-query-execution) #'ignore)
              ((symbol-function 'clutch-db-result-query-p)
               (lambda (conn sql)
                 (setq captured (list conn sql))
                 t))
              ((symbol-function 'clutch--run-db-query)
               (lambda (&rest _) (make-clutch-db-result))))
      (setq outcome
            (clutch-test--await-outcome
             (lambda (k)
               (clutch--execute-statement
                "db.users.find()" 'document-conn nil nil k))))
      (should (equal captured '(document-conn "db.users.find()")))
      (should (plist-get outcome :result-query-p)))))

(ert-deftest clutch-test-execute-statements-confirms-each-nonselect ()
  "Batch execution should apply destructive and high-risk guards."
  (with-temp-buffer
    (clutch-test--with-sqlite-connection conn
      (let (prompts)
        (setq-local clutch-connection conn)
        (clutch-db-query conn "CREATE TABLE users (id INT, admin INT)")
        (cl-letf (((symbol-function 'yes-or-no-p)
                   (lambda (prompt) (push prompt prompts) t))
                  ((symbol-function 'message) #'ignore))
          ;; The UPDATE without a WHERE clause needs YES typed.
          (clutch-test--with-minibuffer-answers '("YES")
            (clutch--execute-statements
             '("UPDATE users SET admin = 1" "DROP TABLE users"))))
        (should (= (length prompts) 1))
        (should (string-prefix-p "Execute destructive query?" (car prompts)))
        ;; A batch stops at a failure, so the DROP ran after the UPDATE.
        (should-not (clutch-db-result-rows
                     (clutch-db-query
                      conn "SELECT name FROM sqlite_master WHERE name = 'users'")))))))

(ert-deftest clutch-test-execute-statements-refreshes-schema-after-ddl ()
  "Batch DDL execution should refresh or invalidate schema metadata.
SQLite refreshes its schema eagerly, so DDL marks it stale; no backend
here exercises the asynchronous refresh a non-eager backend gets."
  (clutch-test--with-isolated-metadata-caches
    (with-temp-buffer
      (clutch-test--with-sqlite-connection conn
        (setq-local clutch-connection conn)
        (cl-letf (((symbol-function 'message) #'ignore))
          (clutch--execute-statements '("CREATE TABLE users (id INT)")))
        (should (equal (clutch-db-result-rows
                        (clutch-db-query
                         conn "SELECT name FROM sqlite_master WHERE type = 'table'"))
                       '(("users"))))
        (should (eq (plist-get (clutch--schema-status-entry conn) :state)
                    'stale))))))

(ert-deftest clutch-test-file-export-writes-collected-batches-together ()
  "File export writes its batches once enough text has collected.
Each write opens the file and creates and deletes its lock file, so a
stream that wrote each small part, one per network read, was slow."
  (let* ((dir (make-temp-file "clutch-export-writes-" t))
         (path (expand-file-name "out.csv" dir))
         (clutch-result--export-write-size 8)
         (writes 0)
         (count-write (lambda (&rest _) (cl-incf writes))))
    (advice-add 'write-region :before count-write)
    (unwind-protect
        (progn
          (clutch-result--write-export-file
           'csv (cdr (assq 'csv clutch--result-export-kinds)) path #'ignore
           :coding 'utf-8-with-signature
           :map-batches (lambda (emit done)
                          (dolist (part '("id\n" "1\n" "2\n" "3\n" "4\n" "5\n"))
                            (funcall emit part 1))
                          (funcall done nil)))
          ;; Nine characters reach the write size; the rest wait for the end.
          (should (= writes 2))
          (should (equal (with-temp-buffer
                           (set-buffer-multibyte nil)
                           (insert-file-contents-literally path)
                           (buffer-string))
                         (encode-coding-string "id\n1\n2\n3\n4\n5\n"
                                               'utf-8-with-signature))))
      (advice-remove 'write-region count-write)
      (delete-directory dir t))))

(ert-deftest clutch-test-success-reply-on-retired-connection-updates-console-and-reconnects ()
  "A query that returns rows and then loses its session should show the rows and retire the session."
  (let* ((params '(:driver sqlserver :host "localhost" :database "master"))
         (conn1 (make-clutch-test-conn :backend 'sqlserver :commit-mode 'auto :params params))
         (conn2 (make-clutch-test-conn :backend 'sqlserver :commit-mode 'auto :params params))
         (conn3 (make-clutch-test-conn :backend 'sqlserver :commit-mode 'auto :params params))
         (next-conns (list conn2 conn3))
         (queried-conns nil)
         (auto-commit-conns nil)
         (result-buf nil)
         (console-buf (generate-new-buffer "*clutch-test-console-retire*")))
    (unwind-protect
        (with-current-buffer console-buf
          (sql-mode)
          (setq-local clutch--query-buffer-local-p t
                      clutch-connection conn1
                      clutch--connection-params params
                      clutch--conn-sql-product 'ms)
          (clutch--refresh-connection-render-state)
          (should (plist-get clutch--connection-render-state :connected-p))
          (cl-letf (((symbol-function 'clutch-db-query-async)
                     (lambda (c sql cb)
                       (push (cons c sql) queried-conns)
                       (cond
                        ((eq c conn1)
                         ;; Simulate SQL Server returning 17 then closing the session.
                         (setf (clutch-test-conn-live c) nil)
                         (funcall cb (make-clutch-db-result
                                      :connection c :columns '((:name "n")) :rows '((17)))
                                  nil))
                        ((eq c conn2)
                         (setf (clutch-test-conn-live c) nil)
                         (funcall cb (make-clutch-db-result
                                      :connection c :columns '((:name "n")) :rows '((18)))
                                  nil))
                        (t
                         (funcall cb (make-clutch-db-result
                                      :connection c :columns '((:name "n")) :rows '((99)))
                                  nil)))
                       t))
                    ((symbol-function 'clutch-db-set-auto-commit)
                     (lambda (c enabled)
                       (push (cons c enabled) auto-commit-conns)
                       (setf (clutch-test-conn-commit-mode c) (if enabled 'auto 'manual))))
                    ((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_c sql &rest _) sql))
                    ((symbol-function 'clutch--try-reconnect)
                     (lambda ()
                       (let ((fresh (pop next-conns)))
                         (setq clutch-connection fresh)
                         fresh)))
                    ((symbol-function 'clutch-result--show-buffer)
                     (lambda (buf) (setq result-buf buf))))
            ;; Query 1 returns 17 and closes conn1; console immediately reflects disconnected.
            (clutch--execute "EXEC dbo.return_17_and_close")
            (ert-run-idle-timers)
            (should (buffer-live-p result-buf))
            (should (equal (buffer-local-value 'clutch--result-rows result-buf) '((17))))
            (should-not (clutch--connection-alive-p conn1))
            (should-not (plist-get clutch--connection-render-state :connected-p))
            ;; C-c C-a reconnects to conn2 instead of sending set-auto-commit to dead conn1.
            (clutch-toggle-auto-commit)
            (should (eq clutch-connection conn2))
            (should (equal auto-commit-conns (list (cons conn2 nil))))
            ;; Query 2 returns 18 and closes conn2; next SELECT 99 reconnects to conn3
            ;; directly without ever sending SQL to dead conn2.
            (clutch--execute "EXEC dbo.return_18_and_close")
            (ert-run-idle-timers)
            (should-not (clutch--connection-alive-p conn2))
            (setq queried-conns nil)
            (clutch--execute "SELECT 99")
            (ert-run-idle-timers)
            (should (equal queried-conns (list (cons conn3 "SELECT 99"))))
            (should (equal (buffer-local-value 'clutch--result-rows result-buf) '((99))))))
      (when (buffer-live-p result-buf) (kill-buffer result-buf))
      (when (buffer-live-p console-buf) (kill-buffer console-buf)))))

(ert-deftest clutch-test-repl-dml-on-retired-connection-updates-open-result-buffer ()
  "A REPL DML that closes its session should print rows and mark open result buffers disconnected."
  (let* ((params '(:driver sqlserver :host "localhost" :database "master"))
         (conn (make-clutch-test-conn :backend 'sqlserver :commit-mode 'auto :params params))
         (result-buf nil)
         (repl-buf (generate-new-buffer "*clutch-test-repl-retire*")))
    (unwind-protect
        (with-current-buffer repl-buf
          (clutch-repl-mode)
          (setq-local clutch-connection conn
                      clutch--connection-params params
                      clutch--conn-sql-product 'ms)
          (clutch--refresh-connection-render-state)
          (cl-letf (((symbol-function 'clutch-db-query-async)
                     (lambda (c sql cb)
                       (if (string-prefix-p "SELECT" sql)
                           (funcall cb (make-clutch-db-result
                                        :connection c :columns '((:name "n")) :rows '((1)))
                                    nil)
                         ;; Simulate DML returning Affected rows: 1 then closing the session.
                         (setf (clutch-test-conn-live c) nil)
                         (funcall cb (make-clutch-db-result
                                      :connection c :affected-rows 1)
                                  nil))
                       t))
                    ((symbol-function 'clutch-db-build-paged-sql)
                     (lambda (_c sql &rest _) sql))
                    ((symbol-function 'clutch-result--show-buffer)
                     (lambda (buf) (setq result-buf buf))))
            ;; Open a result buffer from the REPL while connected.
            (clutch-repl--execute-and-print "SELECT 1 AS n")
            (ert-run-idle-timers)
            (should (buffer-live-p result-buf))
            (should (plist-get (buffer-local-value 'clutch--connection-render-state result-buf)
                               :connected-p))
            (with-current-buffer result-buf
              (should-not (string-match-p
                           "DISCONNECTED"
                           (substring-no-properties (clutch--footer-mode-line-display)))))
            ;; Run DML that returns Affected rows: 1 and retires conn.
            (clutch-repl--execute-and-print "INSERT INTO t VALUES (1)")
            (ert-run-idle-timers)
            (should (string-match-p "Affected rows: 1" (buffer-string)))
            (should-not (clutch--connection-alive-p conn))
            (should-not (plist-get clutch--connection-render-state :connected-p))
            (should-not (plist-get (buffer-local-value 'clutch--connection-render-state result-buf)
                                   :connected-p))
            (with-current-buffer result-buf
              (should (string-match-p
                       "DISCONNECTED"
                       (substring-no-properties (clutch--footer-mode-line-display)))))))
      (when (buffer-live-p result-buf) (kill-buffer result-buf))
      (when (buffer-live-p repl-buf) (kill-buffer repl-buf)))))

(ert-deftest clutch-test-confirm-query-execution-honors-buffer-sql-dialect ()
  "Destructive query confirmation must honor MySQL, PostgreSQL, and Oracle dialects."
  (with-temp-buffer
    (clutch-mode)
    (dolist (case (list
                   (list "mysql-hash-drop" (clutch-db-sql-dialect 'mysql)
                         "# cleanup\nDROP TABLE users" 'yes-or-no)
                   (list "mysql-hash-delete-where" (clutch-db-sql-dialect 'mysql)
                         "# cleanup\nDELETE FROM users WHERE id = 1" 'yes-or-no)
                   (list "pg-dollar-cte-delete" (clutch-db-sql-dialect 'postgres)
                         "WITH c AS (SELECT $$don't$$ AS s) DELETE FROM users WHERE id = 1"
                         'yes-or-no)
                   (list "oracle-q-cte-delete" (clutch-db-sql-dialect 'oracle)
                         "WITH c AS (SELECT q'[don't]' AS s FROM dual) DELETE FROM users WHERE id = 1"
                         'yes-or-no)
                   (list "oracle-q-select-not-destructive" (clutch-db-sql-dialect 'oracle)
                         "WITH c AS (SELECT q'[don't) DELETE FROM users]' AS s FROM dual) SELECT * FROM c"
                         nil)))
      (pcase-let ((`(,label ,dialect ,sql ,expected) case))
        (ert-info ((format "case: %s" label))
          (let (prompted)
            (cl-letf (((symbol-function 'clutch--buffer-sql-dialect) (lambda () dialect))
                      ((symbol-function 'yes-or-no-p) (lambda (_) (setq prompted 'yes-or-no) t))
                      ((symbol-function 'read-string) (lambda (&rest _) (setq prompted 'typed) "YES")))
              (clutch--confirm-query-execution sql))
            (should (eq prompted expected))))))))

(ert-deftest clutch-test-row-identity-executable-comments-follow-dialect ()
  "MySQL executable comments keep raw SQL; non-MySQL dialects stay editable."
  (let ((leading-sql "/*! SELECT name FROM archive UNION ALL */ SELECT name FROM /* inventory */ items LIMIT 10")
        (sqlite-sql "SELECT name FROM items WHERE active = 1 /*! note */"))
    (cl-letf (((symbol-function 'clutch-db-row-identity-candidates)
               (lambda (&rest _)
                 (list (list :kind 'primary-key :name "PRIMARY" :columns '("id")))))
              ((symbol-function 'clutch-db-escape-identifier)
               (lambda (_conn name) (format "\"%s\"" name))))
      (cl-letf (((symbol-function 'clutch-db-connection-sql-dialect)
                 (lambda (_) (clutch-db-sql-dialect 'mysql))))
        (let ((prep (clutch--prepare-row-identity-query 'mysql-conn leading-sql)))
          (should-not (plist-get prep :augmented))
          (should (equal (plist-get prep :sql) leading-sql))))
      (cl-letf (((symbol-function 'clutch-db-connection-sql-dialect)
                 (lambda (_) (clutch-db-sql-dialect 'sqlite))))
        (let ((prep (clutch--prepare-row-identity-query 'sqlite-conn sqlite-sql)))
          (should (plist-get prep :augmented)))))))

(provide 'clutch-test-query)

;;; clutch-test-query.el ends here
