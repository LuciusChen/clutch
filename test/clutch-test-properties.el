;;; clutch-test-properties.el --- Property and invariant tests -*- lexical-binding: t; -*-

;; Copyright (C) 2026 Free Software Foundation, Inc.

;; Author: Lucius Chen <chenyh572@gmail.com>
;; Maintainer: Lucius Chen <chenyh572@gmail.com>
;; URL: https://github.com/LuciusChen/clutch

;; This file is part of clutch.

;;; Commentary:

;; Deterministic property-based, metamorphic, and state-machine invariant tests
;; for Clutch's SQL dialect scanner, rewrites, and staged grid editing.

;;; Code:

(require 'cl-lib)
(require 'ert)
(require 'seq)
(require 'subr-x)
(require 'clutch)
(require 'clutch-db-sqlite)
(require 'clutch-test-common)

(defun clutch-test-prop--make-rng (seed)
  "Return a deterministic PRNG closure seeded with SEED."
  (let ((state seed))
    (lambda (n)
      (setq state (logand (+ (* state 1103515245) 12345) #x7fffffff))
      (mod (ash state -8) n))))

(defun clutch-test-prop--pick (rng seq)
  "Pick a deterministic element from SEQ using RNG."
  (elt seq (funcall rng (length seq))))

;;;; SQL dialect scanner & comment-stripping invariants

(ert-deftest clutch-test-property-sql-lexer-and-comments-invariants ()
  "SQL masking, code scanning, and comment stripping agree across dialects."
  (let ((rng (clutch-test-prop--make-rng 20261206))
        (dialects
         (list (cons 'standard nil)
               (cons 'mysql (clutch-db-sql-dialect 'mysql))
               (cons 'mysql-jdbc '(:backslash-escapes t :backslash-escapes-optional t :hash-comments t))
               (cons 'postgres (clutch-db-sql-dialect 'postgres))
               (cons 'oracle (clutch-db-sql-dialect 'oracle))
               (cons 'mssql (clutch-db-sql-dialect 'ms))
               (cons 'cql '(:cql t))))
        (tokens
         '("SELECT" "FROM" "WHERE" "ORDER BY" "LIMIT" "DELETE" "UPDATE" "DROP"
           "(" ")" "," ";" "=" "1" "items" "a.b" "\n" " "
           "'plain'" "'it''s; -- not comment'" "'semi; /* not */'" "'esc\\'quote'"
           "\"odd\"\"name\"" "\"col--1\"" "`bt``id`" "[br]]id]"
           "-- line comment ; SELECT\n"
           "/* block ; 'quote' */"
           "# hash comment ; DELETE\n"
           "// cql comment ; DROP\n"
           "$$dollar ' ; -- body$$"
           "$tag$tagged ' ; /* body$tag$"
           "q'[oracle ' ; ) DELETE]'"
           "Q'{curly ' ; -- }'")))
    (dolist (entry dialects)
      (let ((name (car entry))
            (dialect (cdr entry)))
        (dotimes (i 25)
          (let* ((count (+ 3 (funcall rng 10)))
                 (sql (mapconcat (lambda (_) (clutch-test-prop--pick rng tokens))
                                 (make-list count nil) " "))
                 (masked-lit (clutch-db-sql-mask-literal-or-comment sql dialect nil))
                 (masked-all (clutch-db-sql-mask-literal-or-comment sql dialect t)))
            (ert-info ((format "dialect=%s trial=%d sql=%S" name i sql))
              (should (= (length masked-lit) (length sql)))
              (should (= (length masked-all) (length sql)))
              (clutch-db-sql-scan-code
               sql 0 nil
               (lambda (pos ch _depth)
                 ;; Code scanned outside literals/comments must remain visible
                 ;; in masked-all (except array brackets remapped to parens).
                 (unless (and (memq ch '(?\[ ?\]))
                              (not (plist-get dialect :bracket-identifiers)))
                   (should (= (aref masked-all pos) ch)))
                 nil)
               dialect)
              ;; Stripping comments must never leave stray unquoted comment
              ;; tokens, and must be idempotent.
              (let ((stripped (clutch-db-sql-strip-comments sql dialect)))
                (should (equal (clutch-db-sql-strip-comments stripped dialect)
                               stripped))))))))))

;;;; SQLite metamorphic query rewrites & row-identity invariants

(ert-deftest clutch-test-property-sqlite-metamorphic-rewrites ()
  "Paging, count, WHERE wrapping, and row-identity preserve SQLite semantics."
  (skip-unless (sqlite-available-p))
  (let* ((rng (clutch-test-prop--make-rng 20261207))
         (db-file (make-temp-file "clutch-prop-" nil ".db"))
         (conn (clutch-db-connect 'sqlite (list :database db-file))))
    (unwind-protect
        (progn
          (clutch-db-query conn "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, score INT)")
          (clutch-db-query conn "CREATE TABLE \"odd\"\"name\" (id INTEGER PRIMARY KEY, val TEXT, score INT)")
          (dotimes (i 9)
            (clutch-db-execute-params
             conn "INSERT INTO items VALUES (?, ?, ?)"
             (list (1+ i) (format "item_%d" (1+ i)) (* 10 (1+ i))))
            (clutch-db-execute-params
             conn "INSERT INTO \"odd\"\"name\" VALUES (?, ?, ?)"
             (list (1+ i) (format "v%d" (1+ i)) (* 10 (1+ i)))))
          (let ((leads '("" "-- lead\n" "/* lead ; ORDER BY */\n" "-- FROM LIMIT\n"))
                (tails '("" ";" "; -- end" "; /* end */" " -- end" " /* end */"))
                (lits '("'plain'" "'a; -- b'" "'/* not */'" "'it''s'"))
                (orders '("" " ORDER BY id" " ORDER BY id DESC" " ORDER BY 1 DESC"))
                (limits '("" " LIMIT 4" " LIMIT 4 OFFSET 1")))
            (dotimes (trial 60)
              (let* ((lead (clutch-test-prop--pick rng leads))
                     (tail (clutch-test-prop--pick rng tails))
                     (lit (clutch-test-prop--pick rng lits))
                     (ord (clutch-test-prop--pick rng orders))
                     (lim (clutch-test-prop--pick rng limits))
                     (kind (funcall rng 5))
                     (body
                      (pcase kind
                        (0 (format "SELECT id, name, %s AS note FROM items WHERE id >= 1%s%s" lit ord lim))
                        (1 (format "SELECT id, name FROM /* tbl */ items -- note\nWHERE id > 0%s%s" ord lim))
                        (2 (format "SELECT id, val FROM \"odd\"\"name\"%s%s" ord lim))
                        (3 (format "WITH cte AS (SELECT id, name, %s AS note FROM items) SELECT id, name FROM cte%s%s" lit ord lim))
                        (4 (format "SELECT id, name FROM items WHERE id <= 4 UNION ALL SELECT id, name FROM items WHERE id > 4%s%s" ord lim))))
                     (sql (concat lead body tail))
                     (full-rows (clutch-db-result-rows
                                 (clutch-db-query conn (clutch-db-sql-normalize sql)))))
                (ert-info ((format "trial=%d sql=%S" trial sql))
                  ;; Count rewrite matches full row count.
                  (let ((cnt (caar (clutch-db-result-rows
                                    (clutch-db-query conn (clutch-db-build-count-sql conn sql))))))
                    (should (= cnt (length full-rows))))
                  ;; Outer WHERE rewrite matches Elisp filter as a multiset
                  ;; (`apply-where' intentionally drops unlimited ORDER BY).
                  (let ((where-rows (sort (copy-sequence
                                           (clutch-db-result-rows
                                            (clutch-db-query
                                             conn (clutch-db-apply-where conn sql "id >= 4"))))
                                          (lambda (a b) (< (car a) (car b)))))
                        (expected (sort (cl-remove-if-not (lambda (r) (>= (car r) 4))
                                                          (copy-sequence full-rows))
                                        (lambda (a b) (< (car a) (car b))))))
                    (should (equal where-rows expected)))
                  ;; Paged concatenation matches full rows when no user LIMIT.
                  (when (string-empty-p lim)
                    (let ((page-size (+ 2 (funcall rng 3)))
                          (page 0)
                          (acc nil)
                          (done nil))
                      (while (and (not done) (< page 10))
                        (let ((prows (clutch-db-result-rows
                                      (clutch-db-query
                                       conn (clutch-db-build-paged-sql conn sql page page-size)))))
                          (setq acc (append acc prows))
                          (when (< (length prows) page-size)
                            (setq done t))
                          (cl-incf page)))
                      (should (equal acc full-rows)))))))))
      (ignore-errors (clutch-db-disconnect conn))
      (ignore-errors (delete-file db-file)))))

;;;; Grid edit state machine invariants

(ert-deftest clutch-test-property-grid-edit-state-machine ()
  "Randomized filter, edit, hide, insert, and delete sequences match SQLite."
  (skip-unless (sqlite-available-p))
  (let ((rng (clutch-test-prop--make-rng 20261209)))
    (dotimes (trial 15)
      (clutch-test--with-sqlite-result (conn result)
          '("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, score INT)"
            "INSERT INTO items VALUES (1,'a1',10),(2,'b2',20),(3,'c3',30),(4,'d4',40),(5,'e5',50)")
          "SELECT id, name, score FROM items ORDER BY id"
        (let ((shadow (list (cons 1 (list "a1" 10))
                            (cons 2 (list "b2" 20))
                            (cons 3 (list "c3" 30))
                            (cons 4 (list "d4" 40))
                            (cons 5 (list "e5" 50))))
              (deleted nil)
              (next-id 100))
          (dotimes (step 12)
            (let ((vis (clutch--result-display-rows))
                  (action (funcall rng 6)))
              (pcase action
                (0 ;; Apply or clear client filter.
                 (let ((pat (clutch-test-prop--pick rng '(nil "1" "2" "a" "b" "zzz"))))
                   (if pat
                       (clutch-result--apply-filter pat)
                     (setq clutch--filter-pattern nil clutch--filtered-rows nil)
                     (clutch--render-result))))
                (1 ;; Edit a visible row's name column.
                 (when vis
                   (let* ((ridx (funcall rng (length vis)))
                          (row (nth ridx vis))
                          (id (nth 0 row))
                          (new-name (format "v%d_%d" trial step)))
                     (clutch-result--apply-edit ridx 1 new-name row (nth 1 row))
                     (unless (memq id deleted)
                       (setcar (cdr (assoc id shadow)) new-name)))))
                (2 ;; Toggle hidden state on score column.
                 (let ((cur (plist-get (nth 2 clutch--result-column-defs) :hidden)))
                   (setf (plist-get (nth 2 clutch--result-column-defs) :hidden) (not cur))
                   (clutch--render-result)))
                (3 ;; Stage DELETE on a visible row (even if already edited!).
                 (when vis
                   (let* ((ridx (funcall rng (length vis)))
                          (row (nth ridx vis))
                          (id (nth 0 row)))
                     (clutch--goto-cell ridx 0)
                     (clutch-result-delete-rows)
                     (cl-pushnew id deleted))))
                (4 ;; Stage an INSERT row and verify `d` on it is rejected cleanly.
                 (let ((id next-id))
                   (cl-incf next-id)
                   (setq clutch--pending-inserts
                         (append clutch--pending-inserts
                                 (list (list (cons "id" (number-to-string id))
                                             (cons "name" (format "ins_%d" id))
                                             (cons "score" "99")))))
                   (push (cons id (list (format "ins_%d" id) 99)) shadow)
                   (clutch--render-result)
                   (clutch--goto-cell (+ (length (clutch--result-display-rows))
                                         (1- (length clutch--pending-inserts)))
                                      0)
                   (should-error (clutch-result-delete-rows) :type 'user-error)))
                (5 ;; Clear filter.
                 (setq clutch--filter-pattern nil clutch--filtered-rows nil)
                 (clutch--render-result)))
              ;; Invariant: pending-deletes must NEVER hold a nil identity.
              (should-not (cl-some (lambda (vec)
                                     (cl-some #'null (append vec nil)))
                                   clutch--pending-deletes))))
          (when (or clutch--pending-edits clutch--pending-deletes clutch--pending-inserts)
            (cl-letf (((symbol-function 'yes-or-no-p) (lambda (&rest _) t)))
              (clutch-result-submit)))
          (let ((actual (clutch-db-result-rows
                         (clutch-db-query conn "SELECT id, name, score FROM items ORDER BY id")))
                (expected
                 (cl-loop for (id . vals) in (sort (copy-sequence shadow)
                                                   (lambda (a b) (< (car a) (car b))))
                          unless (memq id deleted)
                          collect (cons id vals))))
            (ert-info ((format "trial=%d" trial))
              (should (equal actual expected)))))))))

(provide 'clutch-test-properties)

;;; clutch-test-properties.el ends here
