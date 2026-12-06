;;; clutch-test-sql.el --- SQL intelligence ERT tests for clutch -*- lexical-binding: t; -*-

;;; Commentary:

;; SQL parsing, rewrite, completion, eldoc, and xref tests for clutch.

;;; Code:

(eval-and-compile
  (require 'clutch-test-common)
  (require 'clutch-db-sqlite))

;;;; SQL test helpers

(defmacro clutch-test-sql--with-xref-buffer (spec &rest body)
  "Run BODY in a temporary clutch SQL buffer for xref tests.
SPEC is a plist with :sql, :pre-needle, :needle, and :offset.
:cached warms the schema and table-analysis caches.  :connection-alive
controls liveness and defaults to t."
  (declare (indent 1) (debug (sexp body)))
  (let ((data (make-symbol "spec")))
    `(clutch-test--with-isolated-metadata-caches
       (let ((,data ,spec))
         (with-temp-buffer
           (clutch-mode)
           (setq-local clutch-connection
                       (make-clutch-test-conn
                        :live (if (plist-member ,data :connection-alive)
                                  (plist-get ,data :connection-alive)
                                t)))
           (insert (plist-get ,data :sql))
           (goto-char (point-min))
           (when-let* ((pre-needle (plist-get ,data :pre-needle)))
             (search-forward pre-needle))
           (search-forward (plist-get ,data :needle))
           (goto-char (+ (match-beginning 0) (or (plist-get ,data :offset) 0)))
           (when (plist-get ,data :cached)
             (let ((schema (make-hash-table :test 'equal)))
               (setq-local clutch--tables-in-query-cache
                           (clutch--compute-tables-in-query-cache schema))
               (dolist (table (plist-get clutch--tables-in-query-cache
                                        :statement-tables))
                 (puthash table nil schema))
               (puthash clutch-connection schema clutch--schema-cache)))
           ,@body)))))

(defun clutch-test-sql--xref-definition-position (identifier)
  "Return the first xref definition buffer position for IDENTIFIER."
  (let* ((defs (xref-backend-definitions 'clutch identifier))
         (loc (xref-item-location (car defs))))
    (xref-buffer-location-position loc)))

(ert-deftest clutch-test-cross-schema-completion-keeps-sources-separate ()
  "Qualified completion loads only its schema and keeps same-name tables apart."
  (clutch-test--with-isolated-metadata-caches
   (with-temp-buffer
     (clutch-mode)
     (setq-local clutch-connection (make-clutch-test-conn))
     (let (requests callback)
       (cl-letf (((symbol-function 'clutch-db-schema-tables-async)
                  (lambda (_conn schema success &optional _error)
                    (push schema requests)
                    (setq callback success)
                    t)))
         (insert "SELECT * FROM side.")
         (should-not (clutch-completion-at-point))
         (should-not (clutch-completion-at-point))
         (should (equal requests '("side")))
         (funcall callback '("people"))
         (let ((capf (clutch-completion-at-point)))
           (should (equal (all-completions "" (nth 2 capf)) '("people"))))
         (erase-buffer)
         (insert "SELECT * FROM catalog.side.")
         (should-not (clutch-completion-at-point))
         (should (equal requests '("side")))
         (clutch--set-table-metadata
          clutch-connection '(nil "side" "people") :columns
          '("side_value"))
         (clutch--set-table-metadata
          clutch-connection '(nil "other" "people") :columns
          '("other_value"))
         (dolist (case '(("SELECT p. FROM side.people p" "side_value")
                         ("SELECT p. FROM other.people p" "other_value")
                         ("SELECT side.people. FROM side.people" "side_value")
                         ("SELECT side.people. FROM other.people o JOIN side.people s ON 1=1" "side_value")
                         ("SELECT people. FROM side.people s JOIN other.people o ON 1=1")))
           (erase-buffer)
           (insert (car case))
           (goto-char (point-min))
           (search-forward ". ")
           (backward-char)
           (let ((capf (clutch-completion-at-point)))
             (should (equal (all-completions "" (nth 2 capf))
                            (cdr case))))))))))

(ert-deftest clutch-test-completion-comma-and-derived-sources ()
  "Completion follows FROM lists and the output projection of derived tables."
  (clutch-test--with-isolated-metadata-caches
   (with-temp-buffer
     (clutch-mode)
     (setq-local clutch-connection (make-clutch-test-conn :backend 'oracle))
     (clutch--set-table-metadata
      clutch-connection '(nil "side" "people") :columns '("id" "name"))
     (clutch--set-table-metadata
      clutch-connection '(nil "side" "archive")
      :columns '("other_id" "other_name"))
     (cl-letf (((symbol-function 'clutch-db-schema-tables-async)
                (lambda (_conn namespace success &optional _error)
                  (should (equal namespace "side"))
                  (funcall success '("people")) t)))
       (dolist (case
                '(("SELECT * FROM main.people a, side.|" "people")
                  ("SELECT b.| FROM main.people a, side.people b" "id" "name")
                  ("SELECT id, | FROM side.people u" "id" "name")
                  ("SELECT b.| FROM (/* recent */ SELECT id FROM side.people) b" "id")
                  ("SELECT b.| FROM (SELECT 1 AS id LIMIT 1) b" "id")
                  ("SELECT b.| FROM (SELECT 1 AS id ORDER BY id) b" "id")
                  ("SELECT b.| FROM (SELECT ALL * FROM side.people) b" "id" "name")
                  ("SELECT b.| FROM (SELECT ALL p.* FROM side.people p) b" "id" "name")
                  ("SELECT b.| FROM (SELECT * FROM side.people EXCEPT SELECT * FROM side.archive) b" "id" "name")
                  ("SELECT * FROM (SELECT id AS first FROM side.people) b EXCEPT SELECT b.| FROM (SELECT name AS second FROM side.people) b" "second")
                  ("SELECT b.| FROM (SELECT * FROM side.people INTERSECT SELECT * FROM side.archive) b" "id" "name")
                  ("SELECT b.| FROM (SELECT * FROM side.people MINUS SELECT * FROM side.archive) b" "id" "name")
                  ("SELECT b.| FROM main.people a JOIN (SELECT * FROM side.people) b ON a.id=b.id" "id" "name")
                  ("SELECT * FROM main.people a JOIN (SELECT * FROM side.people) b ON a.id=b.|" "id" "name")
                  ("SELECT b.| FROM (SELECT id, name AS label FROM side.people) b" "id" "label")
                  ("SELECT b.| FROM (SELECT UPPER(name) AS label, 1 AS n FROM side.people) b" "label" "n")
                  ("SELECT b.| FROM (SELECT p.id, p.name label FROM side.people p) b" "id" "label")
                  ("SELECT b.| FROM (SELECT p.* FROM side.people p) b" "id" "name")
                  ("SELECT b.| FROM (SELECT q.* FROM (SELECT id AS key FROM side.people) q) b" "key")
                  ("SELECT b.| FROM (SELECT 'text' AS label FROM side.people) b" "label")
                  ("SELECT b.| FROM (SELECT id -- AS fake\n FROM side.people) b" "id")
                  ("SELECT b.| FROM (SELECT id + name FROM side.people) b")
                  ("SELECT b.| FROM (SELECT 1 FROM side.people) b")
                  ("SELECT \"b\".| FROM (SELECT id FROM side.people) b" "id")
                  ("SELECT b.| FROM (SELECT \"U\".* FROM side.people u JOIN side.archive \"U\" ON 1 = 1) b" "other_id" "other_name")
                  ("SELECT b.| FROM (SELECT id AS \"a.b\" FROM side.people) b" "a.b")
                  ("SELECT b.| FROM (SELECT id AS \"odd\"\"name\" FROM side.people) b" "odd\"name")
                  ("SELECT b.| FROM (SELECT id AS `odd``name` FROM side.people) b" "odd`name")
                  ("SELECT b.| FROM (SELECT id AS first FROM side.people UNION ALL SELECT name AS second FROM side.people) b" "first")
                  ("SELECT * FROM (SELECT id AS first FROM side.people) b UNION ALL SELECT b.| FROM (SELECT name AS second FROM side.people) b" "second")
                  ("SELECT * FROM (SELECT b.| FROM (SELECT id AS nested FROM side.people) b) b" "nested")
                  ("SELECT b.| FROM (SELECT id, name FROM side.people) b(k, v)")
                  ("SELECT b.| FROM (SELECT count(*) FROM side.people) b")
                  ("SELECT * FROM main.people WHERE name IN ('a', side.|)")
                  ("SELECT COALESCE(1, side.|) FROM main.people")))
         (ert-info ((car case))
           (erase-buffer)
           (insert (car case))
           (goto-char (point-min))
           (search-forward "|")
           (delete-char -1)
           (clutch-completion-at-point)
           (let ((capf (clutch-completion-at-point)))
             (should (equal (and capf (all-completions "" (nth 2 capf)))
                            (cdr case))))))))))

(ert-deftest clutch-test-qualified-completion-and-eldoc-sqlite ()
  "Local and attached SQLite sources retain completion and column help."
  (skip-unless (sqlite-available-p))
  (clutch-test--with-isolated-metadata-caches
   (let ((conn (clutch-db-sqlite-connect '(:database ":memory:"))))
     (unwind-protect
         (with-temp-buffer
           (clutch-mode)
           (setq-local clutch-connection conn)
           (clutch-db-query conn "CREATE TABLE people (name TEXT)")
           (clutch-db-query conn "CREATE TABLE metrics (id INTEGER, minus INTEGER)")
           (clutch-db-query conn "ATTACH ':memory:' AS other")
           (clutch-db-query conn "CREATE TABLE other.people (other_name TEXT)")
           (clutch-db-query conn "CREATE TABLE other.\"two words\" (spaced TEXT)")
           (let ((schema (make-hash-table :test 'equal)))
             (puthash "people" '("name") schema)
             (puthash "metrics" '("id" "minus") schema)
             (puthash conn schema clutch--schema-cache)
             (dolist (case '(("SELECT p. FROM main.people |p" "name")
                             ("SELECT p. FROM other.people |p" "other_name")
                             ("UPDATE OR IGNORE other.people AS |p SET other_name = p. " "other_name")
                             ("SELECT p. FROM other.\"two words\" AS |p" "spaced")
                             ("SELECT p. FROM (other.people AS |p)" "other_name")
                             ("SELECT p. FROM (other.people) AS |p" "other_name")
                             ("SELECT p. FROM ((other.people AS |p))" "other_name")
                             ("SELECT p. FROM ((other.people)) AS |p" "other_name")
                             ("SELECT p. FROM ((other.people AS inner_p) AS |p)" "other_name")
                             ("SELECT d. FROM (SELECT minus FROM metrics) |d" "minus")
                             ("SELECT minus. FROM metrics |minus" "id" "minus")
                             ;; SQLite ignores case, quoted or not.
                             ("SELECT \"P\". FROM main.people |p" "name")
                             ("SELECT id FROM metrics |p WHERE minus = 1 AND p. " "id" "minus")))
               (ert-info ((car case))
                 (erase-buffer)
                 (insert (car case))
                 (goto-char (point-min))
                 (search-forward "|")
                 (delete-char -1)
                 (let ((definition (point)))
                   (goto-char (point-min))
                   (search-forward ". ")
                   (backward-char)
                   (let ((capf (clutch-completion-at-point)))
                     (should (equal (cdr case) (all-completions "" (nth 2 capf)))))
                   (backward-word)
                   (should (= definition (clutch-test-sql--xref-definition-position
                                          (xref-backend-identifier-at-point 'clutch)))))))
             (erase-buffer)
             (insert "SELECT p.name FROM main.people p")
             (goto-char (point-min))
             (search-forward "name")
             (should (string-match-p "name" (or (clutch--eldoc-function) "")))))
       (clutch-db-disconnect conn)))))

(ert-deftest clutch-test-quoted-table-qualifiers-retain-column-completion ()
  "Quoted direct qualifiers resolve bare and schema-qualified sources."
  (clutch-test--with-isolated-metadata-caches
   (with-temp-buffer
     (clutch-mode)
     (setq-local clutch-connection (make-clutch-test-conn))
     (let ((schema (make-hash-table :test 'equal)))
       (puthash "people" '("name") schema)
       (puthash clutch-connection schema clutch--schema-cache)
       (clutch--set-table-metadata
        clutch-connection '(nil "side" "people") :columns '("name"))
       (dolist (sql '("SELECT \"people\". FROM people"
                      "SELECT `people`. FROM people"
                      "SELECT \"side\".\"people\". FROM side.people"))
         (ert-info ((format "%s" sql))
           (erase-buffer)
           (insert sql)
           (goto-char (point-min))
           (search-forward ". ")
           (backward-char)
           (let ((capf (clutch-completion-at-point)))
             (should (member "name" (all-completions "" (nth 2 capf)))))))))))

(ert-deftest clutch-test-qualified-eldoc-uses-scoped-column-cache ()
  "Column help consumes the same scoped cache as qualified completion."
  (clutch-test--with-isolated-metadata-caches
   (with-temp-buffer
     (clutch-mode)
     (setq-local clutch-connection (make-clutch-test-conn))
     (puthash clutch-connection (make-hash-table :test 'equal) clutch--schema-cache)
     (clutch--set-table-metadata
      clutch-connection '(nil "side" "people") :columns '("name"))
     (clutch--set-table-metadata
      clutch-connection '(nil "side" "people") :column-details
      '((:name "name" :type "TEXT")))
     (insert "SELECT p.name FROM side.people p")
     (goto-char (point-min))
     (search-forward "name")
     (let ((help (clutch--eldoc-function)))
       (should (string-match-p "side.people.name" (or help "")))
       (should (string-match-p "TEXT" help)))
     (clutch--set-table-metadata
      clutch-connection "people" :column-details
      '((:name "name" :type "CURRENT_TYPE")))
     (setq-local clutch--connection-render-state '(:namespace "side"))
     (cl-letf (((symbol-function 'clutch-db-current-schema)
                (lambda (_conn) (error "Unexpected namespace query"))))
       (should (string-match-p "CURRENT_TYPE" (clutch--eldoc-function)))
       (clutch--set-table-metadata
        clutch-connection '(nil "side" "people") :columns nil)
       (puthash "people" '("name") (gethash clutch-connection clutch--schema-cache))
       (erase-buffer)
       (insert "SELECT p. FROM side.people p")
       (goto-char (point-min))
       (search-forward "p.")
       (let ((capf (clutch-completion-at-point)))
         (should (equal '("name") (all-completions "" (nth 2 capf)))))))))

(ert-deftest clutch-test-scoped-completion-dispatch-failure-settles ()
  "Dead connections do not dispatch; synchronous failures leave failed status."
  (clutch-test--with-isolated-metadata-caches
   (let ((conn (make-clutch-test-conn :live nil)) (calls 0))
     (cl-letf (((symbol-function 'clutch-db-schema-tables-async)
                (lambda (&rest _) (cl-incf calls) (error "Dispatch failed"))))
       (should-not (clutch--completion-schema-tables conn "side"))
       (should (= calls 0))
       (setf (clutch-test-conn-live conn) t)
       (should-not (clutch--completion-schema-tables conn "side"))
       (should (= calls 1))
       (should (eq (plist-get (clutch--metadata-status
                              conn '(nil "side" nil) :tables-status) :state)
                   'failed))))))

;;;; SQL parsing — query classification

(ert-deftest clutch-test-query-classification-contract ()
  "SQL query classifiers should distinguish result, schema, and destructive SQL."
  (dolist (case '((schema-affecting
                   clutch-db-sql-schema-affecting-p
                   ("CREATE TABLE t (id INT)"
                    "alter table t add column x int"
                    "DROP VIEW v")
                   ("DELETE FROM t" "SELECT * FROM t"))
                  (destructive
                   clutch-db-sql-destructive-p
                   ("DROP TABLE users"
                    "TRUNCATE users"
                    "DELETE FROM users"
                    "delete from users where id=1"
                    "-- cleanup\nDROP TABLE users"
                    "WITH old AS (SELECT 1) DELETE FROM users WHERE id = 1"
                    "WITH d AS (DELETE FROM users WHERE id = 1 RETURNING id) SELECT * FROM d"
                    "SELECT id FROM OLD TABLE (DELETE FROM users WHERE id = 1)"
                    "ERASE FROM users WHERE id = 1"
                    "WITH \"customer's rows\" AS (DELETE FROM users RETURNING id) SELECT * FROM \"customer's rows\""
                    "WITH \"customer--rows\" AS (DELETE FROM users RETURNING id) SELECT * FROM \"customer--rows\"")
                   ("SELECT * FROM users" "UPDATE users SET name='x'"
                    "WITH x AS (SELECT 1) SELECT * FROM x"
                    "WITH i AS (INSERT INTO users VALUES (1) RETURNING id) SELECT * FROM i"))
                  (modifies-data
                   clutch-db-sql-modifies-data-p
                   ("INSERT INTO users VALUES (1)"
                    "UPDATE users SET name='x'"
                    "WITH x AS (SELECT 1) DELETE FROM users"
                    "WITH i AS (INSERT INTO users VALUES (1) RETURNING id) SELECT * FROM i"
                    "WITH x (id) AS (SELECT 1), u AS /* rows */ (UPDATE users SET name = 'x' RETURNING id) SELECT * FROM u"
                    "SELECT * INTO users_copy FROM users"
                    "SELECT u.* INTO TEMP recent FROM users u JOIN orders o ON o.uid = u.id"
                    "SELECT * FROM FINAL TABLE (INSERT INTO users (name) VALUES ('Ada'))"
                    "select id from new table (update users set name = 'x' where id = 1)"
                    "erase from users where id = 1"
                    "WITH \"customer's rows\" AS (INSERT INTO users VALUES (1) RETURNING id) SELECT * FROM \"customer's rows\"")
                   ("SELECT * FROM users"
                    "SELECT erase FROM users"
                    "WITH x AS (SELECT 1) SELECT * FROM x"
                    "WITH x (delete) AS (SELECT 1) SELECT * FROM x"
                    "SELECT 'INTO' FROM users"
                    "SELECT id INTO @last_id FROM users"
                    "SELECT * FROM users INTO OUTFILE '/tmp/users.csv'"
                    "SELECT 'FINAL TABLE (DELETE FROM users)' FROM users"
                    "CREATE TABLE t (id int)"))
                  (reads-table-history
                   clutch-db-sql-reads-table-history-p
                   ("SELECT * FROM users FOR SYSTEM_TIME ALL"
                    "SELECT * FROM users FOR /* history */ SYSTEM_TIME ALL"
                    "SELECT * FROM users FOR -- history\nSYSTEM_TIME ALL"
                    "SELECT id, name AS \"customer's name\" FROM users FOR SYSTEM_TIME ALL WHERE name = 'OLD'"
                    "select * from users for valid_time as of date '2020-01-01'"
                    "SELECT * FROM users FOR ALL VALID_TIME WHERE id = 1"
                    "SELECT * FROM users FOR BUSINESS_TIME AS OF '2020-01-01'"
                    "WITH c AS (SELECT * FROM users FOR SYSTEM_TIME ALL) SELECT * FROM c"
                    "SETTING DEFAULT VALID_TIME TO ALL SELECT * FROM users"
                    "SELECT * FROM users AS OF TIMESTAMP SYSTIMESTAMP"
                    "SELECT * FROM users VERSIONS BETWEEN SCN MINVALUE AND MAXVALUE")
                   ("SELECT * FROM users"
                    "SELECT * FROM users FOR UPDATE"
                    "SELECT valid_time FROM users"
                    "SELECT * FROM users WHERE note = 'FOR SYSTEM_TIME ALL'"
                    "SELECT * FROM users -- FOR SYSTEM_TIME ALL"
                    "SELECT name AS \"FOR SYSTEM_TIME ALL\" FROM users"))
                  (select
                   clutch-db-sql-select-query-p
                   ("SELECT * FROM users"
                    "select id from users"
                    "  SELECT * FROM t"
                    "WITH cte AS (SELECT 1) SELECT * FROM cte"
                    "WITH RECURSIVE t (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t"
                    "WITH a AS (SELECT 1), b AS NOT MATERIALIZED (SELECT 2) SELECT * FROM a, b"
                    "WITH x AS (SELECT 1 AS id) SELECT id FROM x WINDOW w AS (ORDER BY id)"
                    "-- get users\nSELECT * FROM users"
                    "/* all */\nSELECT * FROM users"
                    "-- a\n-- b\nSELECT 1"
                    "SHOW TABLES"
                    "DESCRIBE users"
                    "EXPLAIN SELECT * FROM t")
                   ("WITH cte AS (SELECT 1) UPDATE users SET active = 1"
                    "WITH deleted AS (DELETE FROM users RETURNING id) DELETE FROM audit"
                    "WITH i AS (INSERT INTO users VALUES (1) RETURNING id) SELECT * FROM i"
                    "WITH d AS MATERIALIZED (DELETE FROM users RETURNING id) SELECT * FROM d"
                    "WITH \"customer's rows\" AS (INSERT INTO users VALUES (1) RETURNING id) SELECT * FROM \"customer's rows\""
                    "SELECT * INTO users_copy FROM users"
                    "WITH x AS (SELECT * FROM users) SELECT * INTO users_copy FROM x"
                    "SELECT id INTO @last_id FROM users"
                    "SELECT * FROM FINAL TABLE (INSERT INTO users (name) VALUES ('Ada'))"
                    "INSERT INTO users VALUES (1)"
                    "UPDATE users SET name='x'"))))
    (pcase-let ((`(,label ,predicate ,matching ,rejected) case))
      (ert-info ((format "classifier: %s" label))
        (dolist (sql matching)
          (should (funcall predicate sql)))
        (dolist (sql rejected)
          (should-not (funcall predicate sql)))))))

(ert-deftest clutch-test-dialect-aware-code-classifiers ()
  "Row-lock, history and limit classifiers should respect dialect rules."
  (let ((pg (clutch-db-sql-dialect 'postgres))
        (mysql (clutch-db-sql-dialect 'mysql))
        (mysql-nbe '(:hash-comments t))
        (mysql-jdbc '(:backslash-escapes t :backslash-escapes-optional t :hash-comments t))
        (oracle (clutch-db-sql-dialect 'oracle)))
    (should-not (clutch-db-sql-locks-rows-p
                 "SELECT id, $$note for update $$ AS note FROM items" pg))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id, $$note$$ AS note FROM items FOR UPDATE" pg))
    (should-not (clutch-db-sql-reads-table-history-p
                 "SELECT id, $$ as of timestamp $$ AS note FROM items" pg))
    (should-not (clutch-db-sql-locks-rows-p
                 "SELECT id FROM items # check for update" mysql))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id FROM items FOR # lock\nUPDATE" mysql))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id FROM items FOR#lock\nUPDATE" mysql))
    (should-not (clutch-db-sql-locks-rows-p
                 "SELECT id, 'don\\'t for update' FROM items" mysql))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id, 'don\\'t' FROM items FOR UPDATE" mysql))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id FROM items WHERE note = 'abc\\' FOR UPDATE" mysql-nbe))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id FROM items WHERE note = 'abc\\' FOR UPDATE" mysql-jdbc))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id, 'don\\'t' FROM items FOR UPDATE" mysql-jdbc))
    (should-not (clutch-db-sql-locks-rows-p
                 "SELECT id, q'[don't for update]' FROM items" oracle))
    (should (clutch-db-sql-locks-rows-p
             "SELECT id, q'[don't]' FROM items FOR UPDATE" oracle))
    (should-not (clutch-db-sql-has-top-level-row-limit-p
                 "SELECT id, 'don\\'t LIMIT 1' FROM items" mysql))
    (should-not (clutch-db-sql-has-top-level-row-limit-p
                 "SELECT id FROM page_probe # LIMIT is intentionally absent\nORDER BY id"
                 mysql))
    (should (clutch-db-sql-has-top-level-row-limit-p
             "SELECT id FROM items WHERE note = 'abc\\' LIMIT 1" mysql-nbe))
    (should-not (clutch-db-sql-has-top-level-row-limit-p
                 "SELECT id, q'[don't LIMIT 1]' FROM items" oracle))
    (should (equal (clutch-db-sql-strip-top-level-order-by
                    "SELECT q'[don't ORDER BY data]' AS txt FROM dual"
                    oracle)
                   "SELECT q'[don't ORDER BY data]' AS txt FROM dual"))
    (should (equal (clutch-db-sql-strip-top-level-order-by
                    "SELECT q'[don't ORDER BY data]' AS txt FROM dual ORDER BY 1"
                    oracle)
                   "SELECT q'[don't ORDER BY data]' AS txt FROM dual"))
    (should (equal (clutch-db-sql-strip-top-level-order-by
                    "SELECT id FROM page_probe # ORDER BY fake\nORDER BY id"
                    mysql)
                   "SELECT id FROM page_probe # ORDER BY fake\n"))
    (should (clutch-db-sql-pageable-query-p
             "# leading comment\nSELECT id FROM page_probe" mysql))
    (should (clutch-db-sql-pageable-query-p
             "SELECT id FROM page_probe # INTO comment\nORDER BY id" mysql))
    (should (clutch-db-sql-pageable-query-p
             "SELECT q'[don't INTO x]' AS txt FROM dual" oracle))
    (should (clutch-db-sql-pageable-query-p
             "WITH c AS (SELECT q'[don't ) DELETE]' AS s FROM dual) SELECT * FROM c"
             oracle))))

(ert-deftest clutch-test-cte-definitions-and-source-chain ()
  "CTE definitions and the chain to their table should follow SQL scoping."
  (let ((sql "WITH c (k, \"V\") AS MATERIALIZED (SELECT id, name FROM t) /* next */, d AS (SELECT * FROM c) SELECT * FROM d"))
    (should (equal (mapcar (lambda (definition)
                             (list (plist-get definition :name)
                                   (plist-get definition :columns)
                                   (substring sql (plist-get definition :start)
                                              (plist-get definition :end))))
                           (clutch-db-sql-cte-definitions sql))
                   '(("c" ("k" "\"V\"") "SELECT id, name FROM t")
                     ("d" nil "SELECT * FROM c")))))
  (should-not (clutch-db-sql-cte-definitions
               "WITH RECURSIVE r (n) AS (SELECT 1) SELECT * FROM r"))
  (should-not (clutch-db-sql-cte-definitions
               "WITH r (n) AS (SELECT 1 FROM dual) SEARCH DEPTH FIRST BY n SET o SELECT * FROM r"))
  (dolist (case
           '(("WITH a AS (SELECT * FROM s.t), b AS (SELECT * FROM a) SELECT * FROM b"
              "s.t" 3)
             ("WITH ids AS (SELECT id FROM t) SELECT * FROM t WHERE id IN (SELECT id FROM ids)"
              "t" 1)
             ;; A CTE hides a table of its name.
             ("WITH t AS (SELECT * FROM audit) SELECT * FROM t" "audit" 2)
             ;; Whether a CTE sees a later one, or itself, depends on the
             ;; database: SQLite says it does, PostgreSQL that it does not.
             ("WITH b AS (SELECT * FROM a), a AS (SELECT * FROM t) SELECT * FROM b"
              nil 0)
             ("WITH t AS (SELECT * FROM t) SELECT * FROM t" nil 0)
             ("WITH c AS (SELECT * FROM t) SELECT * FROM s.c" "s.c" 1)
             ;; Whether quoting changes the name depends on the database.
             ("WITH \"Orders\" AS (SELECT * FROM audit) SELECT * FROM orders" nil 0)
             ("WITH c AS (SELECT a.id FROM a JOIN b ON b.id = a.id) SELECT * FROM c"
              nil 0)))
    (pcase-let* ((`(,sql ,token ,levels) case)
                 (chain (clutch-db-sql-source-chain sql)))
      (ert-info (sql)
        (should (equal (plist-get chain :token) token))
        (should (= (length (plist-get chain :levels)) levels))))))

(ert-deftest clutch-test-leading-comments-keep-the-first-keyword ()
  "A statement after leading comments should keep its first keyword.
A comment written as /*/ ... */ and a form feed hid it, so a DELETE
after them asked for no confirmation."
  (dolist (sql '("/* x */ DELETE FROM t" "/*/ x */ DELETE FROM t"
                 "\f DELETE FROM t" "-- note\n DELETE FROM t"))
    (ert-info (sql)
      (should (equal (clutch-db-sql-strip-leading-comments sql)
                     "DELETE FROM t"))
      (should (clutch-db-sql-destructive-p sql)))))

(ert-deftest clutch-test-embedded-statements ()
  "CTE bodies and data change tables should be the embedded statements."
  (dolist (case
           '(("WITH x (id) AS (SELECT 1), d AS /* gone */ (DELETE FROM t RETURNING id) SELECT * FROM x WINDOW w AS (ORDER BY id)"
              ("SELECT 1" "DELETE FROM t RETURNING id"))
             ("SELECT id FROM OLD TABLE (DELETE FROM t WHERE id = 1)"
              ("DELETE FROM t WHERE id = 1"))
             ("SELECT * FROM FINAL /* c */ TABLE (INSERT INTO t VALUES (1))"
              ("INSERT INTO t VALUES (1)"))
             ("SELECT * FROM NEW TABLE -- c\n (INSERT INTO t VALUES (1))"
              ("INSERT INTO t VALUES (1)"))
             ("SELECT * FROM FINAL\fTABLE\f(DELETE FROM t)"
              ("DELETE FROM t"))
             ("SELECT 'FINAL TABLE (DELETE FROM t)' FROM t" nil)
             ("CREATE TRIGGER audit AFTER DELETE ON t REFERENCING OLD TABLE AS gone FOR EACH STATEMENT EXECUTE FUNCTION log_gone()"
              nil)))
    (ert-info ((car case))
      (should (equal (clutch-db-sql-embedded-statements (car case))
                     (cadr case))))))

(ert-deftest clutch-test-high-risk-query-reason ()
  "High-risk SQL should include TRUNCATE and unbounded UPDATE/DELETE."
  (dolist (sql '("UPDATE users SET name='x'"
                 "DELETE FROM users"
                 "TRUNCATE TABLE users"
                 "-- clear all rows\nTRUNCATE users"
                 "WITH x AS (SELECT 1) UPDATE users SET name='x'"
                 "UPDATE users SET name='x' WHERE 1=1"
                 "DELETE FROM users WHERE 1=1"
                 "UPDATE users SET name='x' WHERE 1 = 1"
                 "DELETE FROM users WHERE (1=1)"
                 "UPDATE users SET name='x' WHERE true"
                 "DELETE FROM users WHERE TRUE"
                 "UPDATE users SET name='x' WHERE 1"
                 "UPDATE users SET name='x' WHERE 2=2"
                 "UPDATE users SET name='x' WHERE 1=1 RETURNING id"
                 "DELETE FROM users WHERE 1=1 -- all rows"
                 "UPDATE users SET name='x' WHERE 1=1 OR id=5"
                 "UPDATE users SET name='x' WHERE id=5 OR 1=1"
                 "UPDATE users SET name='x' WHERE (id=5 OR 1=1)"
                 "UPDATE users SET name='x' WHERE 1=1 AND TRUE"
                 "WITH d AS (DELETE FROM users RETURNING id) SELECT * FROM d"
                 "WITH x AS (SELECT 1), u AS (UPDATE users SET name='x' WHERE 1=1 RETURNING id) SELECT * FROM u"
                 "SELECT * FROM OLD TABLE (DELETE FROM users)"
                 "ERASE FROM users WHERE true"
                 "WITH \"customer--rows\" AS (DELETE FROM users RETURNING id) SELECT * FROM \"customer--rows\""))
    (should (clutch--high-risk-query-reason sql)))
  (dolist (sql '("UPDATE users SET name='x' WHERE id=1"
                 "DELETE FROM users WHERE id=1"
                 "WITH x AS (SELECT 1) UPDATE users SET name='x' WHERE id=1"
                 "WITH d AS (DELETE FROM users WHERE id=1 RETURNING id) SELECT * FROM d"
                 "SELECT id FROM OLD TABLE (DELETE FROM users WHERE id=1)"
                 "UPDATE users SET name='x' WHERE 1=1 AND id=5"
                 "UPDATE users SET name='x' WHERE (id=5 OR 1=1) AND status='active'"
                 "UPDATE users SET name='x' WHERE note='1=1'"
                 "ERASE FROM users WHERE id=1"
                 "DELETE FROM users WHERE status='active'"
                 "WITH x AS (SELECT 1) SELECT * FROM x"
                 "SELECT * FROM users"))
    (should-not (clutch--high-risk-query-reason sql)))
  (dolist (clutch--conn-sql-product '(ms sqlite))
    (should-not (clutch--high-risk-query-reason "DELETE FROM [foo--bar] WHERE id=2")))
  (let ((clutch--conn-sql-product 'postgres))
    (should-not (clutch--high-risk-query-reason "UPDATE t SET a[b[1]] = 0 WHERE id=1"))
    (dolist (array '("arr[idx[1]]" "ARRAY['a]b']"))
      (should (equal (clutch--high-risk-query-reason
                      (concat "DELETE FROM t WHERE " array " IS NULL OR 1=1"))
                     "WHERE is always true")))
    (dolist (literal '("$$ WHERE id=1 $$" "$tag$ ) WHERE id=1 $tag$"))
      (let ((update (concat "UPDATE users SET name=" literal)))
        (should (equal (clutch--high-risk-query-reason update) "no WHERE"))
        (should-not (clutch--high-risk-query-reason (concat update " WHERE id=1")))
        (should (equal (clutch--high-risk-query-reason
                        (concat "WITH u AS (" update " RETURNING id) SELECT * FROM u"))
                       "no WHERE"))))))

(ert-deftest clutch-test-mysql-backslash-quote-keeps-statement-visible ()
  "A backslash-escaped quote in MySQL must not hide the rest of the statement."
  (with-temp-buffer
    (setq-local clutch-connection (make-clutch-test-conn :backend 'mysql))
    (should (equal (clutch--high-risk-query-reason
                    "DELETE FROM users WHERE name = 'it\\'s' OR 1 = 1")
                   "WHERE is always true"))
    (should (equal (clutch--high-risk-query-reason "UPDATE users SET name=1 # WHERE id=1")
                   "no WHERE"))
    (should-not (clutch--high-risk-query-reason "UPDATE users SET name=1 # comment\nWHERE id=1"))
    (let ((sql "SELECT 'it\\'s', o.id FROM users u JOIN orders o ON o.uid = u.id"))
      (should (equal (car (clutch--extract-tables-and-aliases sql 0 (length sql)))
                     '("users" "orders")))
      (insert sql)
      (goto-char (point-min))
      (search-forward "o.id")
      (should (equal (clutch--find-alias-definition-position "o")
                     (1+ (string-match "o ON" sql)))))))

;;;; SQL parsing — statement bounds

(ert-deftest clutch-test-statement-bounds ()
  "Statement bounds should handle semicolon-delimited SQL edge cases."
  (dolist (case '(("blank lines"
                   "SELECT *\nFROM users\n\nWHERE id = 1"
                   "users"
                   "SELECT *\nFROM users\n\nWHERE id = 1")
                  ("middle statement"
                   "SELECT 1;\nSELECT 2;\nSELECT 3"
                   "SELECT 2"
                   "SELECT 2")
                  ("first statement"
                   "SELECT 1;\nSELECT 2"
                   "SELECT 1"
                   "SELECT 1")
                  ("semicolon in string"
                   "SELECT 'a;b' AS v;"
                   "SELECT"
                   "SELECT 'a;b' AS v")
                  ("semicolon in comment"
                   "SELECT 1 -- foo;\nFROM t;"
                   "SELECT"
                   "SELECT 1 -- foo;\nFROM t")
                  ("semicolon in backtick identifier"
                   "SELECT `a;b` FROM t;\nSELECT 2"
                   "FROM"
                   "SELECT `a;b` FROM t")
                  ("semicolon in bracket identifier"
                   "SELECT [a;b] FROM t;\nSELECT 2"
                   "FROM"
                   "SELECT [a;b] FROM t")
                  ("semicolon after escaped double quote"
                   "SELECT \"a\"\";b\" FROM t;\nSELECT 2"
                   "FROM"
                   "SELECT \"a\"\";b\" FROM t")
                  ("semicolon after escaped backtick"
                   "SELECT `a``;b` FROM t;\nSELECT 2"
                   "FROM"
                   "SELECT `a``;b` FROM t")
                  ("semicolon after escaped bracket"
                   "SELECT [a]];b] FROM t;\nSELECT 2"
                   "FROM"
                   "SELECT [a]];b] FROM t")))
    (pcase-let ((`(,label ,sql ,point-token ,expected) case))
      (ert-info ((format "case: %s" label))
        (with-temp-buffer
          (insert sql)
          (goto-char (point-min))
          (search-forward point-token)
          (let ((bounds (clutch--statement-bounds-at-point)))
            (should (equal (string-trim
                            (buffer-substring-no-properties
                             (car bounds) (cdr bounds)))
                           expected))))))))

(ert-deftest clutch-test-sql-context-statement-bounds ()
  "SQL context bounds should share semicolon-aware statement parsing."
  (dolist (case '(("semicolon in string"
                   "SELECT 'a;b' AS semi;\nSELECT 2"
                   "semi"
                   "SELECT 'a;b' AS semi")
                  ("semicolon in comment"
                   "SELECT 1 -- ignored;\nFROM users;\nSELECT 2"
                   "users"
                   "SELECT 1 -- ignored;\nFROM users")
                  ("blank-line fallback"
                   "SELECT 1\n\nSELECT 2"
                   "2"
                   "SELECT 2")))
    (pcase-let ((`(,label ,sql ,point-token ,expected) case))
      (ert-info ((format "case: %s" label))
        (with-temp-buffer
          (insert sql)
          (goto-char (point-min))
          (search-forward point-token)
          (pcase-let ((`(,beg . ,end) (clutch--statement-bounds)))
            (should (equal (string-trim
                            (buffer-substring-no-properties beg end))
                           expected))))))))

(ert-deftest clutch-test-statement-scan-follows-edits-and-context ()
  "Context bounds must track edits, restriction and dialect between requests.
The scan is cached and partially reused after an edit, so every way the
answer can change has to invalidate or extend it correctly."
  (with-temp-buffer
    (insert "SELECT 1;\nSELECT 2;\nSELECT 3")
    (cl-flet ((statement ()
                (pcase-let ((`(,beg . ,end) (clutch--statement-bounds)))
                  (string-trim (buffer-substring-no-properties beg end)))))
      (goto-char (point-max))
      (should (equal (statement) "SELECT 3"))
      ;; Appending extends the current statement.
      (insert " WHERE x = 1")
      (should (equal (statement) "SELECT 3 WHERE x = 1"))
      ;; A quote inserted before an earlier break swallows every later
      ;; semicolon, so breaks after the edit must be recomputed.
      (goto-char (point-min))
      (search-forward "SELECT ")
      (search-forward "SELECT ")
      (let ((quote-pos (point)))
        (insert "'")
        (goto-char (point-max))
        (should (equal (statement) "SELECT '2;\nSELECT 3 WHERE x = 1"))
        (goto-char quote-pos)
        (delete-char 1))
      (goto-char (point-max))
      (should (equal (statement) "SELECT 3 WHERE x = 1"))
      ;; An edit before the first break falls back to a full scan.
      (goto-char (point-min))
      (insert "SELECT 0;\n")
      (goto-char (point-min))
      (should (equal (statement) "SELECT 0"))
      ;; Narrowing changes the text the scan describes.
      (search-forward "SELECT 2")
      (narrow-to-region (match-beginning 0) (point-max))
      (goto-char (point-max))
      (should (equal (statement) "SELECT 3 WHERE x = 1"))
      (goto-char (point-min))
      (should (equal (statement) "SELECT 2"))
      (widen)
      (goto-char (point-min))
      (should (equal (statement) "SELECT 0"))))
  ;; The same text splits differently under another dialect, so a cached
  ;; scan must not outlive a dialect change.
  (with-temp-buffer
    (insert "SELECT $$a;b$$; SELECT 2")
    (goto-char (point-min))
    (search-forward "b")
    (let ((dialect nil))
      (cl-letf (((symbol-function 'clutch-db-connection-sql-dialect)
                 (lambda (_conn) dialect)))
        (pcase-let ((`(,beg . ,end) (clutch--statement-bounds)))
          (should (equal (buffer-substring-no-properties beg end) "b$$")))
        (setq dialect (clutch-db-sql-dialect 'postgres))
        (pcase-let ((`(,beg . ,end) (clutch--statement-bounds)))
          (should (equal (buffer-substring-no-properties beg end)
                         "SELECT $$a;b$$")))))))

(ert-deftest clutch-test-statement-scan-reuses-breaks-before-an-edit ()
  "Typing at the end of a script must not rescan its earlier statements."
  (with-temp-buffer
    (insert "SELECT 1;\nSELECT 2;\nSELECT 3")
    (goto-char (point-max))
    (clutch--statement-bounds)
    (insert " WHERE")
    (let (starts)
      (cl-letf* ((breaks (symbol-function 'clutch-db-sql-statement-breaks))
                 ((symbol-function 'clutch-db-sql-statement-breaks)
                  (lambda (sql &optional dialect start)
                    (push start starts)
                    (funcall breaks sql dialect start))))
        (pcase-let ((`(,beg . ,end) (clutch--statement-bounds)))
          (should (equal (string-trim (buffer-substring-no-properties beg end))
                         "SELECT 3 WHERE")))
        ;; The rescan started after the last unchanged semicolon.
        (should (equal starts (list (length "SELECT 1;\nSELECT 2;"))))))))

(ert-deftest clutch-test-completion-stops-after-a-terminated-statement ()
  "Column slots end at the semicolon; past it there is nothing to complete."
  (with-temp-buffer
    (clutch-mode)
    (insert "SELECT id FROM users WHERE ;")
    (let ((schema (make-hash-table :test 'equal))
          (clutch-connection 'fake))
      (puthash "users" '("id" "name") schema)
      (cl-letf (((symbol-function 'clutch--schema-for-connection)
                 (lambda (&optional _conn) schema))
                ((symbol-function 'clutch-db-busy-p) (lambda (_conn) nil))
                ((symbol-function 'clutch-db-completion-sync-columns-p)
                 (lambda (_conn) t)))
        ;; Just past the terminating semicolon.
        (goto-char (point-max))
        (should-not (clutch--completion-empty-column-bounds))
        (should-not (clutch-completion-at-point))
        ;; On the semicolon, the WHERE slot is still open.
        (backward-char 1)
        (should (equal (clutch--completion-empty-column-bounds)
                       (cons (point) (point))))
        (should (member "name" (clutch-test--completion-candidates
                                (clutch-completion-at-point))))))))

(ert-deftest clutch-test-execute-dwim-statement-bounds ()
  "DWIM execution should preserve statement bounds and leading SQL comments."
  :tags '(:smoke)
  (pcase-dolist (`(,label ,sql ,marker ,expected)
                 `((multiline-literal
                    "INSERT INTO demo(note) VALUES (E'first line\n\nthird line');\n\nSELECT 2"
                    "third"
                    "INSERT INTO demo(note) VALUES (E'first line\n\nthird line')")
                   (comment-only-prefix
                    ,(concat "INSERT INTO audit_log VALUES (1);\n\n"
                             "-------------------------------------------------\n\n"
                             "-- update the subject name\n"
                             "UPDATE cap_sale_subject SET subject_name = 'new' WHERE subject_id = 4;")
                    "-- update the subject name\n"
                    "-- update the subject name\nUPDATE cap_sale_subject SET subject_name = 'new' WHERE subject_id = 4")
                   (paragraph-without-semicolon
                    "SELECT 1\n\nSELECT 2" "SELECT 2" "SELECT 2")))
    (ert-info ((symbol-name label))
      (with-temp-buffer
        (insert sql)
        (goto-char (point-min))
        (search-forward marker)
        (let (captured)
          (cl-letf (((symbol-function 'clutch--ensure-connection) #'ignore)
                    ((symbol-function 'clutch--execute-and-mark)
                     (lambda (text beg end &optional _conn)
                       (setq captured
                             (list text
                                   (string-trim
                                    (buffer-substring-no-properties beg end)))))))
            (clutch-execute-dwim (point) (point))
            (should (equal captured (list expected expected)))))))))

(ert-deftest clutch-test-execute-dwim-at-semicolon-edge ()
  "DWIM execution should handle semicolon-edge cursor positions."
  (with-temp-buffer
    (insert "SELECT 1;\n\nSELECT 2;")
    (let (captured)
      (cl-letf (((symbol-function 'clutch--ensure-connection) #'ignore)
                ((symbol-function 'clutch--execute-and-mark)
                 (lambda (sql beg end &optional _conn)
                   (setq captured
                         (list sql
                               (string-trim
                                (buffer-substring-no-properties beg end)))))))
        (goto-char (point-min))
        (search-forward "1")
        (clutch-execute-dwim (point) (point))
        (should (equal captured '("SELECT 1" "SELECT 1")))
        (forward-char 1)
        (clutch-execute-dwim (point) (point))
        (should (equal captured '("SELECT 1" "SELECT 1")))
        (forward-char 1)
        (should-error (clutch-execute-dwim (point) (point))
                      :type 'user-error)
        (search-forward "SELECT 2")
        (goto-char (match-beginning 0))
        (clutch-execute-dwim (point) (point))
        (should (equal captured '("SELECT 2" "SELECT 2")))))))

(ert-deftest clutch-test-execute-buffer-splits-multiple-statements ()
  "Buffer execution should split semicolon-delimited statements."
  (with-temp-buffer
    (let ((sql "INSERT INTO demo VALUES (1);\nINSERT INTO demo VALUES (2);")
          executed ensured single-call)
      (insert sql)
      (cl-letf (((symbol-function 'clutch--ensure-connection)
                 (lambda ()
                   (setq ensured t)))
                ((symbol-function 'clutch--execute-statements)
                 (lambda (stmts)
                   (setq executed stmts)))
                ((symbol-function 'clutch--execute-and-mark)
                 (lambda (&rest _args)
                   (setq single-call t))))
        (clutch-execute-buffer)
        (should ensured)
        (should (equal (mapcar #'car executed)
                       '("INSERT INTO demo VALUES (1)"
                         "INSERT INTO demo VALUES (2)")))
        (should-not single-call)))))

(ert-deftest clutch-test-execute-buffer-rejects-empty-statements ()
  "A buffer containing only delimiters should report that it has no SQL."
  (with-temp-buffer
    (insert " ; \n ;; ")
    (cl-letf (((symbol-function 'clutch--ensure-connection) #'ignore))
      (should-error (clutch-execute-buffer) :type 'user-error))))

(ert-deftest clutch-test-execute-region-marks-each-successful-statement ()
  "Region execution should move the fringe marker statement by statement."
  (with-temp-buffer
    (insert "  INSERT INTO demo VALUES (1);\n\n"
            "  UPDATE demo SET seen = 1 WHERE id = 1;\n"
            "  UPDATE demo SET seen = 0 WHERE id = 2;")
    (let ((clutch-connection 'fake-conn)
          (original-marker (symbol-function 'clutch--mark-executed-sql-region))
          ensured
          starts
          marks)
      (cl-letf (((symbol-function 'clutch--ensure-connection)
                 (lambda ()
                   (setq ensured t)))
                ((symbol-function 'clutch--run-db-query)
                 (lambda (_conn sql)
                   (push (list sql (overlayp clutch--executed-sql-overlay))
                         starts)
                   (make-clutch-db-result :affected-rows 1)))
                ((symbol-function 'clutch--mark-executed-sql-region)
                 (lambda (beg end)
                   (push (string-trim
                          (buffer-substring-no-properties beg end))
                         marks)
                   (funcall original-marker beg end)))
                ((symbol-function 'message) #'ignore))
        (clutch-execute-region (point-min) (point-max)))
      (should ensured)
      (should (equal (mapcar #'car (reverse starts))
                     '("INSERT INTO demo VALUES (1)"
                       "UPDATE demo SET seen = 1 WHERE id = 1"
                       "UPDATE demo SET seen = 0 WHERE id = 2")))
      (should (equal (mapcar #'cadr (reverse starts))
                     '(nil nil nil)))
      (should (equal (reverse marks)
                     '("INSERT INTO demo VALUES (1)"
                       "UPDATE demo SET seen = 1 WHERE id = 1"
                       "UPDATE demo SET seen = 0 WHERE id = 2")))
      (should (overlayp clutch--executed-sql-overlay))
      (should (= (overlay-start clutch--executed-sql-overlay)
                 (save-excursion
                   (goto-char (point-max))
                   (beginning-of-line)
                   (skip-chars-forward " ")
                   (point)))))))

(ert-deftest clutch-test-execute-statements-marks-final-select ()
  "A final SELECT in a statement batch should keep its source bounds."
  (with-temp-buffer
    (insert (make-string 50 ?\s))
    (let ((clutch-connection 'fake-conn)
          calls final-select final-mark)
      (cl-letf (((symbol-function 'clutch--execute-statement)
                 (lambda (sql conn present-result-p _region k
                              &optional _context no-retry-p)
                   (push (list sql present-result-p no-retry-p) calls)
                   (funcall k (list :result-query-p
                                    (string-prefix-p "SELECT" sql)
                                    :connection conn))))
                ((symbol-function 'clutch--present-statement-outcome)
                 (lambda (sql _conn _outcome &optional region)
                   (setq final-select sql
                         final-mark (list (+ (car region) 0)
                                          (+ (cdr region) 0)))))
                ((symbol-function 'clutch--mark-executed-sql-region)
                 (lambda (beg end) (setq final-mark (list (+ beg 0) (+ end 0)))))
                ((symbol-function 'message) #'ignore))
        (clutch--execute-statements
         '(("UPDATE demo SET seen = 1 WHERE id = 1" 1 25)
           ("SELECT * FROM demo" 27 45))))
      (should (equal (nreverse calls)
                     '(("UPDATE demo SET seen = 1 WHERE id = 1" nil nil)
                       ("SELECT * FROM demo" t t))))
      (should (equal final-select "SELECT * FROM demo"))
      (should (equal final-mark '(27 45))))))

;;;; SQL parsing — table and alias extraction

(ert-deftest clutch-test-tables-in-query-caches-within-statement ()
  "Statement table lookup should reuse cached results until statement or text changes."
  (with-temp-buffer
    (insert "SELECT * FROM users JOIN posts ON users.id = posts.user_id;\n\nSELECT * FROM logs")
    (let ((schema (make-hash-table :test 'equal))
          first-cache second-cache)
      (puthash "users" t schema)
      (puthash "posts" t schema)
      (puthash "logs" t schema)
      (goto-char (point-min))
      (should (equal (sort (copy-sequence
                           (clutch--tables-in-current-statement schema)) #'string<)
                     '("posts" "users")))
      (setq first-cache clutch--tables-in-query-cache)
      (search-forward "users.id")
      (should (equal (sort (copy-sequence
                           (clutch--tables-in-current-statement schema)) #'string<)
                     '("posts" "users")))
      (should (eq clutch--tables-in-query-cache first-cache))
      (goto-char (point-max))
      (should (equal (clutch--tables-in-current-statement schema) '("logs")))
      (setq second-cache clutch--tables-in-query-cache)
      (should-not (eq second-cache first-cache))
      (goto-char (point-max))
      (insert " WHERE level = 'error'")
      (should (equal (clutch--tables-in-current-statement schema) '("logs")))
      (should-not (eq clutch--tables-in-query-cache second-cache)))))

(ert-deftest clutch-test-tables-in-query-cache-hit-skips-statement-rescan ()
  "A warm statement cache should not rescan unchanged SQL text."
  (with-temp-buffer
    (insert "SELECT * FROM users WHERE active = 1")
    (let ((schema (make-hash-table :test 'equal)))
      (puthash "users" t schema)
      (goto-char (point-min))
      (should (equal (clutch--tables-in-current-statement schema) '("users")))
      (search-forward "active")
      (cl-letf (((symbol-function 'clutch--statement-bounds)
                 (lambda ()
                   (ert-fail "Warm cache hit rescanned statement bounds"))))
        (should (equal (clutch--tables-in-current-statement schema) '("users")))))))

(ert-deftest clutch-test-tables-in-query-cache-respects-buffer-restriction ()
  "A warm statement cache should not cross a changed buffer restriction."
  (with-temp-buffer
    (insert "SELECT * FROM users JOIN logs ON users.id = logs.user_id")
    (let ((schema (make-hash-table :test 'equal)))
      (puthash "users" t schema)
      (puthash "logs" t schema)
      (goto-char (point-min))
      (should (equal (clutch--tables-in-current-statement schema) '("users" "logs")))
      (search-forward "JOIN")
      (narrow-to-region (match-beginning 0) (point-max))
      (should (equal (clutch--tables-in-current-statement schema) '("logs")))
      (widen)
      (should (equal (clutch--tables-in-current-statement schema) '("users" "logs"))))))

(ert-deftest clutch-test-tables-in-query-cache-does-not-cross-blank-line ()
  "A cached statement should end before its blank-line separator."
  (with-temp-buffer
    (insert "SELECT * FROM users\n\nSELECT * FROM logs")
    (let ((schema (make-hash-table :test 'equal)))
      (puthash "users" t schema)
      (puthash "logs" t schema)
      (goto-char (point-min))
      (should (equal (clutch--tables-in-current-statement schema) '("users")))
      (goto-char (plist-get clutch--tables-in-query-cache :end))
      (should (equal (clutch--tables-in-current-statement schema) '("logs"))))))

(ert-deftest clutch-test-table-scan-does-not-consume-join-as-previous-table-alias ()
  "JOIN should not be consumed as the previous table's optional alias.
Otherwise the scanner skips past the JOIN token and misses the joined table."
  (with-temp-buffer
    (insert "select p.title from users join posts p on users.id = p.user_id")
    (let ((entry (clutch--compute-tables-in-query-cache nil)))
      (should (equal (plist-get entry :statement-tables)
                     '("users" "posts")))
      (should (equal (plist-get entry :statement-aliases)
                     '(("p" . "posts")))))))

(ert-deftest clutch-test-union-all-alias-scoped-to-branch ()
  "Repeated aliases in UNION ALL branches should resolve branch-locally."
  (dolist (case
           '(("top-level"
              "select t.id from users t\nunion all\nselect t.ti from posts t")
             ("inside subquery"
              "select data_view.id from (\n  select t.id from users t\n  union all\n  select t.ti from posts t\n) data_view")))
    (pcase-let ((`(,label ,sql) case))
      (ert-info ((format "case: %s" label))
        (with-temp-buffer
          (insert sql)
          (goto-char (point-min))
          (search-forward "t.ti")
          (let ((schema (make-hash-table :test 'equal))
                (clutch-connection 'fake))
            (puthash "users" '("id" "name") schema)
            (puthash "posts" '("title" "body") schema)
            (cl-letf (((symbol-function 'clutch--schema-for-connection)
                       (lambda () schema))
                      ((symbol-function 'clutch-db-busy-p)
                       (lambda (_conn) nil))
                      ((symbol-function 'clutch-db-completion-sync-columns-p)
                       (lambda (_conn) t))
                      ((symbol-function 'clutch--ensure-columns-async)
                       (lambda (&rest _args)
                         (ert-fail "should not queue async loads when branch columns are cached"))))
              (let* ((capf (clutch-completion-at-point))
                     (candidates (clutch-test--completion-candidates capf)))
                (should capf)
                (should (member "title" candidates))
                (should-not (member "name" candidates))))))))))

(ert-deftest clutch-test-extract-tables-and-aliases-contract ()
  "Table extraction should preserve tables, aliases, and scan bounds."
  (let* ((sql "SELECT a.id FROM users a JOIN orders b ON a.id = b.uid JOIN users c")
         (result (clutch--extract-tables-and-aliases sql 0 (length sql)))
         (tables (car result))
         (aliases (cdr result)))
    (should (equal tables '("users" "orders" "users")))
    (should (equal aliases '(("a" . "users") ("b" . "orders") ("c" . "users"))))
    (should (equal (delete-dups (copy-sequence tables)) '("users" "orders"))))
  (dolist (case '(("schema-qualified without alias"
                   "SELECT * FROM test.users"
                   ("users") nil)
                  ("string literal FROM"
                   "select 'from users' from orders o"
                   ("orders") (("o" . "orders")))
                  ("quote in a quoted column"
                   "SELECT \"customer's name\" FROM users"
                   ("users") nil)
                  ("dashes in a quoted column"
                   "SELECT \"customer--name\" FROM users"
                   ("users") nil)
                  ("quoted identifiers"
                   "select * from `order_items` oi join \"users\" u"
                   ("order_items" "users")
                   (("oi" . "order_items") ("u" . "users")))
                  ("multiline from"
                   "SELECT
    case_code
FROM
    section9_cases_wide
ORDER BY id"
                   ("section9_cases_wide") nil)))
    (pcase-let ((`(,label ,sql ,tables ,aliases) case))
      (ert-info ((format "case: %s" label))
        (let ((result (clutch--extract-tables-and-aliases
                       sql 0 (length sql))))
          (should (equal (car result) tables))
          (should (equal (cdr result) aliases))))))
  (let* ((sql "SELECT u.id FROM users u UNION ALL SELECT p.id FROM posts p")
         (end (string-match "UNION" sql))
         (real-string-match (symbol-function 'string-match))
         (calls 0))
    (cl-letf (((symbol-function 'string-match)
               (lambda (&rest args)
                 (when (> (cl-incf calls) 10)
                   (ert-fail "table extraction repeated an out-of-range match"))
                 (apply real-string-match args))))
      (should (equal (clutch--extract-tables-and-aliases sql 0 end)
                     '(("users") ("u" . "users")))))))

(ert-deftest clutch-test-statement-table-identifiers-in-sql-covers-common-dml-and-ddl ()
  "SQL-string table scanning should cover agent-context DML and DDL inputs."
  (should (equal (clutch--statement-table-identifiers-in-sql
                  "SELECT 'FROM ignored' FROM public.users u JOIN orders o ON o.user_id = u.id")
                 '("users" "orders")))
  (should (equal (clutch--statement-table-identifiers-in-sql
                  "DELETE FROM logs WHERE id = 1; ALTER TABLE users ADD COLUMN flag int;")
                 '("logs" "users")))
  (should (equal (clutch--statement-table-identifiers-in-sql
                  "CREATE UNIQUE INDEX orders_user_idx ON sales.orders (user_id);")
                 '("orders")))
  (should (equal (clutch--statement-table-identifiers-in-sql
                  "CREATE INDEX orders_user_idx\n  ON sales.orders (user_id);")
                 '("orders"))))

(ert-deftest clutch-test-source-table-detection-uses-top-level-from ()
  "Result source-table detection should ignore literals and preserve table names."
  (should (equal (clutch-db-sql-source-table
                  "SELECT 'from ignored' AS label FROM public.users u")
                 "users"))
  (should (equal (clutch-db-sql-source-table
                  "-- from ignored\nSELECT * FROM `sales`.`orders`")
                 "orders"))
  (should (equal (clutch-db-sql-source-table
                  "SELECT * FROM \"HR\".\"EMPLOYEES\"")
                 "EMPLOYEES")))

(ert-deftest clutch-test-simple-source-table-rejects-ambiguous-relations ()
  "Simple source-table detection should only accept direct single-table SELECTs."
  (should (equal (clutch-db-sql-source-table
                  "SELECT * FROM public.users u WHERE active = 1" t)
                 "users"))
  (should-not (clutch-db-sql-source-table
               "WITH x AS (SELECT * FROM users) SELECT * FROM x" t))
  (should-not (clutch-db-sql-source-table
               "SELECT * FROM users JOIN posts ON posts.user_id = users.id" t))
  (should-not (clutch-db-sql-source-table
               "SELECT * FROM users, posts" t))
  (should-not (clutch-db-sql-source-table
               "SELECT * FROM users UNION ALL SELECT * FROM posts" t))
  (should-not (clutch-db-sql-source-table
               "SELECT * FROM (SELECT * FROM users) u" t)))

;;;; SQL parsing — string and comment awareness

(ert-deftest clutch-test-substitute-params-skips-quoted-identifiers ()
  "Parameter substitution should only consume executable placeholders."
  (should
   (equal
    (clutch-db-substitute-params
     "SELECT \"?\", `?`, [?], ?"
     '(42)
     #'number-to-string)
    "SELECT \"?\", `?`, [?], 42")))

(ert-deftest clutch-test-substitute-params-honors-dialect-literals ()
  "Substitution must read literals with the backend's dialect.
Without the dialect a MySQL escaped quote ends the literal early, so the
rest of the statement is scanned as if it were still inside a string and
the real placeholders are missed."
  (let ((sql "INSERT INTO t VALUES ('a\\'b', ?, ?)"))
    (should
     (equal
      (clutch-db-substitute-params
       sql '(1 2) #'number-to-string (clutch-db-sql-dialect 'mysql))
      "INSERT INTO t VALUES ('a\\'b', 1, 2)"))
    ;; Standard rules misread the literal and find no placeholders, which
    ;; surfaces as the existing count error rather than silent misbinding.
    (should-error
     (clutch-db-substitute-params sql '(1 2) #'number-to-string)
     :type 'clutch-db-error)))

(ert-deftest clutch-test-map-placeholders-spares-question-mark-operators ()
  "`??' escapes a literal question mark; `?|' / `?&' pass through."
  (pcase-let ((`(,sql . ,count)
               (clutch-db-sql-map-placeholders
                "SELECT ?, '?', d ?| x, d ?& y, d ?? 'k', $$?$$, ?"
                (lambda (index) (format "<%d>" index))
                (clutch-db-sql-dialect 'postgres))))
    (should (= count 2))
    (should (equal sql
                   "SELECT <0>, '?', d ?| x, d ?& y, d ? 'k', $$?$$, <1>"))))

(ert-deftest clutch-test-mask-blanks-dollar-quoted-bodies ()
  "Masking with a dollar-quote dialect must blank dollar-quoted bodies.
Keywords inside a function body are literal text, not clauses."
  (let* ((sql "SELECT $$WHERE 'x;$$ FROM t")
         (masked (clutch-db-sql-mask-literal-or-comment
                  sql (clutch-db-sql-dialect 'postgres))))
    (should (= (length masked) (length sql)))
    (should-not (string-match-p "WHERE" masked))
    (should (string-match-p "FROM t" masked)))
  ;; Without the dialect the body's quote still opens a literal, so the
  ;; masked text differs but stays the same length.
  (should (= (length (clutch-db-sql-mask-literal-or-comment
                      "SELECT $$WHERE 'x;$$ FROM t"))
             (length "SELECT $$WHERE 'x;$$ FROM t"))))

(ert-deftest clutch-test-mask-literal-or-comment ()
  "Mask string literals and comments but preserve identifiers."
  (let ((masked (clutch-db-sql-mask-literal-or-comment
                 "select 'union all' from t -- limit")))
    (should (= (length masked) (length "select 'union all' from t -- limit")))
    ;; String content masked.
    (should (string-match-p "select '         ' from t" masked))
    ;; Comment masked.
    (should-not (string-match-p "limit" masked))
    ;; Delimiters preserved.
    (should (string-match-p "from t" masked)))
  ;; Double-quoted identifiers are NOT masked.
  (let ((masked (clutch-db-sql-mask-literal-or-comment
                 "select * from \"User Table\" u")))
    (should (string-match-p "\"User Table\"" masked)))
  ;; A quote or -- inside a quoted identifier opens no literal or comment.
  (dolist (sql '("WITH \"customer's rows\" AS (DELETE FROM t RETURNING *) SELECT 1"
                 "WITH \"customer--rows\" AS (DELETE FROM t RETURNING *) SELECT 1"
                 "WITH `customer's rows` AS (DELETE FROM t RETURNING *) SELECT 1"))
    (should (equal (clutch-db-sql-mask-literal-or-comment sql) sql)))
  ;; Multibyte string content must not trigger aset errors.
  (let* ((sql "select case when '全提' then '即存' end from t")
         (masked (clutch-db-sql-mask-literal-or-comment sql)))
    (should (= (length masked) (length sql)))
    (should (string-match-p "from t" masked))
    (should-not (string-match-p "全提" masked))
    (should-not (string-match-p "即存" masked))))

(ert-deftest clutch-test-find-top-level-clause-skips-literals-and-comments ()
  "Top-level clause search should ignore text hidden inside literals/comments."
  (dolist (case '(("string only" "select 'limit 10' from t" nil)
                  ("block comment then real clause"
                   "select /* limit */ from t limit 5" t)
                  ("line comment then real clause"
                   "select -- limit\nfrom t limit 5" t)))
    (pcase-let ((`(,label ,sql ,expected) case))
      (ert-info ((format "case: %s" label))
        (let ((found (clutch-db-sql-find-top-level-clause sql "LIMIT")))
          (if expected
              (should found)
            (should-not found)))))))

;;;; SQL parsing — WHERE and COUNT rewriting

(ert-deftest clutch-test-ensure-where-guard-blocks-missing-where ()
  "Generated DML statements must contain top-level WHERE."
  (should-error
   (clutch-result--ensure-where-guard '("UPDATE t SET x=1") "UPDATE")
   :type 'user-error)
  (should-error
   (clutch-result--ensure-where-guard '("DELETE FROM t") "DELETE")
   :type 'user-error)
  (should (null (clutch-result--ensure-where-guard
                 '("UPDATE t SET x=1 WHERE id=1" "DELETE FROM t WHERE id=1")
                 "UPDATE"))))

(ert-deftest clutch-test-apply-where-rewrites-selects ()
  "WHERE rewrite should wrap supported SELECT shapes without changing bounds."
  (dolist (case
           (list
            (list :label "simple"
                  :sql "SELECT * FROM t"
                  :filter "id = 1"
                  :equal "SELECT * FROM (SELECT * FROM t) AS _clutch_filter WHERE id = 1")
            (list :label "existing WHERE"
                  :sql "SELECT * FROM t WHERE x > 0"
                  :filter "id = 1"
                  :matches '("FROM (SELECT \\* FROM t WHERE x > 0)"
                             "WHERE id = 1\\'"))
            (list :label "CTE"
                  :sql "WITH x AS (SELECT id FROM t) SELECT * FROM x"
                  :filter "id > 10"
                  :equal "WITH x AS (SELECT id FROM t) SELECT * FROM (SELECT * FROM x) AS _clutch_filter WHERE id > 10")
            (list :label "recursive CTE with SEARCH"
                  :sql "WITH RECURSIVE t (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SEARCH DEPTH FIRST BY n SET ord\nSELECT n FROM t ORDER BY ord"
                  :filter "n > 1"
                  :equal "WITH RECURSIVE t (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SEARCH DEPTH FIRST BY n SET ord\nSELECT * FROM (SELECT n FROM t) AS _clutch_filter WHERE n > 1")
            (list :label "UNION"
                  :sql "(SELECT id FROM a) UNION ALL (SELECT id FROM b)"
                  :filter "id > 10"
                  :matches '("^SELECT \\* FROM (.*UNION ALL.*) AS _clutch_filter"
                             "WHERE id > 10\\'"))
            (list :label "comments and semicolon"
                  :sql "-- head comment\n/* block */\nSELECT id FROM t;"
                  :filter "id > 10"
                  :prefix "SELECT * FROM (SELECT id FROM t) AS _clutch_filter WHERE id > 10"
                  :not-matches '(";\\s-*) AS _clutch_filter"))
            (list :label "unbounded ORDER BY"
                  :sql "SELECT id, name FROM users ORDER BY created_at DESC"
                  :filter "id > 10"
                  :equal "SELECT * FROM (SELECT id, name FROM users) AS _clutch_filter WHERE id > 10")
            (list :label "bounded ORDER BY"
                  :sql "SELECT id, name FROM users ORDER BY created_at DESC LIMIT 10 OFFSET 20"
                  :filter "id > 10"
                  :equal "SELECT * FROM (SELECT id, name FROM users ORDER BY created_at DESC LIMIT 10 OFFSET 20) AS _clutch_filter WHERE id > 10")))
    (ert-info ((format "apply WHERE: %s" (plist-get case :label)))
      (let ((result (clutch-db-apply-where
                     'fake-conn
                     (plist-get case :sql)
                     (plist-get case :filter))))
        (when (plist-get case :equal)
          (should (equal result (plist-get case :equal))))
        (when (plist-get case :prefix)
          (should (string-prefix-p (plist-get case :prefix) result)))
        (dolist (pattern (plist-get case :matches))
          (should (string-match-p pattern result)))
        (dolist (pattern (plist-get case :not-matches))
          (should-not (string-match-p pattern result)))))))

(ert-deftest clutch-test-server-rewritable-result-contract ()
  "Server rewrites should need a simple query of one relation, a CTE included."
  (let ((columns '((:name "id") (:name "name"))))
    (dolist (case
             '(("SELECT id, name FROM t" t)
               ("WITH x AS (SELECT id, name FROM t) SELECT id, name FROM x" t)
               ("WITH x AS (SELECT id, name FROM t ORDER BY id LIMIT 9) SELECT * FROM x ORDER BY id" t)
               ("WITH x AS (SELECT id, name FROM t) SELECT id, name FROM x LIMIT 5" nil)
               ("WITH x AS (SELECT id, name FROM t) SELECT id, max(name) FROM x GROUP BY id" nil)
               ("WITH x AS (SELECT id, name FROM t) SELECT x.id, y.name FROM x JOIN x y ON y.id = x.id" nil)))
      (pcase-let ((`(,sql ,expected) case))
        (ert-info (sql)
          (should (eq (and (clutch--server-rewritable-result-p sql columns) t)
                      expected)))))
    (should-not (clutch--server-rewritable-result-p
                 "WITH x AS (SELECT id, name FROM t) SELECT id, name AS id FROM x"
                 '((:name "id") (:name "id"))))
    (should-not (clutch--server-rewritable-result-p
                 "SELECT id, id + 1 FROM t"
                 '((:name "id") (:name ""))))
    (should-not (clutch--server-rewritable-result-p
                 "SELECT id, name FROM t FOR UPDATE"
                 columns))))

(ert-deftest clutch-test-count-filtered-ordered-query-strips-inner-order-by ()
  "COUNT over filtered SQL should not keep an invalid inner ORDER BY."
  (let* ((filtered (clutch-db-apply-where
                    'fake-conn
                    "SELECT id, name FROM users ORDER BY created_at DESC"
                    "id > 10"))
         (result (clutch-db-build-count-sql 'fake-conn filtered)))
    (should (string-prefix-p
             "SELECT COUNT(*) FROM (SELECT * FROM (SELECT id, name FROM users)"
             result))
    (should-not (string-match-p "ORDER BY created_at" result)))
  (let* ((filtered (clutch-db-apply-where
                    'fake-conn
                    "WITH u AS (SELECT id, name FROM users) SELECT * FROM u ORDER BY name"
                    "id > 10"))
         (result (clutch-db-build-count-sql 'fake-conn filtered)))
    (should (equal result
                   "WITH u AS (SELECT id, name FROM users) SELECT COUNT(*) FROM (SELECT * FROM (SELECT * FROM u) AS _clutch_filter WHERE id > 10) AS _clutch_count"))))

(ert-deftest clutch-test-build-count-sql-rewrites-selects ()
  "Count SQL should wrap supported SELECT shapes while preserving bounds."
  (dolist (case
           (list
            (list :label "limit offset"
                  :sql "SELECT id, name FROM users ORDER BY created_at DESC LIMIT 10 OFFSET 20"
                  :matches '("^SELECT COUNT(\\*) FROM (SELECT id, name FROM users ORDER BY created_at DESC LIMIT 10 OFFSET 20) AS _clutch_count\\'"))
            (list :label "CTE"
                  :sql "WITH x AS (SELECT id FROM t ORDER BY id) SELECT * FROM x ORDER BY id"
                  :matches '("\\`WITH x AS (SELECT id FROM t ORDER BY id) SELECT COUNT(\\*) FROM (SELECT \\* FROM x) AS _clutch_count\\'"))
            (list :label "CTE main with row limit"
                  :sql "WITH x AS (SELECT id FROM t) SELECT * FROM x ORDER BY id LIMIT 5"
                  :matches '("\\`WITH x AS (SELECT id FROM t) SELECT COUNT(\\*) FROM (SELECT \\* FROM x ORDER BY id LIMIT 5) AS _clutch_count\\'"))
            (list :label "DISTINCT"
                  :sql "SELECT DISTINCT user_id FROM visits ORDER BY user_id"
                  :matches '("^SELECT COUNT(\\*) FROM (SELECT DISTINCT user_id FROM visits) AS _clutch_count\\'"))
            (list :label "inner ORDER BY"
                  :sql "SELECT * FROM (SELECT id FROM t ORDER BY created_at DESC) s ORDER BY id"
                  :matches '("SELECT id FROM t ORDER BY created_at DESC"
                             "AS _clutch_count\\'")
                  :not-matches '("ORDER BY id\\s-*) AS _clutch_count\\'"))
            (list :label "UNION top ORDER BY"
                  :sql "(SELECT id FROM a) UNION ALL (SELECT id FROM b) ORDER BY id"
                  :matches '("UNION ALL")
                  :not-matches '("ORDER BY id\\s-*) AS _clutch_count\\'"))
            (list :label "UNION limit offset"
                  :sql "(SELECT id FROM a) UNION ALL (SELECT id FROM b) LIMIT 50 OFFSET 100"
                  :matches '("UNION ALL"
                             "LIMIT 50\\s-+OFFSET 100\\s-*) AS _clutch_count\\'"))
            (list :label "window ORDER BY"
                  :sql "SELECT row_number() OVER (ORDER BY created_at DESC) AS rn FROM t ORDER BY rn LIMIT 5"
                  :matches '("OVER (ORDER BY created_at DESC)"
                             "ORDER BY rn\\s-+LIMIT 5\\s-*) AS _clutch_count\\'"))
            (list :label "trailing semicolon"
                  :sql "SELECT * FROM users;"
                  :matches '("SELECT \\* FROM users")
                  :not-matches '(";\\s-*) AS _clutch_count\\'"))
            (list :label "leading comments"
                  :sql "-- comment\n/* block */\nSELECT id FROM t ORDER BY id"
                  :prefix "SELECT COUNT(*) FROM (SELECT id FROM t)"
                  :not-matches '("ORDER BY id\\s-*) AS _clutch_count\\'"))))
    (ert-info ((format "COUNT rewrite: %s" (plist-get case :label)))
      (let ((result (clutch-db-build-count-sql 'fake-conn
                                                (plist-get case :sql))))
        (when (plist-get case :prefix)
          (should (string-prefix-p (plist-get case :prefix) result)))
        (dolist (pattern (plist-get case :matches))
          (should (string-match-p pattern result)))
        (dolist (pattern (plist-get case :not-matches))
          (should-not (string-match-p pattern result)))))))

(ert-deftest clutch-test-oracle-derived-table-alias-omits-as ()
  "Oracle SQL rewrites should not use AS before derived-table aliases."
  (let ((clutch-connection
         (make-clutch-jdbc-conn :params '(:driver oracle))))
    (should (equal (clutch-db-build-count-sql
                    clutch-connection
                    "SELECT id FROM t FETCH FIRST 50 ROWS ONLY")
                   "SELECT COUNT(*) FROM (SELECT id FROM t FETCH FIRST 50 ROWS ONLY) clutch_count"))
    (should (equal (clutch-db-apply-where clutch-connection
                                          "SELECT * FROM t"
                                          "id = 1")
                   "SELECT * FROM (SELECT * FROM t) clutch_filter WHERE id = 1"))
    (should (equal (clutch-db-build-count-sql
                    clutch-connection
                    "WITH x AS (SELECT id FROM t) SELECT id FROM x")
                   "WITH x AS (SELECT id FROM t) SELECT COUNT(*) FROM (SELECT id FROM x) clutch_count"))))

;;;; SQL parsing — candidate match collection

(ert-deftest clutch-test-skip-literal-or-comment-contract ()
  "Skipping must end exactly after each literal or comment, or at the end."
  (let ((mysql (clutch-db-sql-dialect 'mysql)))
    (dolist (case `(("single quote" "'hello'" nil nil 7)
                    ("escaped quote" "'it''s'" nil nil 7)
                    ("unterminated quote" "'hello" nil nil 6)
                    ("plain sql" "SELECT" nil nil nil)
                    ("line comment before code" "-- comment\ncode" nil nil 11)
                    ("line comment at eof" "-- comment" nil nil 10)
                    ("closed block comment" "/* block */" nil nil 11)
                    ("unterminated block comment" "/* open" nil nil 7)
                    ("double-quoted identifier" "\"User Table\"" nil nil nil)
                    ("backtick identifier" "`user_table`" nil nil nil)
                    ("doubled quote" "'a''b' x" nil nil 6)
                    ("unterminated literal" "'abc" nil nil 4)
                    ("line comment" "-- x\nSELECT" nil nil 5)
                    ("line comment at end" "-- x" nil nil 4)
                    ("block comment" "/* a */b" nil nil 7)
                    ("unterminated block" "/* a" nil nil 4)
                    ("slash star slash" "/*/" nil nil 3)
                    ("backslash escape" "'a\\'b' c" nil ,mysql 6)
                    ("backslash at end" "'a\\" nil ,mysql 3)
                    ("backslash is plain" "'a\\'b' c" nil nil 4)
                    ("doubled double quote" "\"a\"\"b\" c" t nil 6)
                    ("doubled bracket" "[a]]b] c" t nil 6)
                    ("bracket identifier has no backslash escape" "[a\\] c" t ,(clutch-db-sql-dialect 'ms) 4)
                    ("identifier only with flag" "\"a\" c" nil nil nil)
                    ("single dash" "-x" nil nil nil)
                    ("single slash" "/x" nil nil nil)
                    ("code" "x" nil nil nil)))
      (pcase-let ((`(,label ,sql ,identifiers ,dialect ,expected) case))
        (ert-info ((format "case: %s" label))
          (should (equal (clutch-db-sql-skip-literal-or-comment
                          sql 0 identifiers dialect)
                         expected)))))
    ;; Past the end there is nothing to skip.
    (should-not (clutch-db-sql-skip-literal-or-comment "'a'" 3))))

(ert-deftest clutch-test-scan-code-restrictions-agree-with-full-scan ()
  "Restricted scans must visit the same top-level code as a full scan.
The restricted modes jump between structural characters, so every
literal, comment and dialect rule has to keep them in step."
  (let ((corpus
         `(("SELECT 'a;b', \"c;d\", `e;f`, [g;h] FROM t; SELECT (1, (2;3)) ; -- x;\nSELECT /* ; */ 1; select 'it''s;' from u" nil)
           ("SELECT $$a;b$$, $x$c;d$x$; SELECT foo$bar; SELECT $1; SELECT 1" ,(clutch-db-sql-dialect 'postgres))
           ("SELECT $$a;b$$, $x$c;d$x$; SELECT foo$bar; SELECT $1; SELECT 1" nil)
           ("SELECT 'a\\';b' ; SELECT 2; SELECT 'a\\\\'; SELECT 3;" ,(clutch-db-sql-dialect 'mysql))
           ("SELECT 'a\\';b' ; SELECT 2; SELECT 'a\\\\'; SELECT 3;" nil)
           ("SELECT 'abc; SELECT 2" nil)
           ("SELECT /* abc; SELECT 2" nil)
           ("SELECT 1 -- abc; SELECT 2" nil)
           ("SELECT \"a\"\";b\" FROM t; SELECT [a]];b]; SELECT `x``;y`;" nil)
           ("SELECT 1-2, 4/2; SELECT 3 - - 4; SELECT 5 /x/ 6;" nil)
           ("select (a, (b; c), 'd;e') from f -- g;\nwhere h = 1; select 2" nil)))
        (keywords "\\bselect\\b\\|\\bfrom\\b\\|\\bwhere\\b"))
    (cl-flet ((collect (sql start end dialect interest)
                (let (seen)
                  (clutch-db-sql-scan-code
                   sql start end
                   (lambda (pos ch depth) (push (list pos ch depth) seen) nil)
                   dialect interest)
                  (nreverse seen))))
      (dolist (entry corpus)
        (pcase-let* ((`(,sql ,dialect) entry)
                     (len (length sql)))
          (dolist (range (list (cons 0 nil) (cons 7 nil) (cons 0 (/ len 2))))
            (pcase-let* ((`(,start . ,end) range)
                         (full (collect sql start end dialect nil))
                         (matches (clutch-db-sql-code-match-positions
                                   sql start end keywords)))
              (ert-info ((format "sql: %s range: %S" sql range))
                (should (equal (collect sql start end dialect ";(),")
                               (seq-filter (lambda (item)
                                             (memq (nth 1 item) '(?\; ?\( ?\) ?,)))
                                           full)))
                (should (equal (collect sql start end dialect matches)
                               (seq-filter (lambda (item)
                                             (gethash (car item) matches))
                                           full)))))))))))

(ert-deftest clutch-test-blank-line-statement-bounds-contract ()
  "Blank-line bounds should treat whitespace-only lines as separators."
  (dolist (case '(("A\n\nB" 0 (0 . 2))
                  ("A\n\nB" 3 (3 . 4))
                  ("A\n \t\r\nB" 6 (6 . 7))
                  ("A\n \t\r\nB" 3 (0 . 7))
                  ("\nA" 1 (1 . 2))
                  ("A\n" 2 (0 . 2))
                  ("A\n\n\nB" 4 (4 . 5))
                  ("A\r\n\r\nB" 5 (5 . 6))
                  ("A\r\n\r\nB" 0 (0 . 3))
                  ("" 0 (0 . 0))
                  ("\n\n" 2 (2 . 2))
                  ("SELECT 1\n\n  \nSELECT 2\n\nSELECT 3" 15 (13 . 22))))
    (pcase-let ((`(,text ,offset ,expected) case))
      (ert-info ((format "text: %S offset: %d" text offset))
        (should (equal (clutch-db-sql-blank-line-statement-bounds text offset)
                       expected))))))

(ert-deftest clutch-test-db-sql-code-match-positions ()
  "Candidate collection should report every match start with its end.
Structure is not interpreted here; callers confirm depth and literals through
`clutch-db-sql-scan-code'."
  (let* ((sql "SELECT a FROM t WHERE b = 'from x' GROUP  BY a")
         (matches (clutch-db-sql-code-match-positions
                   sql 0 nil "\\bfrom\\b\\|\\bgroup\\s-+by\\b")))
    ;; Case-insensitive, and the literal occurrence is still reported.
    (should (equal (sort (hash-table-keys matches) #'<)
                   (list (string-match "FROM" sql)
                         (string-match "from x" sql)
                         (string-match "GROUP" sql))))
    ;; Values are match ends, so callers can recover the matched text.
    (should (equal (substring sql
                              (string-match "GROUP" sql)
                              (gethash (string-match "GROUP" sql) matches))
                   "GROUP  BY")))
  ;; END excludes a match that would extend past it, and START skips earlier
  ;; matches entirely.
  (let ((sql "FROM a FROM b"))
    (should (equal (hash-table-keys
                    (clutch-db-sql-code-match-positions sql 0 4 "\\bfrom\\b"))
                   '(0)))
    (should (equal (hash-table-keys
                    (clutch-db-sql-code-match-positions sql 0 3 "\\bfrom\\b"))
                   nil))
    (should (equal (hash-table-keys
                    (clutch-db-sql-code-match-positions sql 1 nil "\\bfrom\\b"))
                   '(7)))))

;;;; Completion — SQL keywords

(ert-deftest clutch-test-sql-keyword-completion-contract ()
  "Keyword CAPF should expose candidates, casing, phrases, and exit behavior."
  (dolist (case '(("lower prefix" "sel" ("SELECT"))
                  ("blank" " " nil)))
    (pcase-let ((`(,label ,input ,expected) case))
      (ert-info ((format "basic: %s" label))
        (with-temp-buffer
          (insert input)
          (let ((result (clutch-sql-keyword-completion-at-point)))
            (if expected
                (let ((candidates (clutch-test--completion-candidates result)))
                  (should result)
                  (dolist (candidate expected)
                    (should (member candidate candidates))))
              (should-not result)))))))
  (dolist (case '(("zero-arg function" "cur" "CURRENT_DATABASE()")
                  ("keyword prefix" "sele" "SELECT")))
    (pcase-let ((`(,label ,input ,expected) case))
      (ert-info ((format "installed CAPF: %s" label))
        (with-temp-buffer
          (insert input)
          (let (captured)
            (setq-local completion-at-point-functions nil)
            (clutch--install-completion-capfs)
            (cl-letf ((completion-in-region-function
                       (lambda (start end collection &optional predicate)
                         (setq captured
                               (all-completions
                                (buffer-substring-no-properties start end)
                                collection predicate))
                         t)))
              (should (completion-at-point))
              (should (member expected captured))))))))
  (let ((clutch-sql-completion-case-style 'lower))
    (dolist (case '(("sel" "select" "SELECT")
                    ("gro" "group by" "GROUP BY")))
      (pcase-let ((`(,input ,expected ,rejected) case))
        (ert-info ((format "lowercase style: %s" input))
          (with-temp-buffer
            (insert input)
            (let* ((result (clutch-sql-keyword-completion-at-point))
                   (candidates (clutch-test--completion-candidates result)))
              (should result)
              (should (member expected candidates))
              (should-not (member rejected candidates))))))))
  (dolist (case '(("gro" ("GROUP BY") ("GROUP"))
                  ("ord" ("ORDER BY") ("ORDER"))
                  ("par" ("PARTITION BY") ("PARTITION"))
                  ("pri" ("PRIMARY KEY") ("PRIMARY"))
                  ("for" ("FOREIGN KEY") ("FOREIGN"))
                  ("inn" ("INNER" "INNER JOIN") nil)
                  ("lef" ("LEFT" "LEFT JOIN") nil)
                  ("rig" ("RIGHT" "RIGHT JOIN") nil)
                  ("cro" ("CROSS" "CROSS JOIN") nil)
                  ("uni" ("UNION" "UNION ALL") nil)
                  ("is" ("IS" "IS NULL" "IS NOT NULL") nil)
                  ("not" ("NOT" "NOT NULL") nil)))
    (pcase-let ((`(,prefix ,expected ,rejected) case))
      (ert-info ((format "phrase: %s" prefix))
        (with-temp-buffer
          (insert prefix)
          (let* ((result (clutch-sql-keyword-completion-at-point))
                 (candidates (clutch-test--completion-candidates result)))
            (dolist (candidate expected)
              (should (member candidate candidates)))
            (dolist (candidate rejected)
              (should-not (member candidate candidates))))))))
  (dolist (case '(("plain keyword" "FROM" "FROM" "FROM ")
                  ("function call" "cur" "CURRENT_DATABASE()" "cur")))
    (pcase-let ((`(,label ,input ,accepted ,expected) case))
      (ert-info ((format "exit function: %s" label))
        (with-temp-buffer
          (insert input)
          (let* ((capf (clutch-sql-keyword-completion-at-point))
                 (exit-fn (plist-get (cdddr capf) :exit-function)))
            (funcall exit-fn accepted 'exact)
            (should (equal (buffer-string) expected))))))))

(ert-deftest clutch-test-sql-capfs-precede-late-global-fallbacks ()
  "SQL CAPFs should take priority over generic global fallbacks."
  (let ((fallback (lambda ()
                    (list (point-min) (point)
                          '("select-from-fallback") :exclusive 'no))))
    (unwind-protect
        (with-temp-buffer
          (clutch-mode)
          (insert "sele")
          (add-hook 'completion-at-point-functions fallback)
          (let ((completion-in-region-function
                 (lambda (start end collection &optional predicate)
                   (all-completions
                    (buffer-substring-no-properties start end)
                    collection predicate))))
            (should (equal (completion-at-point) '("SELECT")))))
      (remove-hook 'completion-at-point-functions fallback))))

;;;; Completion — identifiers and columns

(ert-deftest clutch-test-completion-quotes-identifiers-on-acceptance ()
  "Accepted identifiers keep catalog spelling and SQL keywords stay keywords."
  (clutch-test--with-isolated-metadata-caches
    (let* ((conn (make-clutch-test-conn :backend 'pg))
           (schema (make-hash-table :test 'equal)))
      (puthash "users" '("id" "arr" "IndexValue" "UserName" "odd\"name" "select" "SELECT") schema)
      (puthash "User Table" nil schema)
      (puthash conn schema clutch--schema-cache)
      (puthash conn '(:state ready) clutch--schema-status-cache)
      (dolist (case '(("SELECT Us| FROM users" "UserName"
                      "SELECT \"UserName\" FROM users")
                     ("SELECT u.Us| FROM users u" "UserName"
                      "SELECT u.\"UserName\" FROM users u")
                     ("SELECT * FROM Us|" "User Table"
                      "SELECT * FROM \"User Table\"")
                     ("SELECT \"Us|\" FROM users" "UserName"
                      "SELECT \"UserName\" FROM users")
                     ("SELECT \"Us| FROM users" "UserName"
                      "SELECT \"UserName\" FROM users")
                     ("SELECT odd| FROM users" "odd\"name"
                      "SELECT \"odd\"\"name\" FROM users")
                     ("SELECT sele| FROM users" "select"
                      "SELECT \"select\" FROM users")
                     ("SELECT arr[Ind|] FROM users" "IndexValue"
                      "SELECT arr[\"IndexValue\"] FROM users")
                     ("SELECT SEL| FROM users" "SELECT"
                      "SELECT \"SELECT\" FROM users")
                     ("SELECT d.La| FROM (SELECT id AS Label FROM users) d" "Label"
                      "SELECT d.Label FROM (SELECT id AS Label FROM users) d")
                     ("SELECT d.La| FROM (SELECT id AS \"Label\" FROM users) d" "Label"
                      "SELECT d.\"Label\" FROM (SELECT id AS \"Label\" FROM users) d")
                     ("SELECT d.a| FROM (SELECT id AS \"a.b\" FROM users) d" "a.b"
                      "SELECT d.\"a.b\" FROM (SELECT id AS \"a.b\" FROM users) d")
                     ("SELECT d.od| FROM (SELECT id AS \"odd\"\"name\" FROM users) d" "odd\"name"
                      "SELECT d.\"odd\"\"name\" FROM (SELECT id AS \"odd\"\"name\" FROM users) d")
                     ("SELECT d.I| FROM (SELECT ID FROM users) d" "ID"
                      "SELECT d.ID FROM (SELECT ID FROM users) d")
                     ("sele| FROM users" "SELECT" "SELECT FROM users")))
        (ert-info ((format "%S" case))
          (with-temp-buffer
            (clutch-mode)
            (setq-local clutch-connection conn)
            (insert (car case))
            (goto-char (point-min))
            (search-forward "|")
            (delete-char -1)
            (let* ((capf (clutch-completion-at-point))
                   (candidate (cadr case)))
              (should (member candidate (clutch-test--completion-candidates capf)))
              (delete-region (car capf) (cadr capf))
              (insert candidate)
              (funcall (plist-get (cdddr capf) :exit-function) candidate 'finished)
              (should (equal (buffer-string) (nth 2 case))))))))))

(ert-deftest clutch-test-completion-quoted-prefix-reaches-cold-backend ()
  "Quoted prefixes reach a cold Oracle metadata lookup without delimiters."
  (clutch-test--with-isolated-metadata-caches
    (let* ((conn (make-clutch-jdbc-conn :driver 'oracle))
           (schema (make-hash-table :test 'equal)))
      (puthash "users" nil schema)
      (puthash conn schema clutch--schema-cache)
      (puthash conn '(:state ready) clutch--schema-status-cache)
      (with-temp-buffer
        (clutch-mode)
        (setq-local clutch-connection conn)
        (insert "SELECT u.\"\" FROM users u")
        (search-backward "\"")
        (let (requests fail)
          (cl-letf (((symbol-function 'clutch-db-live-p) (lambda (_) t))
                    ((symbol-function 'clutch-jdbc--rpc-async)
                     (lambda (op params done errback &rest _)
                       (should (equal op "search-columns"))
                       (should (equal (alist-get 'table params) "users"))
                       (setq fail errback)
                       (push (cons (alist-get 'prefix params) done) requests))))
            (should-not (clutch-completion-at-point))
            (funcall fail "Temporary metadata error")
            (should-not (clutch-completion-at-point))
            (insert "odd\"\"n")
            (should-not (clutch-completion-at-point))
            (should-not (clutch-completion-at-point))
            (should (equal (mapcar #'car requests) '("odd\"n" "" "")))
            (funcall (cdar requests) '(:columns ((:name "odd\"name"))))
            (funcall (cdr (cadr requests)) '(:columns ((:name "odd\"not_current"))))
            (should (equal (clutch-test--completion-candidates (clutch-completion-at-point))
                           '("odd\"\"name")))
            (should (= (length requests) 3))))))))

(ert-deftest clutch-test-completion-quotes-backend-dialects ()
  "Completion delegates identifier spelling to native and JDBC dialects."
  (require 'mysql)
  (require 'pgsql)
  (require 'clutch-db-mysql)
  (require 'clutch-db-pg)
  (dolist (driver '(mysql pg oracle sqlserver db2 snowflake redshift jdbc clickhouse))
    (clutch-test--with-isolated-metadata-caches
      (let* ((conn (pcase driver
                     ('mysql (make-mysql-conn))
                     ('pg (clutch-db-pg--make-connection))
                     (_ (make-clutch-jdbc-conn :driver driver))))
             (schema (make-hash-table :test 'equal)))
        (puthash "User Table" nil schema)
        (puthash conn schema clutch--schema-cache)
        (puthash conn '(:state ready) clutch--schema-status-cache)
        (with-temp-buffer
          (clutch-mode)
          (setq-local clutch-connection conn)
          (insert "SELECT * FROM Us")
          (let* ((capf (cl-letf (((symbol-function 'clutch-db-live-p)
                                 (lambda (_conn) t))
                                ((symbol-function 'clutch-db-busy-p)
                                 (lambda (_conn) nil)))
                         (clutch-completion-at-point)))
                 (candidate (car (clutch-test--completion-candidates capf))))
            (should (equal candidate "User Table"))
            (delete-region (car capf) (cadr capf))
            (insert candidate)
            (funcall (plist-get (cdddr capf) :exit-function) candidate 'finished)
            (should (equal (buffer-string)
                           (if (memq driver '(mysql clickhouse))
                               "SELECT * FROM `User Table`"
                             "SELECT * FROM \"User Table\"")))))))))

(ert-deftest clutch-test-completion-quotes-sqlite-executable-query ()
  "Completed names with spaces and mixed case execute against real SQLite."
  (skip-unless (sqlite-available-p))
  (clutch-test--with-isolated-metadata-caches
    (let ((conn (clutch-db-sqlite-connect '(:database ":memory:")))
          (schema (make-hash-table :test 'equal)))
      (unwind-protect
          (progn
            (clutch-db-query conn "CREATE TABLE \"User Table\" (\"UserName\" TEXT)")
            (clutch-db-query conn "INSERT INTO \"User Table\" VALUES ('Alice')")
            (puthash "User Table" '("UserName") schema)
            (puthash conn schema clutch--schema-cache)
            (puthash conn '(:state ready) clutch--schema-status-cache)
            (with-temp-buffer
              (clutch-mode)
              (setq-local clutch-connection conn)
              (insert "SELECT * FROM Us")
              (let* ((capf (clutch-completion-at-point))
                     (candidate (car (clutch-test--completion-candidates capf))))
                (delete-region (car capf) (cadr capf))
                (insert candidate)
                (funcall (plist-get (cdddr capf) :exit-function) candidate 'finished))
              (should (equal (buffer-string) "SELECT * FROM \"User Table\""))
              (should (equal (clutch-db-result-rows
                              (clutch-db-query conn (buffer-string)))
                             '(("Alice"))))))
        (clutch-db-disconnect conn)))))

(ert-deftest clutch-test-completion-at-point-keyword-phrase-exit-inserts-space ()
  "Connection-aware completion should space accepted keyword phrases."
  (with-temp-buffer
    (insert "select * from users gro")
    (let ((schema (make-hash-table :test 'equal))
          (clutch-connection 'fake))
      (puthash "users" '("id") schema)
      (cl-letf (((symbol-function 'clutch--schema-for-connection)
                 (lambda (&optional _conn) schema))
                ((symbol-function 'clutch-db-busy-p)
                 (lambda (_conn) nil))
                ((symbol-function 'clutch-db-completion-sync-columns-p)
                 (lambda (_conn) t)))
        (let* ((capf (clutch-completion-at-point))
               (exit-fn (plist-get (cdddr capf) :exit-function)))
          (delete-region (car capf) (cadr capf))
          (insert "GROUP BY")
          (funcall exit-fn "GROUP BY" 'finished)
          (should (equal (buffer-string)
                         "select * from users GROUP BY ")))))))

(ert-deftest clutch-test-native-sql-capf-defers-uncached-column-metadata ()
  "CAPF should defer uncached columns when the adapter supports it."
  (clutch-test--with-isolated-metadata-caches
    (let ((schema (make-hash-table :test 'equal))
          (clutch-connection nil)
          (deferred-requests 0))
      (puthash "users" nil schema)
      (with-temp-buffer
        (clutch-mode)
        (setq-local clutch-connection 'fake-conn)
        (insert "select nam from users")
        (goto-char (point-min))
        (search-forward "nam")
        (cl-letf (((symbol-function 'clutch--schema-for-connection)
                   (lambda (&optional _conn) schema))
                  ((symbol-function 'clutch-db-completion-deferred-columns-p)
                   (lambda (_conn) t))
                  ((symbol-function 'clutch-db-busy-p)
                   (lambda (_conn) nil))
                  ((symbol-function 'clutch-db-live-p)
                   (lambda (_conn) t))
                  ((symbol-function 'clutch--ensure-columns)
                   (lambda (&rest _args)
                     (ert-fail
                      "uncached native completion called synchronous column metadata")))
                  ((symbol-function 'clutch-db-list-columns)
                   (lambda (&rest _args)
                     (ert-fail
                      "uncached native completion called synchronous column listing")))
                  ((symbol-function 'clutch-db-list-columns-async)
                   (lambda (_conn table _callback &optional _errback)
                     (should (equal table "users"))
                     (cl-incf deferred-requests)
                     t)))
          (should-not (completion-at-point))
          (should (= deferred-requests 1))
          (puthash "users" '("name" "id") schema)
          (with-temp-buffer
            (clutch-mode)
            (setq-local clutch-connection 'fake-conn)
            (insert "select nam from users")
            (goto-char (point-min))
            (search-forward "nam")
            (let (captured)
              (cl-letf ((completion-in-region-function
                         (lambda (start end collection &optional predicate)
                           (setq captured
                                 (all-completions
                                  (buffer-substring-no-properties start end)
                                  collection predicate))
                           t)))
                (should (completion-at-point)))
              (should (equal captured '("name")))
              (should (= deferred-requests 1)))))))))

(ert-deftest clutch-test-native-sql-capf-does-not-cache-unknown-table ()
  "Native SQL CAPF should not turn a parsed typo into a cached table."
  (clutch-test--with-isolated-metadata-caches
    (let* ((conn 'fake-conn)
           (schema (make-hash-table :test 'equal))
           (missing (make-symbol "missing")))
      (puthash "users" nil schema)
      (puthash conn schema clutch--schema-cache)
      (with-temp-buffer
        (clutch-mode)
        (setq-local clutch-connection conn)
        (insert "select * from typo_table where nam")
        (goto-char (point-min))
        (search-forward "nam")
        (cl-letf (((symbol-function 'clutch-db-completion-deferred-columns-p)
                   (lambda (_conn) t))
                  ((symbol-function 'clutch-db-live-p)
                   (lambda (_conn) t))
                  ((symbol-function 'clutch-db-busy-p)
                   (lambda (_conn) nil))
                  ((symbol-function 'clutch-db-list-columns-async)
                   (lambda (_conn table callback &optional _errback)
                     (should (equal table "typo_table"))
                     (funcall callback nil)
                     'fake-timer)))
          (completion-at-point)
          (should (eq (gethash "typo_table" schema missing) missing)))))))

(ert-deftest clutch-test-native-sql-capf-does-not-retry-failed-column-load ()
  "Native SQL CAPF should leave failed metadata idle until schema refresh."
  (clutch-test--with-isolated-metadata-caches
    (let* ((conn 'fake-conn)
           (schema (make-hash-table :test 'equal))
           (requests 0))
      (puthash "users" nil schema)
      (puthash conn schema clutch--schema-cache)
      (with-temp-buffer
        (clutch-mode)
        (setq-local clutch-connection conn)
        (insert "select * from users where nam")
        (goto-char (point-min))
        (search-forward "nam")
        (cl-letf (((symbol-function 'clutch-db-completion-deferred-columns-p)
                   (lambda (_conn) t))
                  ((symbol-function 'clutch-db-live-p)
                   (lambda (_conn) t))
                  ((symbol-function 'clutch-db-busy-p)
                   (lambda (_conn) nil))
                  ((symbol-function 'clutch-db-list-columns-async)
                   (lambda (_conn table _callback &optional errback)
                     (should (equal table "users"))
                     (cl-incf requests)
                     (funcall errback "permission denied")
                     'fake-timer)))
          (completion-at-point)
          (completion-at-point)
          (should (= requests 1)))))))

(ert-deftest clutch-test-completion-at-point-uses-current-columns-at-empty-sql-slots ()
  "CAPF should complete visible columns at empty SQL expression positions."
  (dolist (sql '("select | from users u join orders o on u.id = o.user_id"
                 "select count(|) from users u join orders o on u.id = o.user_id"
                 "select * from users u join orders o on u.id = o.user_id where |"
                 "select * from users u join orders o on u.id = o.user_id group by |"
                 "select * from users u join orders o on u.id = o.user_id order by |"
                 "select * from users u join orders o on |"))
    (with-temp-buffer
      (clutch-mode)
      (insert sql)
      (goto-char (point-min))
      (search-forward "|")
      (delete-char -1)
      (let ((schema (make-hash-table :test 'equal))
            (clutch-connection 'fake)
            captured
            annotation-function)
        (puthash "users" '("id" "name") schema)
        (puthash "orders" '("id" "user_id") schema)
        (cl-letf (((symbol-function 'clutch--schema-for-connection)
                   (lambda (&optional _conn) schema))
                  ((symbol-function 'clutch-db-busy-p)
                   (lambda (_conn) nil))
                  ((symbol-function 'clutch-db-completion-sync-columns-p)
                   (lambda (_conn) t))
                  (completion-in-region-function
                   (lambda (_start _end collection &optional predicate)
                     (setq captured (all-completions "" collection predicate)
                           annotation-function
                           (plist-get completion-extra-properties
                                     :annotation-function))
                     t)))
          (let* ((capf (clutch-completion-at-point))
                 (props (nthcdr 3 capf))
                 (annotation-function (plist-get props :annotation-function)))
            (should capf)
            (should (equal (all-completions "" (nth 2 capf)
                                            (plist-get props :predicate))
                           '("u.id" "u.name" "o.id" "o.user_id")))
            (should annotation-function)
            (should (equal (substring-no-properties
                            (funcall annotation-function "u.id"))
                           "  u (users)")))
          (let ((command (local-key-binding (kbd "C-c TAB"))))
            (let ((this-command command))
              (call-interactively command)))
          (should (equal captured '("u.id" "u.name" "o.id" "o.user_id")))
          (should annotation-function)
          (should (equal (substring-no-properties
                          (funcall annotation-function "u.id"))
                         "  u (users)")))))))

(ert-deftest clutch-test-completion-at-point-follows-query-scope ()
  "Column candidates follow the query and its enclosing aliases at point."
  (require 'pgsql)
  (require 'clutch-db-pg)
  (require 'clutch-db-jdbc)
  (dolist (case '(("select sum(|) from users u union all select id from orders o"
                   ("id" "name"))
                  ("select id from users u union all select id from orders o where |"
                   ("id" "user_id"))
                  ("select sum(|) from users u where exists (select 1 from orders o)"
                   ("id" "name"))
                  ("select sum(|) from users union all select id from orders union all select id from products union all select id from logs"
                   ("id" "name"))
                  ("select coalesce(/* note */ |) from users u" ("id" "name"))
                  ("select coalesce('fallback' |) from users u" nil)
                  ("select 'x' | from users u" nil)
                  ("select count(u.|) from users u join orders o on u.id = o.user_id" ("id" "name"))
                  ("select u.id from users u join orders o on u.id = o.user_id group by u.id having sum(u.|) > 0" ("id" "name"))
                  ("select u.id from users u join orders o on u.id = o.user_id order by to_char(u.|)" ("id" "name"))
                  ("select u.id from users u where exists (select 1 from orders o where o.user_id = u.|)"
                   ("id" "name"))
                  ("select u.id from users u where exists (select 1 from orders u where u.|)"
                   ("id" "user_id"))
                  ("select u.id from users u where exists (select 1 from orders o where o.id = x.|) and exists (select 1 from users x)"
                   nil)
                  ("select users.id from orders users where exists (select 1 from users u where u.id = users.|)"
                   ("id" "user_id"))
                  ("select d.uid from (select id as uid from users) d where exists (select 1 from orders o where o.id = d.|)"
                   ("uid"))
                  ;; The alias written the same way wins.
                  ("select \"U\".| from users u join orders \"U\" on true"
                   ("id" "user_id"))
                  ("select u.| from users u join orders \"U\" on true"
                   ("id" "name"))
                  ;; A backend that keeps the case of unquoted names, the
                  ;; default, compares names regardless of case.
                  ("select \"U\".| from users u" ("id" "name"))
                  ;; PostgreSQL folds u to lower case, so "U" is not u,
                  ;; over JDBC too; Oracle folds it to upper case.
                  ("select 1 from users \"U\" where exists (select 1 from orders u where \"U\".|)"
                   ("id" "name") pg)
                  ("select 1 from users \"U\" where exists (select 1 from orders u where \"U\".|)"
                   ("id" "name") jdbc-pg)
                  ("select 1 from users \"U\" where exists (select 1 from orders u where \"U\".|)"
                   ("id" "user_id") oracle)
                  ;; Snowflake keeps the case of quoted names.
                  ("select \"u\".id from users \"u\" where exists (select 1 from orders \"U\" where \"u\".|)"
                   ("id" "name") snowflake)
                  ("select \"U\".| from users u" nil pg)))
    (pcase-let ((`(,sql ,expected ,backend) case))
      (ert-info ((format "sql: %s" sql))
        (with-temp-buffer
          (clutch-mode)
          (insert sql)
          (goto-char (point-min))
          (search-forward "|")
          (delete-char -1)
          (let ((schema (make-hash-table :test 'equal))
                (clutch-connection
                 (pcase backend
                   ('pg (clutch-db-pg--make-connection))
                   ('jdbc-pg (make-clutch-jdbc-conn
                              :params '(:url "jdbc:postgresql://db/app")))
                   ('oracle (make-clutch-jdbc-conn :driver 'oracle))
                   ('snowflake (make-clutch-jdbc-conn :driver 'snowflake))
                   (_ 'fake))))
            (puthash "users" '("id" "name") schema)
            (puthash "orders" '("id" "user_id") schema)
            (puthash "products" '("id" "sku") schema)
            (puthash "logs" '("id" "message") schema)
            (cl-letf (((symbol-function 'clutch--schema-for-connection)
                       (lambda (&optional _conn) schema))
                      ((symbol-function 'clutch-db-busy-p)
                       (lambda (_conn) nil))
                      ((symbol-function 'clutch-db-completion-sync-columns-p)
                       (lambda (_conn) t)))
              (let ((capf (clutch-completion-at-point)))
                (should (equal (and capf (clutch-test--completion-candidates capf))
                               expected))))))))))

(ert-deftest clutch-test-complete-at-point-keeps-empty-column-completion-active ()
  "Manual empty-column completion should keep its completion region valid."
  (with-temp-buffer
    (clutch-mode)
    (insert "select  from users")
    (goto-char (point-min))
    (search-forward "select ")
    (let ((schema (make-hash-table :test 'equal))
          (clutch-connection 'fake)
          completion-predicate)
      (puthash "users" '("id" "name") schema)
      (cl-letf (((symbol-function 'clutch--schema-for-connection)
                 (lambda (&optional _conn) schema))
                ((symbol-function 'clutch-db-busy-p)
                 (lambda (_conn) nil))
                ((symbol-function 'clutch-db-completion-sync-columns-p)
                 (lambda (_conn) t))
                (completion-in-region-function
                 (lambda (_start _end _collection &optional _predicate)
                   (setq completion-predicate
                         completion-in-region-mode-predicate)
                   t)))
        (call-interactively #'clutch-complete-at-point)
        (should completion-predicate)
        (should (funcall completion-predicate))))))

(ert-deftest clutch-test-insert-completion-at-point-uses-enum-candidates ()
  "Insert buffer completion should return enum candidates for the current field."
  (clutch-test--with-isolated-metadata-caches
    (let ((conn (make-clutch-test-conn
                 :table "shipping_incidents"
                 :columns '((:name "severity" :type "enum('low','medium','high','critical')")
                            (:name "is_ship_blocked" :type "tinyint(1)")
                            (:name "owner" :type "varchar(255)")))))
      (clutch-test--with-insert-result-buffer result-buf
          (:connection conn
           :columns '("severity" "is_ship_blocked" "owner")
           :column-defs '((:name "severity" :type-category text)
                          (:name "is_ship_blocked" :type-category numeric)
                          (:name "owner" :type-category text))
           :source-table "shipping_incidents")
        (clutch-test--with-pop-to-buffer-capture insert-buf
          (clutch-result-insert--open-buffer
           "shipping_incidents" result-buf '(("owner" . "alice")))
          (with-current-buffer insert-buf
            (clutch-test--goto-insert-field-value "severity" t)
            (pcase-let ((`(,beg ,end ,candidates . ,_)
                         (clutch-result-insert-completion-at-point)))
              (should (= beg end))
              (should (equal candidates '("low" "medium" "high" "critical"))))
            (clutch-test--goto-insert-field-value "is_ship_blocked" t)
            (pcase-let ((`(,_beg ,_end ,candidates . ,_)
                         (clutch-result-insert-completion-at-point)))
              (should (equal candidates '("0" "1"))))
            (clutch-test--goto-insert-field-value "owner" t)
            (should-not (clutch-result-insert-completion-at-point))))))))

(ert-deftest clutch-test-insert-complete-field-falls-back-to-completing-read ()
  "Insert completion command should fall back when CAPF does not handle it."
  (clutch-test--with-isolated-metadata-caches
    (let ((conn (make-clutch-test-conn
                 :table "shipping_incidents"
                 :columns '((:name "severity" :type "enum('low','medium','high','critical')"))))
          completion-called)
      (clutch-test--with-insert-result-buffer result-buf
          (:connection conn
           :columns '("severity")
           :column-defs '((:name "severity" :type-category text))
           :source-table "shipping_incidents")
        (clutch-test--with-pop-to-buffer-capture insert-buf
          (cl-letf (((symbol-function 'completion-at-point) (lambda () nil))
                    ((symbol-function 'completing-read)
                     (lambda (&rest _args)
                       (setq completion-called t)
                       "critical")))
            (clutch-result-insert--open-buffer "shipping_incidents" result-buf)
            (with-current-buffer insert-buf
              (clutch-test--goto-insert-field-value "severity")
              (clutch-result-insert-complete-field)
              (should completion-called)
              (should (equal
                       (plist-get (clutch-result-insert--field-state "severity")
                                  :value)
                       "critical")))))))))

(ert-deftest clutch-test-complete-field-propagates-capf-errors ()
  "Edit and insert completion commands should not swallow CAPF failures."
  (dolist (case '((edit clutch-result-edit-complete-field)
                  (insert clutch-result-insert-complete-field)))
    (pcase-let ((`(,mode ,command) case))
      (ert-info ((format "mode: %s" mode))
        (with-temp-buffer
          (pcase mode
            ('edit
             (setq-local clutch-result-edit--column-name "severity")
             (clutch--result-edit-mode 1))
            ('insert
             (insert "severity: \n")
             (clutch--result-insert-major-mode)
             (clutch-test--goto-insert-field-value "severity")))
          (cl-letf (((symbol-function 'completion-at-point)
                     (lambda ()
                       (error "CAPF boom"))))
            (should-error (funcall command) :type 'error)))))))

(ert-deftest clutch-test-completion-capf-real-sqlite-workflow ()
  "Exercise the installed SQL CAPFs against real SQLite metadata."
  (clutch-test--with-isolated-metadata-caches
    (clutch-test--with-sqlite-connection conn
      (let ((schema (make-hash-table :test 'equal)))
        (dolist (ddl '("create table users (id integer, name text)"
                       "create table posts (id integer, title text)"
                       "create table orders (order_id integer, user_id integer)"
                       "create table user_roles (id integer)"
                       "create table xaccounts (id integer)"
                       "create table APP_CONFIG (CONFIG_ID integer, CONFIG_NAME text)"))
          (clutch-db-query conn ddl))
        (dolist (table '("users" "posts" "orders" "user_roles"
                         "xaccounts" "APP_CONFIG"))
          (puthash table (clutch-db-list-columns conn table) schema))
        (dolist (table '("orders" "xaccounts"))
          (puthash table nil schema))
        (puthash conn schema clutch--schema-cache)
        (puthash conn '(:state ready) clutch--schema-status-cache)
        (dolist (case
                 '((short "x" nil preserve (:exact ("xaccounts")) nil)
                   (no-from "select * from users;\nselect users" nil preserve
                            (:exact ("users")) nil)
                   (no-source "select user_r" nil preserve
                              (:exact ("user_roles")) nil)
                   (from "select * from or" nil preserve
                         (:exact ("orders")) nil)
                   (qualified
                    "select * from users u join posts p on u."
                    nil preserve (:exact ("id" "name")) t)
                   (keyword "sele from users" "sele" preserve
                            (:members ("SELECT")) nil)
                   (cache-miss
                    "select ord from users join orders on users.id = orders.user_id"
                    "ord" preserve (:members ("ORDER BY" "order_id")) nil)
                   (lowercase "select con from APP_CONFIG" "con" lower
                              (:members ("concat" "constraint" "CONFIG_ID" "CONFIG_NAME")
                                        :absent ("config_id" "config_name"))
                              nil)))
          (pcase-let ((`(,label ,sql ,needle ,style ,expected ,company) case))
            (ert-info ((format "case: %s" label))
              (with-temp-buffer
                (clutch-mode)
                (setq-local clutch-connection conn)
                (insert sql)
                (if needle
                    (progn
                      (goto-char (point-min))
                      (search-forward needle))
                  (goto-char (point-max)))
                (let* ((clutch-sql-completion-case-style style)
                       (captured nil)
                       (completion-in-region-function
                        (lambda (start end collection &optional predicate)
                          (setq captured
                                (all-completions
                                 (buffer-substring-no-properties start end)
                                 collection predicate))
                          t)))
                  (should (completion-at-point))
                  (if-let* ((exact (plist-get expected :exact)))
                      (should (equal captured exact))
                    (dolist (candidate (plist-get expected :members))
                      (should (member candidate captured))))
                  (dolist (candidate (plist-get expected :absent))
                    (should-not (member candidate captured)))
                  (when company
                    (should
                     (eq (plist-get (nthcdr 3 (clutch-completion-at-point))
                                    :company-prefix-length)
                         t))))))))
        (should-not (gethash "xaccounts" schema))
        (should (equal (gethash "orders" schema) '("order_id" "user_id")))))))

(ert-deftest clutch-test-completion-backend-source-effect-matrix ()
  "Keep cached, direct-table, and direct-column completion sources distinct."
  (clutch-test--with-isolated-metadata-caches
    (let* ((conn (make-clutch-jdbc-conn :driver 'oracle))
           (schema (make-hash-table :test 'equal))
           table-rpc-result table-rpc-prefixes column-rpc-calls)
      (puthash conn schema clutch--schema-cache)
      (cl-letf (((symbol-function 'clutch-db-live-p) (lambda (_conn) t))
                ((symbol-function 'clutch-db-completion-prefix-fetcher)
                 (lambda (_conn)
                   (lambda (_conn table prefix done _fail)
                     (if table
                         (progn
                           (push (cons table prefix) column-rpc-calls)
                           (funcall done (pcase table
                                           ("APP_CONFIG" '("CONFIG_ID" "CONFIG_NAME"))
                                           ("APP_LOG" '("PAYLOAD")))))
                       (push prefix table-rpc-prefixes)
                       (funcall done table-rpc-result))
                     t)))
                ((symbol-function 'clutch--ensure-columns)
                 (lambda (&rest _args)
                   (ert-fail "sync-disabled completion must not ensure columns"))))
              (dolist (case
                       '((ready-hit "select * from us" "USERS" ready nil
                                    ("USERS") nil)
                         (ready-miss "select * from or" "AUDIT_LOG" ready
                                     ("ORDERS") ("ORDERS") "or")
                         (stale-cache "select * from us" "USERS_OLD" stale
                                      ("USERS_NEW")
                                      ("USERS_NEW" "USERS_OLD") "us")))
                (pcase-let ((`(,label ,sql ,cached-table ,state ,rpc-result
                                      ,expected ,rpc-prefix) case))
                  (ert-info ((format "case: %s" label))
                    (clrhash schema)
                    (puthash cached-table nil schema)
                    (puthash conn (list :state state) clutch--schema-status-cache)
                    (setq table-rpc-result rpc-result
                          table-rpc-prefixes nil)
                    (with-temp-buffer
                      (clutch-mode)
                      (setq-local clutch-connection conn)
                      (insert sql)
                      (goto-char (point-max))
                      (let* ((capf (clutch-completion-at-point))
                             (candidates (clutch-test--completion-candidates capf)))
                        (should capf)
                        (should (equal candidates expected))
                        (if rpc-prefix
                            (should (equal table-rpc-prefixes
                                           (list rpc-prefix)))
                          (should-not table-rpc-prefixes)))))))
              (clrhash schema)
              (puthash "APP_CONFIG" nil schema)
              (puthash "APP_LOG" nil schema)
              (puthash conn '(:state ready) clutch--schema-status-cache)
              (setq table-rpc-prefixes nil column-rpc-calls nil)
              (with-temp-buffer
                (clutch-mode)
                (setq-local clutch-connection conn)
                (insert "select u.con from APP_CONFIG u join APP_LOG p on u.id = p.config_id")
                (goto-char (point-min))
                (search-forward "con")
                (let* ((capf (clutch-completion-at-point))
                       (candidates (clutch-test--completion-candidates capf)))
                  (should capf)
                  (dolist (candidate '("CONFIG_ID" "CONFIG_NAME"))
                    (should (member candidate candidates)))
                  (dolist (candidate '("PAYLOAD" "APP_CONFIG" "APP_LOG"))
                    (should-not (member candidate candidates)))
                  (should-not table-rpc-prefixes)
                  (should (equal column-rpc-calls
                                 '(("APP_CONFIG" . "con"))))))))))

(ert-deftest clutch-test-completion-oracle-i18n-fails-soft-once ()
  "Oracle i18n completion errors should warn once and remain non-fatal."
  (clutch-test--with-isolated-metadata-caches
    (let ((conn (make-clutch-db-sqlite-conn))
          (clutch--oracle-i18n-warning-shown nil)
          warned)
      (with-temp-buffer
        (clutch-mode)
        (setq-local clutch-connection conn)
        (insert "select * from app_")
        (goto-char (point-max))
        (cl-letf (((symbol-function 'clutch-db-complete-tables)
                   (lambda (_conn _prefix)
                     (signal
                      'clutch-db-error
                      '("Non supported character set (add orai18n.jar in your classpath): ZHS16GBK"))))
                  ((symbol-function 'message)
                   (lambda (format-string &rest args)
                     (setq warned (apply #'format format-string args)))))
          (should-not (clutch-completion-at-point))
          (should (string-match-p "orai18n.jar" warned))
          (setq warned nil)
          (should-not (clutch-completion-at-point))
          (should-not warned))))))

;;;; Eldoc — schema and column info

(ert-deftest clutch-test-eldoc-limits-column-lookups ()
  "Table summaries, short symbols and broad joins bound automatic lookups."
  (clutch-test--with-isolated-metadata-caches
    (with-temp-buffer
      (clutch-mode)
      (let* ((conn (make-clutch-test-conn))
             (schema (make-hash-table :test 'equal))
             requests)
        (setq-local clutch-connection conn)
        (puthash conn schema clutch--schema-cache)
        (dolist (table '("users" "a" "b" "c" "d"))
          (puthash table nil schema))
        (cl-letf (((symbol-function 'clutch-db-list-columns-async)
                   (lambda (_conn table callback &rest _)
                     (push table requests)
                     (funcall callback '("id"))
                     t)))
          (dolist (sql '("SELECT i FROM users"
                         "SELECT id FROM a JOIN b JOIN c JOIN d"))
            (erase-buffer)
            (insert sql)
            (goto-char 8)
            (should-not (clutch--eldoc-function)))
          (erase-buffer)
          (insert "SELECT id FROM users")
          (goto-char 8)
          (cl-letf (((symbol-function 'clutch-db-completion-sync-columns-p) #'ignore))
            (should-not (clutch--eldoc-function)))
          (should-not requests)
          (erase-buffer)
          (clutch--set-table-metadata conn (clutch--table-comment-key conn "users")
                                      :comment "User accounts")
          (insert "SELECT * FROM test.users")
          (search-backward "test")
          (should (string-match-p "users" (clutch--eldoc-function)))
          (should (string-match-p "1 col" (clutch--eldoc-function)))
          (should (equal requests '("users"))))))))

(ert-deftest clutch-test-eldoc-effect-and-public-entry-contract ()
  "Cold column help arrives only at the position that requested it."
  (clutch-test--with-isolated-metadata-caches
    (let ((conn (make-clutch-test-conn))
          (schema (make-hash-table :test 'equal))
          (clutch--metadata-state-changed-hook '(clutch--eldoc-metadata-ready))
          reply requests docs)
      (cl-letf (((symbol-function 'clutch-db-list-columns-async)
                 (lambda (_conn table callback &rest _)
                   (push table requests)
                   (setq reply callback)
                   t))
                ((symbol-function 'clutch-db-list-columns)
                 (lambda (&rest _) (ert-fail "Synchronous Eldoc column lookup"))))
        (save-window-excursion
          (with-temp-buffer
            (switch-to-buffer (current-buffer))
            (clutch-mode)
            (setq-local clutch-connection conn)
            (puthash conn schema clutch--schema-cache)
            (dolist (table '("orders" "users"))
              (puthash table nil schema)
              (clutch--set-table-metadata
               conn table :column-details '((:name "id" :type "bigint"))))
            (insert "SELECT\n id FROM orders;\n"
                    "SELECT u.ID FROM a JOIN b JOIN c JOIN users u ON c.id=u.id")
            (goto-char (point-min))
            (search-forward "id")
            (clutch--eldoc-function (lambda (doc) (push doc docs)))
            (should (equal requests '("orders")))
            (search-forward "u.ID")
            (funcall reply '("id"))
            (should-not docs)
            (clutch--eldoc-function (lambda (doc) (push doc docs)))
            (clutch--eldoc-function (lambda (doc) (push doc docs)))
            (should (equal requests '("users" "orders")))
            (funcall reply '("id"))
            (should (= (length docs) 1))
            (should (string-match-p "users\\.id  bigint" (car docs)))
            (should (equal (clutch--eldoc-function) (car docs)))))))))

(ert-deftest clutch-test-eldoc-and-completion-stay-off-a-reserved-connection ()
  "Eldoc and completion leave a connection that foreground work holds alone.
Between the statements of a batch the backend is idle, so the backend's busy
flag alone let their synchronous queries in, and the batch's next statement
then failed with \"Connection busy\"."
  (clutch-test--with-isolated-metadata-caches
    (let ((clutch-db--foreground-connections (make-hash-table :test 'eq))
          (schema (make-hash-table :test 'equal))
          queries)
      (puthash "users" nil schema)
      (cl-letf (((symbol-function 'clutch--schema-for-connection)
                 (lambda (&optional _conn) schema))
                ((symbol-function 'clutch-db-busy-p) #'ignore)
                ((symbol-function 'clutch-db-live-p) (lambda (_conn) t))
                ((symbol-function 'clutch-db-completion-sync-columns-p)
                 (lambda (_conn) t))
                ((symbol-function 'clutch-db-database) (lambda (_conn) "testdb"))
                ((symbol-function 'clutch-db-symbol-help-async)
                 (lambda (_conn symbol &optional _cb) (push (list 'help symbol) queries) nil))
                ((symbol-function 'clutch--ensure-columns)
                 (lambda (_conn _schema table)
                   (push (list 'columns table) queries)
                   '("name")))
                ((symbol-function 'clutch--ensure-columns-async)
                 (lambda (_conn _schema table &optional _async-only)
                   (push (list 'columns-async table) queries)))
                ((symbol-function 'clutch-db-complete-tables)
                 (lambda (_conn prefix) (push (list 'tables prefix) queries) nil)))
        (with-temp-buffer
          (clutch-mode)
          (insert "SELECT na FROM users")
          (setq-local clutch-connection 'fake)
          (goto-char 10)
          (clutch-db--reserve-connection 'fake)
          (clutch--eldoc-function)
          (clutch-completion-at-point)
          (should-not queries)
          (clutch-db--release-connection 'fake)
          (clutch--eldoc-function)
          (should queries))
        (with-temp-buffer
          (clutch-mode)
          (insert "SELECT * FROM zz")
          (setq-local clutch-connection 'fake)
          (setq queries nil)
          (clutch-db--reserve-connection 'fake)
          (clutch-completion-at-point)
          (should-not queries)
          (clutch-db--release-connection 'fake)
          (clutch-completion-at-point)
          (should (equal queries '((tables "zz")))))))))

;;;; Xref — alias jump

(ert-deftest clutch-test-xref-alias-jump-contract ()
  "Alias xref should jump to the scoped source alias definition."
  (dolist (case
           (list
            (list :label "SQLite UPDATE target" :sql "UPDATE OR IGNORE aux.users AS u SET id = u.id"
                  :needle "u.id" :id "u" :before "AS " :char ?u)
            (list :label "where alias"
                  :sql "SELECT u.* FROM users u WHERE u.id = 1"
                  :needle "u.id"
                  :cached t
                  :id "u"
                  :before "users "
                  :char ?u)
            (list :label "qualified field"
                  :sql "SELECT u.name FROM users u"
                  :needle "u.name"
                  :offset 2
                  :cached t
                  :id "u"
                  :before "users "
                  :char ?u)
            (list :label "join alias"
                  :sql "SELECT o.total FROM users u JOIN orders o ON o.uid = u.id"
                  :needle "o.total"
                  :cached t
                  :id "o"
                  :before "orders "
                  :char ?o)
            (list :label "join alias after an unaliased table"
                  :sql "SELECT o.total FROM users JOIN orders o ON o.uid = users.id"
                  :needle "o.total"
                  :cached t
                  :id "o"
                  :before "orders "
                  :char ?o)
            (list :label "comma-separated sources"
                  :sql (concat "SELECT a.col1, b.col2 FROM schema1.table1 a, "
                               "schema2.table2 b WHERE a.id = b.id")
                  :needle "b.id"
                  :cached t
                  :id "b"
                  :before "schema2.table2 "
                  :char ?b)
            (list :label "comma-separated sources with AS"
                  :sql "SELECT x.n FROM users AS u, orders AS x WHERE x.uid = u.id"
                  :needle "x.n"
                  :cached t
                  :id "x"
                  :before "orders AS "
                  :char ?x)
            (list :label "derived table alias"
                  :sql (concat "SELECT a.col1, b.col2 FROM schema1.table1 a "
                               "INNER JOIN (SELECT * FROM schema2.table2) b "
                               "ON a.id = b.id")
                  :needle "b.id"
                  :cached t
                  :id "b"
                  :before "schema2.table2) "
                  :char ?b)
            (list :label "derived table with a parenthesis in a quoted name"
                  :sql "SELECT d.id FROM (SELECT \"odd)name\" AS id FROM users) d"
                  :needle "d.id"
                  :id "d"
                  :before "users) "
                  :char ?d)
            (list :label "derived table with an opening parenthesis in a quoted name"
                  :sql "SELECT d.id FROM (SELECT \"odd(name\" AS id FROM users) d"
                  :needle "d.id"
                  :id "d"
                  :before "users) "
                  :char ?d)
            (list :label "derived table alias with AS"
                  :sql (concat "SELECT d.n FROM (SELECT count(*) n FROM orders) "
                               "AS d")
                  :needle "d.n"
                  :id "d"
                  :before ") AS "
                  :char ?d)
            (list :label "union branch with cache"
                  :sql "SELECT a.id FROM users a\nUNION ALL\nSELECT a.id FROM orders a"
                  :pre-needle "UNION ALL\n"
                  :needle "a.id"
                  :cached t
                  :id "a"
                  :before "orders "
                  :char ?a)
            (list :label "alias inside function call"
                  :sql (concat "SELECT SUM(opd.goods_num) FROM\n"
                               "    order_plan_detail opd WHERE opd.id = 1")
                  :needle "SUM(opd"
                  :offset 4
                  :id "opd"
                  :text "opd"
                  :before "order_plan_detail ")
            (list :label "multiline FROM"
                  :sql (concat
                        "SELECT\n"
                        "    opd.goods_num\n"
                        "FROM\n"
                        "    order_plan_detail opd\n"
                        "    LEFT JOIN order_plan op ON op.plan_id = opd.plan_id\n"
                        "WHERE\n"
                        "    opd.plan_id = 1")
                  :needle "opd.plan_id"
                  :id "opd"
                  :text "opd"
                  :before "order_plan_detail "
                  :char ?o)
            (list :label "no schema cache"
                  :sql "SELECT u.name FROM users u WHERE u.id = 1"
                  :needle "u.id"
                  :connection-alive nil
                  :id "u"
                  :before "users "
                  :char ?u)
            (list :label "no schema cache union branch"
                  :sql "SELECT a.id FROM users a\nUNION ALL\nSELECT a.id FROM orders a"
                  :pre-needle "UNION ALL\n"
                  :needle "a.id"
                  :id "a"
                  :before "orders "
                  :char ?a)
            (list :label "alias of a middle query, not the outer one"
                  :sql (concat "SELECT 1 FROM users u WHERE EXISTS "
                               "(SELECT 1 FROM orders u WHERE EXISTS "
                               "(SELECT 1 FROM items i WHERE i.oid = u.id))")
                  :needle "u.id"
                  :id "u"
                  :before "orders "
                  :char ?u)
            (list :label "alias of the query itself, not a sibling subquery's"
                  :sql (concat "SELECT (SELECT x.id), "
                               "(SELECT x.id FROM orders x LIMIT 1) FROM users x")
                  :needle "x.id"
                  :id "x"
                  :before "users "
                  :char ?x)
            (list :label "quoted alias that differs from another only in case"
                  :sql "SELECT \"U\".id FROM users u JOIN orders \"U\" ON true"
                  :needle "\"U\".id"
                  :offset 1
                  :id "U"
                  :before "orders "
                  :char ?\")
            (list :label "quoted alias of an UPDATE"
                  :sql "UPDATE users \"u\" SET name = 'x' WHERE \"u\".id = 1"
                  :needle "\"u\".id"
                  :offset 1
                  :id "u"
                  :before "users "
                  :char ?\")
            (list :label "quoted alias"
                  :sql "SELECT \"u\".name FROM users \"u\" WHERE \"u\".id = 1"
                  :needle "\"u\".id"
                  :offset 1
                  :id "u"
                  :char ?\")
            (list :label "quoted multiword alias"
                  :sql (concat
                        "SELECT \"User Name\".id FROM users \"User Name\" "
                        "WHERE \"User Name\".id = 1")
                  :needle ".id"
                  :offset -2
                  :id "User Name"
                  :char ?\")))
    (ert-info ((format "case: %s" (plist-get case :label)))
      (clutch-test-sql--with-xref-buffer case
        (let* ((id (xref-backend-identifier-at-point 'clutch))
               (pos (clutch-test-sql--xref-definition-position id)))
          (should (equal id (plist-get case :id)))
          (when-let* ((char (plist-get case :char)))
            (should (eq (char-after pos) char)))
          (when-let* ((text (plist-get case :text)))
            (should (equal (buffer-substring-no-properties
                            pos (+ pos (length text)))
                           text)))
          (when-let* ((before (plist-get case :before)))
            (goto-char pos)
            (should (looking-back before
                                  (max (point-min) (- pos 40))))))))))

(ert-deftest clutch-test-xref-non-alias-contract ()
  "Xref should not treat source tables, strings, comments, or fields as aliases."
  (dolist (case
           (list
            (list :label "column projected by subquery" :sql "SELECT id FROM (SELECT id FROM users) d"
                  :needle "id" :no-definitions t)
            (list :label "field name"
                  :sql "SELECT name FROM users u"
                  :needle "name"
                  :cached t
                  :id "name"
                  :no-definitions t)
            (list :label "schema-qualified table"
                  :sql "SELECT * FROM app_schema.order_items"
                  :needle "order_items"
                  :id "order_items"
                  :error "source table")
            (list :label "source table"
                  :sql "SELECT * FROM customer_accounts"
                  :needle "customer_accounts"
                  :find "customer_accounts"
                  :error "source table")
            (list :label "temporary table" :sql "SELECT * FROM #orders"
                  :needle "#orders" :error "source table")
            (list :label "leading digit" :sql "SELECT * FROM 3orders"
                  :needle "3orders" :error "source table")
            (list :label "comment"
                  :sql "SELECT * FROM users u -- use u.id here\nWHERE u.id = 1"
                  :needle "u.id here"
                  :no-definitions t)
            (list :label "string"
                  :sql "SELECT 'u.id' AS note FROM users u WHERE u.id = 1"
                  :needle "u.id'"
                  :no-definitions t)))
    (ert-info ((format "case: %s" (plist-get case :label)))
      (clutch-test-sql--with-xref-buffer case
        (let ((id (or (plist-get case :find)
                      (xref-backend-identifier-at-point 'clutch))))
          (when-let* ((expected-id (plist-get case :id)))
            (should (equal id expected-id)))
          (if-let* ((error-pattern (plist-get case :error)))
              (let ((err (if (plist-get case :find)
                             (should-error (xref-find-definitions id)
                                           :type 'user-error)
                           (should-error
                            (xref-backend-definitions 'clutch id)
                            :type 'user-error))))
                (should (string-match-p error-pattern
                                        (error-message-string err))))
            (should-not (xref-backend-definitions 'clutch id))))))))

(ert-deftest clutch-test-sql-dialect-classifiers-and-from-comments ()
  "SQL classifiers, history checks, and source-table parsing honor dialects and comments."
  (let ((mysql (clutch-db-sql-dialect 'mysql))
        (mysql-jdbc '(:backslash-escapes t :backslash-escapes-optional t :hash-comments t))
        (pg (clutch-db-sql-dialect 'postgres))
        (oracle (clutch-db-sql-dialect 'oracle)))
    ;; Dialect-aware destructive and schema-affecting classification.
    (should (clutch-db-sql-destructive-p "# note\nDROP TABLE users" mysql))
    (should (clutch-db-sql-destructive-p "# note\nDELETE FROM users WHERE id = 1" mysql))
    (should (clutch-db-sql-schema-affecting-p "# migration\nCREATE TABLE t2 (id INT)" mysql))
    (should (clutch-db-sql-schema-affecting-p "# migration\nALTER TABLE t2 ADD x INT" mysql))
    (should (clutch-db-sql-destructive-p
             "WITH c AS (SELECT $$don't$$ AS s) DELETE FROM t WHERE id = 1" pg))
    (should (clutch-db-sql-destructive-p
             "WITH c AS (SELECT q'[don't]' AS s FROM dual) DELETE FROM t WHERE id = 1"
             oracle))
    (should-not (clutch-db-sql-destructive-p
                 "WITH c AS (SELECT q'[don't) DELETE FROM t]' AS s FROM dual) SELECT * FROM c"
                 oracle))
    ;; Temporal history guard covers optional backslash escapes.
    (should (clutch-db-sql-reads-table-history-p
             "SELECT '\\' FROM t FOR SYSTEM_TIME ALL" mysql-jdbc))
    ;; Doubled-delimiter identifiers and inline FROM comments.
    (should (equal (clutch-db-sql-source-table "SELECT name FROM \"odd\"\"name\"" nil nil)
                   "odd\"name"))
    (should (equal (clutch-db-sql-source-table "SELECT name FROM \"odd\"\"name\"" t nil)
                   "odd\"name"))
    (should (equal (clutch-db-sql-source-table "SELECT id FROM /* tbl */ items WHERE id > 0" nil nil)
                   "items"))
    (should (equal (clutch-db-sql-source-table "SELECT id FROM /* tbl */ items WHERE id > 0" t nil)
                   "items"))
    (should (equal (clutch-db-sql-source-table "SELECT id FROM items -- note\nWHERE id > 0" t nil)
                   "items"))
    (should (equal (clutch-db-sql-source-table "SELECT id FROM items # note\nWHERE id > 0" t mysql)
                   "items"))
    (should-not (clutch-db-sql-source-table
                 "SELECT name FROM items /*! UNION ALL SELECT name FROM archive */" t mysql))
    (should-not (clutch-db-sql-source-table
                 "SELECT name FROM items /*M! UNION ALL SELECT name FROM archive */" t mysql))
    (should-not (clutch-db-sql-source-table
                 "SELECT name FROM /* current inventory */ items WHERE active = 1 /*! UNION ALL SELECT name FROM archive */"
                 t mysql))
    (should-not (clutch-db-sql-source-table
                 "SELECT name FROM items WHERE active = 1 /*M! UNION ALL SELECT name FROM archive */"
                 t mysql))
    (should (equal (clutch-db-sql-source-table
                    "SELECT name FROM /* current inventory */ items WHERE note = '/*! UNION ALL SELECT name FROM archive */'"
                    t mysql)
                   "items"))
    (should (equal (clutch-db-sql-source-table
                    "SELECT name FROM items WHERE active = 1 /*! note */"
                    t (clutch-db-sql-dialect 'sqlite))
                   "items"))
    (should-not (clutch-db-sql-source-chain
                 "WITH c AS (SELECT name FROM /* note */ items WHERE active = 1 /*! UNION ALL SELECT name FROM archive */) SELECT name FROM c"
                 mysql))
    (should-not (clutch-db-sql-source-table "SELECT * FROM /* c */ (SELECT 1) sub" t nil))
    ;; Trailing semicolon before comment is trimmed cleanly without harming literals
    ;; or MySQL executable comments.
    (should (equal (clutch-db-sql-trim-end "SELECT id FROM items; -- end")
                   "SELECT id FROM items"))
    (should (equal (clutch-db-sql-trim-end "SELECT id FROM items; /* end */")
                   "SELECT id FROM items"))
    (should (equal (clutch-db-sql-trim-end "SELECT id FROM items; # end" mysql)
                   "SELECT id FROM items"))
    (should (equal (clutch-db-sql-trim-end "SELECT 1; /*! SELECT 2 */" mysql)
                   "SELECT 1; /*! SELECT 2 */"))
    (should (equal (clutch-db-sql-trim-end "SELECT id FROM items -- end\n; -- after")
                   "SELECT id FROM items -- end\n"))))

(provide 'clutch-test-sql)

;;; clutch-test-sql.el ends here
