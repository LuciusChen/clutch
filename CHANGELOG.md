# Changelog

## Unreleased

### Changed

- Removed `clutch-copy-context-for-agent` and its `k` shortcut.
- In Auto mode on native MySQL and PostgreSQL, grid edits now join a transaction opened with `BEGIN` on the same connection. Run `COMMIT` or `ROLLBACK` in the console to finish all changes together.

### Fixed

- Editing a text cell keeps trailing whitespace. Saving unchanged JSON leaves the original value intact.
- Copied MongoDB commands preserve object IDs and dates. Copying stops if a command would change a BSON type.
- A timed-out MySQL statement no longer opens a cancellation connection when the driver already closed the session.
- SQLite now rejects grid submission during an open console transaction, preventing an unintended commit of pending console changes.
- CSV and TSV imports preserve quoted empty strings (`""`) and omit unquoted empty fields.

## 0.8.5 - 2026-12-12

### Changed

- Wide result grids and cells containing long text redraw faster.

### Fixed

- Staging a deletion skips pending inserts. If you edit a row and then mark it for deletion, preview and submit use only the DELETE with the original key.
- Clutch respects dialect-specific comments and quoted strings when checking destructive statements, tracking transactions and rewriting queries for pagination.
- Inline comments in FROM clauses and escaped quotes in table names no longer prevent Clutch from identifying the source table.

## 0.8.4 - 2026-12-04

### Fixed

- Browsing a Redis stream now displays its event ID and field values in the result grid.
- JDBC agent 0.2.38 preserves fractional seconds in TIME results and time-zone offsets when supplied by the driver.

## 0.8.3 - 2026-12-02

### Changed

- Clutch pins JDBC agent 0.2.37. Looking up Oracle foreign keys now reads the referenced columns directly, avoiding an extra data dictionary join.

### Fixed

- `M->` can reach the last page of a JOIN even when two columns have the same name, including from an Oracle console through initial display, paging, and `#`. Row-locking SELECTs skip automatic pagination, server-side sort/filter rewrites, counts, exports, and measured plans, respecting each dialect's quoting, comments (including MySQL `#` comments), and live MySQL `NO_BACKSLASH_ESCAPES` mode.
- `M->` confirms discarding staged edits before starting an asynchronous count or scan, and queries with empty result column labels stay off derived-table rewrites. Paging, `WITH` splitting, counts, filters, exports, and `ORDER BY` stripping respect the connection's SQL dialect.

## 0.8.2 - 2026-11-28

### Changed

- Oracle result grids open faster on a fresh connection. Clutch pins JDBC agent 0.2.36 and looks up the exact base table when checking whether rows can be edited.

## 0.8.1 - 2026-11-27

### Changed

- Clutch pins JDBC agent 0.2.35. Oracle metadata reads fetch column defaults in batches, and JDBC metadata lookups preserve composite primary key order.
- PostgreSQL result-grid CSV and TSV files can stream decoded rows from one query with a recent pgsql.el. A failed or cancelled PostgreSQL streaming export preserves earlier work in the same transaction.
- Removed the SQL console's preview and result-switching shortcuts. In a result buffer, `C-c ?` then `x` opens Preview SQL.
- JDBC and native MySQL can write CSV/TSV files from the console or an unsorted grid in one query. Native MySQL uses paged export with older drivers.

### Fixed

- Column info and Record foreign keys follow the source column when a query gives it an alias. Computed fields no longer inherit details from a table column with the same name. Result metadata follows the current database after SQL Server `USE`, the full PostgreSQL search path after `SET search_path`, and table definitions changed or rolled back in the console.

- The Redis console menu runs the current line intact, including semicolons in keys and values.

- Insert forms preserve pasted line breaks, and PostgreSQL timestamps retain fractional seconds when cloned or written back.

- SQLite row edits use an available physical rowid even when a table declares a column named `rowid`.

- Column completion and alias navigation recognize grouped single tables, quoted table names with spaces, and SQLite UPDATE conflict clauses.

- Independent connections with the same label keep separate result buffers and ER diagrams.

- In a SQLite query console, Show DDL on a qualified table opens its definition from the named database, even when the main database has a table with the same name.

- If SQL Server disconnects after executing a statement, Clutch preserves the returned result or original SQL error and marks the connection closed. SQL Server can look up a result column's source while a query is running. The Oracle console and REPL keep PL/SQL blocks together, including their final semicolon. PostgreSQL metadata lookups over JDBC resolve the requested object when names repeat across schemas.

- Looking up PostgreSQL metadata for a missing relation no longer aborts an open transaction.

- Refreshing Describe for a missing qualified table no longer shows columns from a same-named table in another database.

- Typing during JDBC identifier completion no longer waits for column metadata or an Oracle prefix search.

- MongoDB queries decode Unicode string escapes and reject malformed numeric literals before sending a command.

- Eldoc no longer waits for remote column metadata on PostgreSQL, MySQL or non-Oracle JDBC connections, or for MySQL server help.

- Opening a cell, insert form, or JSON editor preserves other drafts. An insert form can be staged again after returning to its original table and schema.

- Copying or saving staged SQL after disconnecting now reports that the result’s connection is closed.

- Copy as INSERT and staged inserts use the underlying columns on every result page, including when an alias names another column of the table. Copied and exported INSERTs list each selected source column once. Editing and deletion also require the row key to come from the key column itself.

- UPDATE assigns each source column once. Staging conflicting values through two aliases of the same column on one row now stops the batch and preserves both edits.

- Re-editing a staged insert keeps its target when earlier staged inserts are discarded.

- Reopening a connected console keeps its current mode and SQL dialect when its saved connection settings have changed.

- High-risk SQL confirmation ignores apparent clauses inside dialect-specific string literals when checking updates and deletes.

- Interrupting a query during its initial redraw releases the connection for the next command.

- JDBC query results and exports fetch remaining cursor batches in the background so large results no longer block Emacs while waiting for rows.

- Debug reports preserve ordinary Emacs errors and mask credentials in connection URLs.

- JDBC schema refresh fetches all table-list pages in the background. Opening an Oracle console no longer blocks cursor movement while the remaining pages load.

- Late output and exit notifications from a replaced JDBC agent no longer interrupt its replacement’s requests. Pending metadata requests finish when the agent exits, and a failed startup handshake releases its process.

- Oracle Thin uses in-band cancellation so `C-g` works across network routes that drop TCP urgent data. Confirmed cancellations now show `Query cancelled` without recording a problem.

- MySQL drains a timed-out transaction reply or closes the connection before reuse. A commit with an unknown outcome is never retried. A late reply to a database switch updates the selected database only when the server accepts it.

- `C-g` can cancel a submitted JDBC statement before it starts. Clutch skips automatic retry when cancellation and an idle connection failure coincide.

## 0.8.0 - 2026-11-18

### Added

- The BLOB viewer supports SQLite values and bounded JDBC byte previews. Press `x` to switch between text and hexadecimal using the existing result.

- Table object actions can compare definitions across saved SQL connections in Ediff, with a same-schema match offered by default.

- Cassandra JDBC profiles run CQL, browse tables and columns, and show bounded read-only result previews with a truncation notice. The connection chooser shows a Cassandra icon when `nerd-icons` is available.

- The ER view shows a clickable relationship overview above the table's fields and keeps the layout stable while you switch tables. See the [ER guide](docs/interactive-client.md#er-view-clutch-er-mode-key-bindings) for navigation.

- Native MongoDB collection discovery, sampled field metadata and index warmup use asynchronous `mongodb.el` requests when available. Foreground work takes priority between background metadata requests.

- JDBC ER metadata loads asynchronously with agent 0.2.28 or later, preserving composite key order and primary/metadata session isolation. Cancellation stops subsequent metadata requests after the current reply without interrupting primary SQL.

- ER metadata loads asynchronously on native PostgreSQL and MySQL when their query APIs support it, with elapsed-time feedback and cancellation. Cached columns and outgoing keys are reused, and an existing background request is awaited without blocking the command.

- `clutch-er-diagram`, `C-c C-v` in a SQL buffer, `v` under Objects in the main menu (`C-c ?`) or `r` in the object actions, shows the ER view of a table: its primary-key columns and the columns of its relations, each beside the table its foreign key references or the tables whose foreign keys reference it. A key over several adjacent columns is one bracketed relation. Moving point highlights the relation at point and the columns it joins without drawing the view again. Native PostgreSQL, MySQL and SQLite connections show it, as do JDBC connections with incoming-key metadata and agent 0.2.28 or later. It draws the same characters in graphical frames and terminals, with colors from the theme, and with ASCII where its symbols are two columns wide; `clutch-er-charset` chooses.
- `r` in the record view follows a relation from the field at point, a foreign key or one added by hand, and asks when several start there.
- Relations the database does not declare can be added by hand, for browsing only: `a` in the ER view and `R` in a result buffer start one from the column at point, `e` changes one and `d` deletes it. The prompts show the referencing columns and the direction toward the referenced table; columns in a composite relation pair in input order. Target columns default to matching source names when all exist, otherwise start empty. The ER view shows them at both of their tables with a dashed arrow. They are kept in a versioned JSON file for each connection in `clutch-er-relations-directory`, written in a stable order for Git with a non-secret connection-identity hash as its filename, or in the file a connection's `:relations-file` names, such as one shared in a project.

### Fixed

- Record actions stay on the displayed row after client-side filtering or sorting. `C-c C-c` confirms the result table's staged changes even when the row is filtered out. An open cell editor refuses to stage changes against a replacement result.

- Describe and definition buffers keep same-named objects from different connections separate and label the connection.

- Large raw BLOBs open in hexadecimal when their text preview contains invalid UTF-8. The check reads only the preview bytes already in memory.

- Composite foreign-key brackets stay connected when another relation ends on the same field. The ER overview keeps sibling branches visible and shows a clickable `[+N]` for folded neighbours. `RET` works immediately after the table name, and `g` refreshes without a loading message.

- Manually refreshing a table description waits for the schema request it starts before reloading table metadata, avoiding a busy-connection error on asynchronous native backends.

- Cassandra keeps an explicit `LIMIT` after a table named `partition`, and its object menus hide unavailable table-definition actions.

- Native PostgreSQL and MySQL schema refresh, column metadata, comments, outgoing keys and object warmup use asynchronous wire requests. Background requests respect foreground reservations, and commands that need the session await existing metadata. Commands with a known table skip a redundant schema-wide lookup.

- DuckDB UI and ER rendering reuse the remembered namespace, refreshing it after namespace-changing statements instead of synchronously querying on every update.
- Asynchronous JDBC column details include the same primary-key and foreign-key information as synchronous reads, so warmed ER metadata retains key markers. Keys without a reported constraint name remain separate relations.

- PostgreSQL table comparison retains column type precision and labels the comparison as column-only, with table constraints and indexes excluded.

- Metadata status notifications update the ER UI without starting another ER load, allowing other commands to finish loading metadata and execute their SQL.

- Relation navigation restores a lost connection before reading metadata, then verifies the result's original namespace. Explicit current-catalog names and omitted catalog names identify the same table when matching and deduplicating manual relations.

- Following a relation from an old result refuses once its connection has moved to another namespace. Manual relations preserve catalog qualification through rendering, navigation and SQL generation.

- Follow FK skips current-schema lookup when no manual relations are stored, avoiding an additional synchronous query on DuckDB.

- MySQL 5.6/5.7 reverse foreign-key lookups use the InnoDB dictionary when available to avoid opening unrelated table metadata. Unsupported names, engines or dictionary privileges retain the standard lookup.
- A timed-out MySQL metadata read, including an ER view's foreign-key lookup, now interrupts and drains the response or closes the connection when recovery fails. It left a pending response that prevented subsequent queries.

- ER arrows use complete arrow glyphs. Composite-key brackets join their arrows using the displayed fonts' ink metrics, avoiding broken or vertically offset connectors.

- A query console no longer shows `[schema...]` for good when another buffer of the same connection cannot refresh itself. A Record buffer whose row is gone, for example, signalled while the schema status changed, and the refresh behind that change was never queued. Such a buffer is now reported in the echo area and skipped.
- PostgreSQL foreign keys are read from the system catalogs. A key whose columns reference a table in another schema is no longer missing; each column of a composite key is paired with the column it references instead of every referenced column; a key named like a key of another table in the same schema no longer adds that table's columns; and a user who can read a table sees its keys without owning the tables they reference. Foreign-key highlighting, Follow FK, describe buffers and column hints show these keys.
- Follow FK on a key over several columns names all of them, so it opens the one row the record references instead of every row matching the column at point. Columns shown under aliases use their source names. For a key whose columns the backend cannot tell apart, as over JDBC, it still names the column at point.
- A MySQL foreign key to a table in another database names that database, so Follow FK opens the referenced table there instead of a table of the same name in the current database.
- A SQLite foreign key that names no referenced columns, such as `REFERENCES parent`, references the parent's primary key. Follow FK on such a column failed, as the key had no referenced column.

## 0.7.3 - 2026-11-03

### Added

- `E` in the console menu (`clutch-explain-plan`) shows the plan of the statement at point as a tree of steps. On PostgreSQL and MySQL each step carries a bar, its rows and its own share of the planner's cost, without its children's; `C-u` measures time instead with `EXPLAIN ANALYZE`, which runs the statement and is allowed only for a SELECT that does not write. MySQL needs 8.0.18 or later for `C-u`, and native MySQL before 8.0.16 shows its traditional `EXPLAIN` rows as steps without bars; MariaDB has no tree format. JDBC connections whose `:url` starts with `jdbc:postgresql:` or `jdbc:mysql:` show the same plans. SQLite shows its `EXPLAIN QUERY PLAN` steps. Other backends report that plans are not available.

### Fixed

- Completion, `p.*` in a derived table and `M-.` tell a quoted alias from an unquoted one that differs only in case, as the database folds unquoted names (`clutch-db-identifier-case`): on PostgreSQL, natively or through a `jdbc:postgresql:` URL, `"U".` in `FROM users u JOIN orders "U"` names `orders`, and in a subquery of `FROM users "U"` it reaches past an inner `u` to `users`; on Oracle, Snowflake and DB2 `u` folds to `U`, and on SQLite and the other databases, which are taken to ignore case, `"U"` and `u` are one name, though one written as `"U"` still wins.
- A derived table's quoted output name is one name, dots and doubled quotes included: `AS "a.b"` completes as `a.b` and inserts `"a.b"`, and `AS "odd""name"` is no longer dropped.
- `M-.` on an alias resolves it as completion does, in the query scopes around point: in a nested subquery it reaches the nearest enclosing definition instead of skipping a middle query, and it no longer jumps into a sibling subquery that defines the same alias.

## 0.7.2 - 2026-11-02

### Added

- `clutch-close-connection` closes a connection opened with `clutch-open-connection` and stops its SSH or TRAMP forward, also when the connection has already died. `clutch-db-disconnect`, which that function's documentation used to name, left the forward running.

### Changed

- Each ssh process Clutch starts for `:ssh-host` tunnels and TRAMP forwards uses a connection of its own, ignoring ControlMaster settings in `~/.ssh/config` and tramp-rpc's ControlMaster. A tunnel forwarded over a shared connection stayed open on 127.0.0.1 after Clutch disconnected, until that connection closed, so any local process could still reach the database port. Set `clutch-ssh-isolate-connections` to nil to share connections as before, for example for a host that needs a password or a second factor and is already logged in elsewhere.

### Fixed

- A TRAMP container forward no longer keeps the processes of every connection it has served; it drops those that have exited.

## 0.7.1 - 2026-10-31

### Added

- MySQL and MariaDB warnings show as text above a statement's summary, and in the console, as `Warning (1265): Data truncated for column 'n' at row 1`. Clutch reads at most 100 with `SHOW WARNINGS` right after a statement reports any, and counts the rest.
- JDBC connections show the warnings a driver attaches to a statement, such as SQL Server `PRINT` output and PostgreSQL notices, above the statement's summary and in the console, at most 100 per statement. Clutch now pins agent 0.2.27 and verifies its published jar's SHA-256; older agents leave results as before.
- PostgreSQL server notices, such as `RAISE NOTICE` output and `VACUUM VERBOSE` progress, show above the summary of a statement that returns no rows, and in the console for any statement, the way psql prints them. This needs `pgsql-result-notices`, available in pgsql.el 0.3.1. A result grid does not show them yet.
- `clutch-number-format` shapes the decimals of numeric result columns with a DecimalFormat-style pattern such as `"#,##0.00"` (thousands grouping and decimal places); integers show as they are. `clutch-number-grouping-separator` and `clutch-number-decimal-separator` set the symbols it uses. It changes only what is displayed; copying, exporting and editing keep the stored value.

### Changed

- The active result header, staged insert and delete rows and the SQL error summary take their colors from the theme (`hl-line`, `success` and `error`) instead of fixed light and dark hex values.
- The searchable result header now exists in the buffer only while a native search runs. Selecting everything, copying and aggregating no longer meet it, and `RET` on a matching column name leaves point on that column's first data cell.
- `clutch-result-searchable-header-mode` and the `clutch-result-searchable-header` option are removed. Native isearch in a result buffer always finds column names; nothing needs enabling.
- The main dispatch menu is headed by the connection it acts on, shows Transaction controls only on connections that have them, and groups Run, Objects and Tools separately. The result menu is headed by its connection, row count and page, no longer lists the cell and column movement keys (they work in the buffer as before), keeps itself open while a column is widened or narrowed or the grid is scrolled sideways, and shows the fullscreen state as `(off|on)`. No key changed.

### Fixed

- Point in a Record buffer stays on its field when background metadata, such as foreign keys, arrives and redraws it, instead of jumping to the first field. Editing right then could open the first field instead of the one at point.
- The query console and the MongoDB console no longer bind the `<tab>` function key, which in a GUI outranked `TAB` bindings from minor modes such as `outline-minor-mode-cycle` and `hs-cycle`. `TAB` still completes or indents.
- A column the database fills on INSERT (MySQL `auto_increment`, PostgreSQL serial and `GENERATED BY DEFAULT AS IDENTITY`, SQLite integer primary keys) can be edited again. Only columns the database computes (MySQL `VIRTUAL`/`STORED GENERATED`, PostgreSQL `GENERATED ALWAYS`) refuse an edit, as they refuse an UPDATE.
- The footer of a result with no rows reads "0 rows" instead of "0 of 0 rows".
- The fringe (margin in a terminal) mark of the last executed, failed or running SQL goes away when that statement's text is deleted, instead of staying on an empty line.
- Running a statement right after connecting no longer fails with "Connection busy" (MySQL) or "PostgreSQL connection is busy" while background completion metadata still holds the connection; the statement waits for that request, at most ten seconds.
- A result for a different query is shown from its first row and column, instead of at the place the previous result was scrolled to. Running the same query again still keeps the view.
- Searching a wide result with the searchable header no longer stalls for seconds when a match lands in the header, nor when moving between column names.
- Column completion works inside function calls. An empty argument in the SELECT list, such as `sum(|)`, offers the visible columns, and an alias inside parentheses, such as `count(a.|)` or `HAVING sum(a.|)`, offers that table's columns. Completion at an empty slot offers only the tables of the query or UNION branch at point, not those of other branches or nested subqueries, and no longer opens right after a string value such as `'x' |`.
- A correlated subquery completes the columns of an outer alias, as in `EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.|)`, including an outer derived table. The nearest definition wins, so an alias in the subquery itself takes precedence, and an outer alias beats a table of the same name further in.

## 0.7.0 - 2026-10-18

### Added

- Experimental `clutch-result-searchable-header-mode`, off by default (set `clutch-result-searchable-header` to enable it for every result), keeps a real result header for native isearch. Searches reach the corresponding column, including truncated names, and `n` enters its first data row. The existing fixed header line remains while browsing data; no additional window or ETAF dependency is required.

### Fixed

- `M-.` on a SQL alias now finds the alias of every source in a FROM list, not only the first: a table after a comma (`FROM schema1.table1 a, schema2.table2 b`) and a subquery in parentheses (`JOIN (SELECT ...) b`), with or without `AS`.

## 0.6.1 - 2026-10-16

### Added

- SQL completion can load tables after an explicit `schema.` and columns from aliases of schema-qualified tables without switching the session schema, on native PostgreSQL/MySQL and JDBC Oracle/SQL Server/DuckDB. Metadata is fetched asynchronously on demand and cached.

- Query export offers `clutch-export-default-format` (CSV or TSV). File exports use `clutch-export-default-directory`, and CSV/TSV file exports `clutch-export-default-file-name`, when set; encoding keeps the existing `clutch-csv-export-default-coding-system` option. Prompts remain editable, and unset destination options keep the current buffer directory and format-specific file name.
- CSV/TSV copy and export share `clutch-export-null-value-text` (empty by default). NULL markers stay unquoted, and ordinary text matching the marker is quoted to preserve the distinction.
- CSV copy and export separate fields with `clutch-csv-delimiter`, a comma by default; set it to `?\;` for spreadsheets that expect semicolons. PostgreSQL's streamed query export passes it to `COPY`, and TSV keeps tabs.
- A statement that runs without blocking Emacs keeps a background, `clutch-running-sql-face` (from `secondary-selection`), until it finishes, and `clutch-cancelling-sql-face` (from `isearch-fail`) while it is being cancelled. Text typed inside the statement while it runs takes the background too. A backend that runs SQL synchronously, such as SQLite, shows none, since Emacs waits for it.

### Changed

- The flash marks the range Clutch picks, so only the statement `C-c C-c` picks at point, with no active region, and the Redis command at point flash; `clutch-pulse-statement-at-point` set to nil turns this off. The flash now comes before any confirmation, so a declined statement still flashes. A region or the whole buffer, including each statement of a batch, no longer flashes, since its text was chosen; a batch thus skips the face change and extra redisplay that each statement's flash cost.
- PostgreSQL query export that streams with `COPY` (see Fixed) writes values in PostgreSQL's own text format instead of Clutch's display formatting: booleans as `t`/`f`, `bytea` as `\x…` hex, arrays as `{…}`, `json`/`jsonb` as the server prints them, and `timestamptz` in the session time zone with its offset.

### Fixed

- Query and result exports raise Emacs's garbage collection threshold to 32 MB, and the process read size to 64 KB, until they end, and then put both back (a value you set higher stays, one changed meanwhile is left alone). Garbage collection took most of a large export's time at the default threshold, and Emacs 29 reads from a process 4 KB at a time. A 155,000-row, 200-column PostgreSQL export of 181 MB took 15.5 s with Emacs 30 and 404 s with Emacs 29 before, and 3.4 s and 25 s now.

- A batch of many short statements no longer forces a redisplay before and after each one, which made up about half the run time of a script of thousands of single-row updates. Its progress marker is redrawn at most as often as the running timer refreshes, ten times a second.

- Eldoc and completion no longer query a connection that a running batch of statements still holds. Between two statements the backend looks idle, so moving point in the buffer could start a synchronous lookup that made the batch's next statement fail with "Connection busy" and stopped the rest of the batch.

- A comment that ends the line of a statement's semicolon stays with that statement. Counted in the next statement, it put that statement's status marker and `C-c C-c` flash one line up, was sent to the server with it, and made point on that comment pick the next statement.

- SQL identifier completion preserves catalog spelling and escapes accepted table and column names using the connection's dialect, including mixed-case and space-containing names. Existing identifier quotes are replaced without duplication. `clutch-sql-completion-case-style` now applies only to keywords so it cannot change the object named by a completion. Derived projection names preserve their SQL quoting and case-folding semantics, and columns take precedence over identically named keywords in column completion. Quoted-identifier detection scans delimiter candidates within the current statement instead of rescanning ordinary text character by character on every completion. Array subscripts keep their brackets, and quoted empty or delimiter-escaped prefixes reach cold metadata lookups as raw names.

- SQL completion recognizes comma-separated FROM sources and derived-table aliases, using the subquery output names instead of exposing every column of its base tables. Projection commas preserve following FROM sources; leading comments, SELECT ALL, no-FROM trailing clauses and set-operation output names are recognized. MINUS is recognized only for Oracle so other backends retain identifiers named minus.

- JDBC column names and details on DuckDB and SQL Server treat schema/table names literally, including `_`, `%` and backslash, so column eldoc cannot cache another schema or table's type under the requested name.

- MySQL column metadata for explicitly qualified tables uses the requested database consistently for column types, comments, primary keys and foreign keys, instead of reading the current database.

- Closing a result buffer asks before discarding staged edits, inserts or deletes, rather than silently losing them.

- CSV/TSV copy and export distinguish SQL NULL (an unquoted empty field), empty text (`""`) and literal `NULL` text under the default settings. SQL NULL previously became the text `NULL`, indistinguishable from that literal string. This changes the exported NULL representation; importers must use the same convention.
- PostgreSQL query export runs the query once as `COPY … TO STDOUT` when the installed pgsql.el provides `pgsql-copy-out-async`, instead of fetching LIMIT/OFFSET pages. Without an `ORDER BY` on a unique key, pages of a table larger than a quarter of `shared_buffers` could repeat or skip rows, since synchronized sequential scans start each page's scan at a different block: a 150,000-row export held 81,344 distinct rows. The stream also exported that 200-column table in 4.1 s instead of 32–39 s. XTDB, older pgsql.el, other backends and all-row result export still page.
- Exporting all rows of a result whose server-side filter (`W`) was cleared fetches them in pages of `clutch-export-page-size` again, instead of the whole result in one query. Clearing the filter dropped the query it had filtered, from which the export decides to page.
- File exports write their text about a megabyte at a time instead of once per batch. A PostgreSQL query export that streams with `COPY` wrote once per network read, each write opening the file and creating and deleting its lock file: a 261 MB export wrote 64,050 times on Emacs 29 and 4,005 times on Emacs 30. On macOS it now takes 5.0 s instead of 14–15 s on Emacs 29, and 3.9 s instead of 4.6 s on Emacs 30.
- The Result Browser and Record view menus line up in fonts that draw an arrow or an ellipsis wider than one column, such as PragmataPro. Their labels now use ASCII, `Clone row to insert`, `Copy...` and `Export...`; Transient counted `→` and `…` as one column each, shifting the rest of their rows.
- A quit that reaches the command loop while the buffer's connection runs a statement cancels it, as `C-g` on `clutch-cancel-query-or-quit` does. On MS-Windows, a `C-g` typed while Emacs is busy is not read as a key but quits whatever runs next, such as redisplay, so a query export with line numbers and dape breakpoints in the SQL buffer only showed `Quit` and kept running.
- Staged, copied and exported INSERTs name the result's table as its query did, as UPDATE and DELETE do. A staged INSERT dropped the schema after a server-side filter (`W`), or when the query wrote a qualified table in another case than the database stores it, such as `other.Users` on PostgreSQL or `app.reports` on Oracle, and could then go to a table of that name in another schema while the UPDATEs and DELETEs submitted with it went to the right one. An INSERT copy or export quoted an unqualified name as the query wrote it, so on PostgreSQL `SELECT * FROM Users` gave `INSERT INTO "Users"`, a table that does not exist. After a server-side filter, an INSERT staged on a result without row identity, such as a view or a table without a key, names the table as the database stores it, with its schema.
- A statement's running marker no longer stays behind when the statement's text is deleted while it runs, or when its result fails to show.
- A statement that an idle connection never started is retried only on the connection its reconnect built, and fails with the error when the reconnect or the retry fails. A buffer moved to another connection while the reconnect waited ran the statement there, which could change another database, and a failed reconnect or retry left it marked as running, with its connection held and the mode line counting.
- A statement that finishes on a connection its buffer has left no longer marks its text over a statement the buffer now runs, which took that statement's running marker and background.
- Database errors read as the database's message. Errors from the MySQL, PostgreSQL, Redis and SQLite clients showed as Emacs prints them: quoted, with inner quotes escaped, after the client's label, and with a PostgreSQL error's fields appended, as in `PostgreSQL server error: "ERROR: relation \"b\" does not exist: [42P01]", (:severity "ERROR" ...)`; a SQLite error showed its parts as a list, `("SQL logic error" "no such table: b" 1 1)`. They now read `ERROR: relation "b" does not exist: [42P01]` and `no such table: b`, as MongoDB errors already did. A PostgreSQL server error's DETAIL and HINT follow its message, as psql prints them, and its SQLSTATE and other fields, such as the error position, are kept in the problem `*clutch-debug*` shows. Messages built from a database error, such as a failed submit's, no longer quote it either.
- A staged INSERT keeps its values in the result grid after its connection closes. A disconnect left the result without the column placeholders the grid draws staged rows with, and the next redraw showed every column of such a row as `<null>`; the staged values themselves were kept.

## 0.6.0 - 2026-10-09

### Added

- `M-x clutch-export-query` and Execute → Export query to file (`C-c ?`, then `e`) export one SELECT or SELECT-only CTE directly to CSV/TSV, prompting for encoding and destination without opening a result grid. Query row limits, existing results and staged edits are preserved; cancellation or failure leaves an existing file unchanged.
- A statement sent from a SQL buffer is highlighted with the built-in `pulse`, each statement of a batch in turn, without moving point or the region; its status dot still shows the outcome. The highlight fades out, or stays until the next key press with `pulse-flag` nil, and `pulse-flag` set to `never` turns it off.

### Changed

- Exporting all rows of a result fetches pages of `clutch-export-page-size` rows, 2000 by default, instead of the 500-row display page size `clutch-result-max-rows`, so a large export repeats far fewer pagination queries; query export uses the same setting. Explicit SQL row limits remain unchanged.

### Fixed

- Saving a Record-view field edit returns to the edited field instead of the top of the record. Closing the editor restored an old window position over the field position.
- A batch, an export, and a result's page load, server-side sort or count stop once the current statement returns even if the backend refuses cancellation or its cancel request fails: a batch runs no further statements, an export fetches no further pages and preserves its destination, and a result keeps what it showed. They used to forget the request and run on. Successful work is still accounted for.
- JDBC BLOB results carrying only length metadata become incomplete previews, so copy/export and mutation refuse them and the viewer shows their actual length instead of treating the metadata as content. Complete decoded text BLOBs remain usable.

## 0.5.6 - 2026-10-09

### Fixed

- Icon rendering checks the optional `nerd-icons` package once, caching both availability and absence, so nerd-icons installed during a session takes effect after restarting Emacs. Without it, every icon previously searched `load-path` again on each redraw, slowing Emacs when many packages were installed; text fallbacks are preserved.
- Editing a cell, copying rows as UPDATE statements and submitting staged changes after a lost session reconnect before loading metadata or starting the batch, keeping the session's commit mode. They check the result's database, schema or path after reconnecting and refuse if it changed; an uncertain submission still requires explicit recovery. The first such command failed with the backend's raw "Connection closed" error.
- Copying MongoDB document mutation snippets after an explicit disconnect reports "Connection closed" instead of incorrectly saying the action is unavailable. A lost connection still copies snippets from loaded documents without reconnecting.
- `C-c C-e` connects the session of the buffer it is pressed in anew, a query console with its own connection and another buffer with the one picked: its results and other buffers move to the new connection, which stays in the commit mode the session was in, and uncommitted work lost with the old one is reported. When the console's saved entry changed in anything but `:password` or `:pass-entry`, or another connection is picked, the buffer connects alone, in the mode that connection starts in, and the results stay off the new connection, so nothing staged in them reaches another server; an indirect edit (`clutch-edit-indirect`) that connects elsewhere leaves the session it shares with its console as it was, and owns the session it connects: `C-c C-e` there again asks about that session's uncommitted work and ends it, as in other buffers, `C-c '` runs SQL in it, and leaving the edit, with `C-c C-k` or by killing it, ends it. It bound only the buffer, so after a lost session its results reconnected to sessions of their own, over a live session they were left with no connection, the buffer came back in the mode its connection starts in, and in an indirect edit it disconnected the console; leaving an edit that had connected left its connection open on the server.
- Picking an open temporary console in `clutch-query-console` returns to it after it followed a namespace switch, made with `clutch-switch-schema` or a statement such as `USE`, and `C-c C-e` there still connects with its temporary parameters. It opened a second console on a second connection.
- An indirect edit (`clutch-edit-indirect`) opened from a buffer outside Clutch holds the parameters of the connection it takes, so it reconnects as its console does. Once the console followed a namespace switch and the session was lost, running SQL in it failed with "Connection params require :backend".
- A result whose session ended, as after `clutch-disconnect` or killing its console, says "Connection closed. Reconnect from the SQL buffer or REPL" when it is refreshed, paged, counted, sorted on the server or filtered, when a cell is edited or a column's details are loaded, and when its SQL is previewed or its rows are copied as INSERT or UPDATE statements. Each failed with `cl-no-applicable-method`.
- A ClickHouse connection given by a `:url` lists the tables of the database the URL names, in a `database` property, which the driver prefers, or in the last segment of its path, after any HTTP path such as a proxy's, decoded as the driver decodes it, so `a%5Fb` names `a_b`, and `clutch-switch-schema` moves it there, as the new connection's `:url` names the database switched to, encoded so that a name with `+` or `&` reaches the driver intact. It listed the tables of `default`, and after a switch it stayed in the URL's database, where unqualified SQL ran, while Clutch showed and listed the new one.
- After `clutch-switch-schema` on MongoDB, the automatic reconnect returns to the database switched to and authenticates as the connection first did. It authenticated against that database, so a user defined in another, such as `admin`, could not reconnect, and with a `:url` that names a database it returned there.
- The automatic reconnect of a DuckDB console that was in an attached or an in-memory database, which a new connection cannot reach, refuses with a message naming it, and `C-c C-e` connects anew. It connected to the URL's database file, or to a new, empty in-memory database, and ran the next statement there. With a URL that names its file by a relative path, which the JDBC agent resolves in its own directory, only an in-memory database is refused.
- A `USE` that moves a DuckDB console into another database whose schema has the same name, such as `main`, makes completion and browsing offer that database's tables. They offered the cached tables of the database left until the next schema change, `clutch-switch-schema` or `clutch-refresh-schema`.

## 0.5.5 - 2026-10-08

### Changed

- An Oracle connection that names a `:schema`, in a saved entry or as `clutch-switch-schema` leaves it, now starts its session in that schema, so unqualified SQL runs there. The parameter was not applied: the session started in the user's own schema while Clutch showed and browsed the named one, and after `clutch-switch-schema` the automatic reconnect ran unqualified SQL in another schema than the one shown. A `:schema` that names no schema now fails to connect, where the connection browsed nothing, and a schema dropped while a console is in it fails the automatic reconnect until `C-c C-e`. `:schema` is read as Oracle reads an identifier, taken as written in double quotes and upper-cased otherwise, and a schema recorded for the automatic reconnect is written so that a quoted lower-case or mixed-case name comes back as itself. `clutch-switch-schema` takes the listed name as it is, where it upper-cased it, and switches between two schemas whose names differ only in case, where it said it was already on the other.
- A DuckDB connection whose parameters name a `:schema`, with or without a `:catalog`, in a saved entry or as `clutch-switch-schema` leaves them, now starts its session in that schema, so unqualified SQL runs in it. It started in `main`, so the automatic reconnect lost the schema chosen, which the guide said it kept. A schema that the database no longer has fails the connection, as on Oracle.
- Exporting all rows of a result, to a file or the clipboard, fetches its pages without blocking Emacs on MySQL, PostgreSQL and JDBC connections, and `C-g` stops it. A file export still replaces its destination only once every page has arrived, so a failure, cancellation or killed result buffer leaves the destination as it was.
- `C-g` during a batch of statements stops the batch even when the running statement finishes before the cancel reaches it, as it can when its result has just arrived; the statements after it used to run.
- Paging a result, sorting it on the server and counting its rows no longer block Emacs on MySQL, PostgreSQL and JDBC connections: they run as statements do, with the elapsed time in the mode line, and `C-g` cancels them. The result keeps its page, sort and staged changes until the new page or count arrives, and a failure or cancellation leaves it as it was, where a failed sort used to leave its new order on the old rows. Staging an edit is refused while such a query runs.
- Copying or exporting rows as `UPDATE` statements looks up each column's source and type once rather than for every cell, so 500 rows of 200 SQLite columns take 0.32 s instead of 1.6 s. Submitting staged edits looks their columns up the same way, and an edit of a column that became generated or left the table after it was staged is refused with the message that copy and export give.
- A result is no longer drawn a second time when its table's foreign keys finish loading in the background, unless they mark one of its columns. This happened the first time a table was shown on a connection, and drawing 500 rows of 200 columns again took about 0.6 s.
- Removed `clutch-db-with-foreground-connection`, which nothing calls now that paging, counting and export run as query activities.

### Fixed

- A MySQL error that refuses a database the user lacks privileges on, error 1044, or a locked account, error 3118, no longer hints at a wrong username or password, as error 1045 does, and an unknown database, error 1049, gets a hint of its own, where it had none.
- A `USE` run in a MySQL console and a `SET search_path` run in a PostgreSQL console move the console's session as a Redis `SELECT` does: the mode line shows the new database or schema, completion and browsing offer its objects, and the automatic reconnect after an idle drop selects it again, on PostgreSQL with the whole search_path, once no open transaction can still undo it, which holds for `clutch-switch-schema` inside a transaction too. They stayed on the database or schema the connection was opened with. The guide says which statements are followed and which are not. Following a MySQL `USE` needs the mysql.el that has `mysql-refresh-current-database`.
- A `DROP DATABASE` of a MySQL console's current database leaves the console with no database, as it leaves the server's session: the mode line no longer shows the dropped database, its empty table list loads without a failure, and the automatic reconnect connects without one. The console went on showing the dropped database, and the reconnect asked for it and failed with Unknown database. The guide says which statements are followed.
- Cancelling a MySQL query, and recovering from a query timeout, no longer fail once the database the connection was opened on has been dropped: the second connection that sends `KILL QUERY` asks for no database.
- A Redis `SELECT` moves the console's session to the database it selects: the mode line shows that database, completion and browsing offer its keys, and the automatic reconnect after an idle drop selects it again. All three stayed on the database the connection was opened with. `C-c C-e` still connects to the database of the saved or temporary connection, as it does after `clutch-switch-schema`. Showing the new database needs the redis.el that records it.
- In Manual mode on Oracle, an `ALTER SESSION` or `ALTER SYSTEM` keeps the uncommitted work of the transaction known, so a disconnect still asks first. Clutch took them for DDL, which commits on Oracle, and forgot the work, though they commit nothing.
- A `USE`, `SET` or `RESET` run in a DuckDB console moves the console as `clutch-switch-schema` does: completion and browsing offer the new schema's objects, and the automatic reconnect starts in it. Only the mode line followed. A reconnect does not return to an attached database or into an in-memory one, so moving into one leaves the parameters as they were. The guide says what is not followed.
- An `ALTER SESSION SET CURRENT_SCHEMA` run in an Oracle console moves the console as `clutch-switch-schema` does: the mode line shows the new schema, completion and browsing offer its objects, and the automatic reconnect starts in it. They stayed on the schema the connection was opened with. Browsing still looks up a schema whose name needs double quotes by its upper-case name, as the JDBC agent does. The guide says which statements are followed.
- On JDBC connections, following a foreign key into another schema opens the referenced table in that schema. It opened the table of the same name in the connection's own schema.
- On JDBC connections, the columns, primary key and foreign keys of a table that a query names with its schema, as in `SELECT * FROM alt.people`, come from that table. They came from the table of the same name in the connection's own schema, so an edit of a column only the named table has was refused as missing from it.
- A rollback to a savepoint, such as `ROLLBACK TO SAVEPOINT s`, keeps the transaction's uncommitted work known, so a disconnect still asks first. It cleared it, and a disconnect then lost the work done before the savepoint without asking.
- A statement that ends after its buffer has left its connection, as after `clutch-disconnect`, draws no result or error page: in a console or a batch it marks its line and gives its outcome in the echo area, and in the REPL it prints its outcome. Its error page, or a SELECT's rows from the REPL, went to the result buffer that the buffer's new connection, or none, names, and bound that buffer to the old connection.
- SQL run from an indirect edit (`clutch-edit-indirect`) runs in a buffer that holds its connection: another one when there is one, or else the edit itself, which is then buried instead of killed. It ran in the source buffer the edit returned to, whose mode line then read "clutch" for good, and its result went to a result buffer of no connection.
- Aggregating selected cells counts a number in scientific notation, such as `1E+3`, which it skipped as text. Sorting and the insert form already read such numbers.
- A form feed between `FETCH` and `FIRST`, or between `FINAL`, `NEW` or `OLD` and `TABLE`, counts as whitespace, as one before a statement does. The row limit was missed, and a data change table was not seen as writing, so its statement was paged and ran its `DELETE` again on each page.
- Switching schema is refused while a statement runs on the connection, as the guide says. On JDBC the switch waited behind the statement, and where switching reconnects, as on ClickHouse, it closed the connection under the statement.
- An export ends when showing a failed page's error fails as well. Its connection stayed reserved, and its temporary file stayed beside the destination.
- A statement that `clutch-disconnect` ends while it runs on PostgreSQL or MySQL reports that its outcome is unknown, as on JDBC. It failed with "connection closed", although the server may finish such a statement and, in Auto mode, commit it.
- `clutch-connect` is refused while a statement runs on the buffer's connection, as staging an edit is: `C-g` cancels the statement, and `clutch-disconnect` still ends it. Connecting elsewhere closed the connection under the statement, which PostgreSQL and MySQL then finished and, in Auto mode, committed.
- A statement after a comment written as `/*/ ... */`, or after a form feed, keeps its first keyword, so a `DELETE` there asks for confirmation. The comment's end was found inside its own opening, and a form feed was not taken for whitespace.
- A quit while a batch of statements moves on to its next statement ends the batch. The connection stayed reserved, the mode line kept counting, and idle metadata loading waited for good.
- A data change table with a comment between its keywords, as in `SELECT * FROM FINAL /* new rows */ TABLE (INSERT ...)`, is recognized as writing, so the statement runs once instead of being paged and rerunning the INSERT on each page.
- A third sort press on a result page with no rows clears the sort instead of failing with "Local sort snapshot is missing".
- Importing delimited rows into the insert form is refused while a statement runs on the connection, as staging one row is. The rows were staged, and the page the statement brought dropped them.
- Submitting staged changes while a statement runs on the connection is refused at once, as staging is. On JDBC, Emacs waited for the running statement before reaching the refusal.
- A batch of statements whose first statement reconnects after an idle disconnect runs the rest on the new connection. They ran on the closed one, and the batch failed at statement 2 with "Database operation did not start". A batch whose buffer is switched to another connection or disconnected while it runs stops with a message, where its next statement failed on the closed connection.
- The automatic reconnect after a lost connection keeps a console in the mode it was in, Manual or Auto, as do reopening a console whose connection was lost and a schema switch that reconnects. It came back in the mode the connection starts in, Auto on PostgreSQL and MySQL, so after a reconnect each statement was committed on its own while the console had been in Manual mode. `C-c C-e` still starts a new session in the mode the connection starts in.
- Reopening a console whose connection was lost, with `clutch-query-console`, reconnects it as the automatic reconnect does, with the console's own parameters: its result buffers move to the new connection, uncommitted work is reported lost, and the database or schema it had moved to stays. It connected from the saved entry and bound only the console, so its results stayed on the dead connection and reconnected to sessions of their own, the uncommitted work went unmentioned, and a database chosen since gave way to the saved one. A change made since to the saved entry, such as a new inline password, is therefore picked up by `C-c C-e` and not by the reopen.
- Native MongoDB `updateOne` rejects replacement documents before execution, preventing omitted fields from being lost. Empty or mixed operator/field updates and operator-bearing `replaceOne` documents are also rejected.
- SQL console `C-c C-z` shows the current connection's result buffer, and `C-c C-n` is disabled. These keys inherited SQLi commands that failed even with a working Clutch connection.
- `]` and `[` move point to the first column of the result page they show. Point stayed in the column it was in, so `TAB` or another cell move scrolled straight back to the old page.
- A result of a table that the query qualifies by its schema, as in `SELECT * FROM other.people` on PostgreSQL or `aux.people` in an attached SQLite database, takes its key and columns from that table. It took them from the table of the same name that the search path or SQLite finds first, so an edit could name that table's key and fail the one-row check, a column that only the qualified table has could not be edited, and on PostgreSQL a table outside the search path could not be edited at all. PostgreSQL reads a table's metadata as it reads the query, folding an unquoted name to lower case and searching the whole search path, where column details and foreign keys used to look only in the first schema and match an unquoted name's case exactly. Following a foreign key of such a result opens the referenced row in the same schema or attached database, as it does on PostgreSQL for a table that the search path finds in a later schema.
- A quote or `--` inside a quoted identifier, as in `WITH "customer's rows" AS (DELETE FROM t RETURNING *) SELECT * FROM "customer's rows"`, no longer hides the rest of the statement from Clutch's checks. Such a statement that writes asks for confirmation, runs once instead of being paged, and leaves an uncommitted change in Manual mode, and completion finds the tables of a query that selects such a column.
- A PostgreSQL generated column, as in `doubled int GENERATED ALWAYS AS (price * 2) STORED`, cannot be edited in a result, as an identity column cannot. Clutch staged the edit, and PostgreSQL refused the UPDATE with "column can only be updated to DEFAULT".
- The column header of a result keeps the font of its rows when the theme draws header lines in a proportional font, as modus-themes and ef-themes do with their variable-pitch UI option. The header was drawn in that font while its padding was measured in the rows' font, so its column borders missed the rows'.
- An XTDB column that has held both integers and fractions, as `[:union :i64 :f64]`, can be edited: each value goes as a member type that holds it, an integer as an integer type whose range holds it and otherwise as the decimal type before a float, so no digit is lost that a member keeps, and the column's members stay numbers. XTDB keeps every type a column has held, even after its values change back or their rows are erased, so older tables often had such columns, and an edit of one failed with "Missing types for args". A column that mixes a number with a string is still changed with SQL.
- On MySQL, PostgreSQL and XTDB, the work of a transaction stays known until the server reports that none is open, so disconnecting, killing the console or connecting elsewhere asks first. In Auto mode, a `BEGIN` or `START TRANSACTION` typed before an `INSERT` was not recorded, and the insert was dropped without a question; such a transaction now shows `Tx: Auto*`, and switching to Manual mode keeps it open for `C-c C-m` or `C-c C-u` to end. In Manual mode, a MySQL `CREATE TEMPORARY TABLE`, which commits nothing, cleared the work done before it, and so did a REPL input such as `COMMIT; BEGIN; INSERT ...` for the transaction its later statements opened.
- On XTDB, Clutch's own catalog queries wait while a transaction is open, and in Manual mode a read no longer opens one. XTDB cannot mix queries and DML in a transaction: after `BEGIN READ WRITE` as a console's first statement, the table list that Clutch loaded in the background ran in that transaction, failed with "Queries are unsupported in a DML transaction" and failed the transaction, and in Manual mode the transaction that a `SELECT` opened was read-only, so the next `INSERT` failed with "DML is not allowed in a READ ONLY transaction". The first write in Manual mode, or an `ASSERT`, now opens `BEGIN READ WRITE`.
- A result refuses to stage or submit a change, load a page, count its rows or export them all once its connection resolves table names elsewhere than its query did, and says to switch back or run the query again. Staged changes were written wherever the connection was when they were submitted: after `clutch-switch-schema` from database `a` to `b` on MySQL, an edit staged in a result of `a`'s `t` updated `b`'s `t`, as did one staged in `a`'s result after a typed `USE b`, which opens a result buffer of its own, and on PostgreSQL in Manual mode, after a lost connection, the reconnect restored the committed search_path and an edit went to the table of the same name that this path finds first, though `current_schema()` had not changed. A count or page then came from the other table too. A table that the query names with its schema is refused as well, since DuckDB looks the schema up in the current catalog.
- The name of a connection to no database, as messages and its result buffer show it, no longer ends in `/`: it reads `root@127.0.0.1:3306`, not `root@127.0.0.1:3306/`.

## 0.5.4 - 2026-10-03

### Added

- An `xtdb` backend connects to XTDB 2 over the PostgreSQL protocol through `pgsql.el`, and query results can be edited, with `_id` as the row identity. Staged changes need Auto mode and skip the row-count check, since XTDB has no savepoints and reports no affected rows; columns of several types are changed with SQL; schema switching is unavailable; and `ERASE` asks for confirmation like a `DELETE`. The XTDB section of `docs/native-backends.md` has the details.

### Fixed

- A PostgreSQL `timestamptz` edited in a result, entered in the insert form or copied as an `INSERT` keeps the time Clutch shows. Clutch shows a `timestamptz` in Emacs's local time without an offset and sent it without one, so PostgreSQL read it in the session time zone: where that differed from Emacs's, as with a server in UTC, the stored time moved by the difference, and a `timestamptz` key matched no row. Such a value is now sent, and previewed, with the offset of Emacs's time zone at that time.
- A query that reads a table as of another time gives a read-only result. Such a query has a temporal clause, as in `FOR SYSTEM_TIME ALL` on SQL Server, MariaDB, DB2 and XTDB, or Oracle's `AS OF TIMESTAMP` or `VERSIONS BETWEEN`, or starts with XTDB's `SETTING`. Its rows may be past versions, and an edit or deletion by key changed the current row instead.

## 0.5.3 - 2026-10-02

### Added

- A result of a simple query of CTEs, such as `WITH c AS (SELECT * FROM t WHERE ...) SELECT * FROM c`, can be edited like a result of `t`. Clutch follows the CTEs to the table they read, selects its row identity there (primary key, unique key, or Oracle ROWID, PostgreSQL ctid or SQLite rowid) and carries it out through each CTE, so an edit changes exactly the row shown even when the query leaves the key out. Column aliases and CTE column lists map back to the table's own columns, and a CTE named like a table hides it as in SQL. CTEs that join, group, aggregate or combine rows, recursive ones, and a CTE that the query reads more than once leave the result read-only, as does a name whose meaning depends on the database, such as one naming a later CTE, or a CTE named like a column, as in `WITH name AS (SELECT name FROM people)`. A CTE column list over `SELECT *` keeps rows deletable but no column editable, because only the table knows the order of `*`.

### Changed

- A simple query of a CTE, such as `WITH r AS (SELECT ...) SELECT id, name FROM r`, counts, filters and sorts on the server like a query of a table, where those commands were refused before. Clutch keeps the WITH clause in front of the derived table it wraps the main statement in, because SQL Server rejects WITH inside a derived table.

### Fixed

- A server-side WHERE filter (`W`) with a `%` in it, such as `name LIKE 'a%'`, no longer ends in "Not enough arguments for format string" after the filter applies, and its message shows a MySQL backquote as typed rather than as a curved quote. A failed schema refresh whose error contains a `%`, as MySQL's `Access denied for user 'u'@'%'` does, reports that error instead.
- `W` asks for a column and its condition each time it is pressed. With a filter active it used to read a whole WHERE condition instead, so typing a new condition such as `> 2500` sent `WHERE > 2500`, and the empty answer its prompt offered for clearing returned the current filter, which ran again. Text other than a column name at the column prompt is now the whole condition, which used to need an empty answer that the column at point turned into that column. A filter the server rejects reports the error and leaves the result and its filter as they were, where the result buffer used to show only the error, with `W` refused and `g` rerunning the failed SQL; "Filter applied" shows once the filtered result arrives.
- `g`, and the refresh after submitting staged changes, keep a server-side filter. They reran the filtered SQL without the filter it came from, so the new result had no filter to change, refused `W`, and was read-only because its rows were read through the filter's derived table.
- INSERT copy and export name a table's own columns where the query renames them, as in `SELECT id AS k FROM t`, instead of the aliases.
- A SELECT whose WITH clause modifies data, as PostgreSQL allows in `WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d`, runs once as written instead of being paged, so moving to another page no longer runs the modification again; all its rows show on one page. It asks for the confirmation that the statement in its WITH clause would, and marks a Manual transaction dirty.
- A DELETE after a WITH clause, as in `WITH old AS (...) DELETE FROM t WHERE ...`, asks for confirmation like a plain DELETE.
- A DB2 or H2 SELECT over a data change table, such as `SELECT * FROM FINAL TABLE (INSERT INTO t ...)`, runs once as written instead of being paged, so moving to another page no longer runs its INSERT, UPDATE or DELETE again. It asks for the confirmation that statement would, and marks a Manual transaction dirty.
- `SELECT ... INTO`, which creates a table on PostgreSQL and SQL Server, runs as written. A query of one table failed with a syntax error after Clutch added a row identity column to it, and any other, such as a join or a query over a CTE, filled the new table with only the first page of rows, 501 by default, without a warning. It now also marks a Manual transaction dirty; MySQL's `SELECT ... INTO` a file or variables does not.
- `C-c C-c` right after `C-c C-p` submits the staged changes. The preview took the focus, so the key reached `sql-mode` in the preview buffer and failed with "No SQL process started"; the preview now shows in another window and leaves point where it was.

## 0.5.2 - 2026-10-02

### Added

- PostgreSQL, MySQL and JDBC statements run without blocking Emacs. The console, REPL and result buffers stay usable, the running statement's first line shows an amber fringe marker that turns into a red square while it is being cancelled, and `C-g` in those buffers cancels it, reporting the server's verdict. Until it finishes, its connection refuses other commands; a batch runs one statement after another the same way. PostgreSQL needs pgsql.el 0.2.0 and MySQL needs mysql.el with `mysql-query-async`; other backends block as before. Such statements have no client-side idle timeout, and by default no database-side one either, so they run until they finish or are cancelled. JDBC still fetches the rest of a result page synchronously after the statement finishes.

### Changed

- `clutch-query-timeout-seconds` defaults to nil instead of 30, so PostgreSQL and JDBC statements no longer stop after 30 seconds, or 25 on JDBC, unless a limit is configured; a limit configured on the server still applies. JDBC requests that Emacs waits for, such as fetching a further page, still time out within `clutch-jdbc-rpc-timeout-seconds`. With pgsql.el 0.2.0, a PostgreSQL request that Emacs waits for is cancelled on the server when it reaches `clutch-read-idle-timeout-seconds`; an older pgsql.el closes the connection and leaves the statement running.
- Pinned the published clutch-jdbc-agent 0.2.26, which reads a query timeout of 0 as no limit and no longer sets its network timeout on the session that runs statements, so a long JDBC statement runs until it finishes or is cancelled.
- A batch of statements confirms every risky statement before the first one runs, instead of asking between statements, so a declined confirmation runs nothing.

- A running query shows its elapsed time, counting in tenths of a second, in the mode line and the result footer instead of a spinner.
- Durations of one second or more read as seconds plus milliseconds, such as `1s 234ms` instead of `1.234s`, in the result footer and in the rows-loaded, completion, and failure messages.
- MySQL `:tls` and `:ssl-mode` are passed to mysql.el, which parses them itself: the strings and the `disabled` and `off` symbols work as before, uppercase symbols such as `'DISABLED` are no longer accepted, and option conflicts are reported in mysql.el's wording.
- A refreshed schema cache is installed in one step (about 23 ms for 100,000 table names) instead of in idle-timer slices, so `clutch-schema-cache-install-batch-size` is removed.
- Every object picker reports the `clutch-object` completion category, including the multi-match and "Jump to target" pickers, which reported none.
- Removed unused facade helpers and parameters: `clutch-db-referencing-objects`, which nothing called; `clutch-db-object-source`, which only each adapter's `clutch-db-object-definition` called; `clutch-db-sql-has-top-level-clause-p` (use `clutch-db-sql-find-top-level-clause`); the LOAD-OPTIONAL argument of `clutch-backends`, which now always loads optional registries; the STRICT-LEADING-SPACE argument of `clutch-db-sql-semicolon-statement-bounds-at-offset`, which now always applies it, so DIALECT is its third argument; and the TABLE-LIKE-ONLY and CATEGORY arguments of `clutch-object-read`.

### Fixed

- Disconnecting a JDBC connection while its statement runs no longer waits up to five seconds behind the statement while the agent keeps the session; the agent drops the connection at once, and the statement reports that its outcome is unknown.
- MongoDB null values no longer turn into empty arrays in insertOne, insertMany and replaceOne snippets, in JSON cell display, or in re-rendered helper commands.
- JSON viewers, describe buffers and JSON sub-editors no longer fail with `void-function` in an Emacs built without tree-sitter; they fall back to `json-mode` or `js-mode`.
- In MySQL buffers a backslash-escaped quote such as `'it\'s'` no longer hides the rest of the statement from table completion, alias lookup and the always-true `WHERE` check, which let `DELETE ... WHERE name = 'it\'s' OR 1 = 1` run without the high-risk confirmation.
- Jumping to a table alias works for an alias that follows an unaliased table, such as `o` in `FROM users JOIN orders o`.
- MongoDB, Redis, ClickHouse and generic JDBC connections reconnect automatically after dropping, as the other backends do, instead of reporting "Not connected".
- Browsing an object from a buffer other than its query console appends the query at the end of the console instead of wherever the console's point was.
- PostgreSQL `timestamptz[]` cells show their timestamps as text, as a single `timestamptz` cell does.  An element with fractional seconds made the cell fail to render, and whole-second elements showed as epoch numbers.
- PostgreSQL array cells show SQL NULL elements as `null` instead of `{}`, and the edit buffer of such a cell starts from that text.  Saving the old `{}` text failed, or in a text array stored the string `#s(hash-table test equal)` in place of each NULL.
- A PostgreSQL `json` or `jsonb` cell holding JSON `null` shows `null` instead of `:null`, and so do its edit buffer and copied SQL.  Saving the `:null` text failed with PostgreSQL's invalid JSON error.

## 0.5.1 - 2026-09-25

### Changed

- Copy and Export menus now state their current-cell/selection and all-result scopes; Export explicitly notes when an active local filter is ignored without changing exported data.
- Result footers prioritize transaction state and staged changes over row statistics and sorting, and shorten long sort/filter labels while preserving their complete text in hover help.
- Required one explicit `YES` confirmation by default before `TRUNCATE` or an `UPDATE`/`DELETE` without an effective `WHERE`. `clutch-high-risk-query-confirmation` can switch these high-risk statements to an ordinary prompt or disable their confirmation, and they no longer stack a second generic destructive-query prompt.
- Removed unused `clutch-db-sql-has-top-level-limit-p` and `clutch-db-sql-has-top-level-offset-p` helpers. Use `clutch-db-sql-has-top-level-row-limit-p` when guarding bounded-query rewrites.
- Removed the unwired row-marking state that no command could set; the public `clutch-marked-face` remains for themes.
- Removed the unused `clutch-db-sql-context-statement-bounds` helper and folded `clutch-db-sql-semicolon-statement-bounds` and `clutch-db-sql-count-derived-table-body`, which each had one caller, into those callers.
- The interactive JDBC driver installer no longer offers the slf4j-api and slf4j-nop companion jars as top-level drivers; they still install automatically with their parent driver. orai18n stays installable on its own.

### Fixed

- Showed each value of a MongoDB `distinct()` result on its own row. mongodb.el returns the values as a vector, which the result grid displayed as a single JSON array cell.
- Kept a result buffer's mode name when its query is re-run; `g` renamed the mode to "clutch".
- Accepted whitespace between a MongoDB helper's name and its argument list, as in `db.users.find ({})` or `.limit (5)`; the parser took the whitespace for the opening paren and failed with an empty constructor name.
- Offered every PostgreSQL overload of a function when resolving an object by name beyond the local cache; the on-demand search merged same-name routines by name, type and schema, which dropped all overloads but the first.
- Matched the object at point through Oracle's prefix search instead of listing every table-like object first. On an Oracle schema with 33,460 table-like entries, `clutch-jump` and the other at-point object commands resolved a table in 77 ms instead of 1.8 s, and no longer stream the whole catalog on every invocation. A backend opts in through `clutch-db-object-name-search-p`; every other backend keeps matching against its listing.
- Made row identity resolution cheaper and visible. It runs synchronously before every statement: a table without a primary key previously enumerated every index in the schema on each query (seconds on large Oracle schemas) and nothing cached the answer. The lookup now asks for that table's indexes only, the result is reused per relation until a schema refresh, reconnect, schema switch, or any statement that returns no result set (DDL, `USE`, `SET search_path`) discards it (failed lookups are not cached), and `clutch-debug-mode` records each resolution with its table, chosen candidate and duration. A table without a unique index also no longer fetches column details on that path, which was three quarters of the remaining first-resolution cost.
- Validated insert-form fields only after `clutch-insert-validation-idle-delay`, as its documentation states, instead of also re-validating synchronously on every keystroke. Every field edited before the delay expires is validated, not only the last one.
- Restarted the shared JDBC agent after `clutch-jdbc-install-driver` only when the command downloaded a driver or removed a conflicting Oracle jar. Re-running it for drivers that were already installed no longer ends every live JDBC session and its uncommitted work.
- Stopped Emacs from stalling after a long SQL paste. Eldoc, completion and the other context features find the statement at point by scanning the whole buffer for top-level semicolons from Lisp, one callback per character, and then masked the statement the same way, so on a 4 MiB paste the first Eldoc hint on a trailing identifier took about 0.5 s, `completion-at-point` after the terminating semicolon about 1.7 s, and with automatic completion every keystroke paid it again. The scanner now jumps between literals, comments, parentheses and the characters a caller asked for with a regexp search, the scan is cached per buffer change and reused up to the edited statement, and completion stops at a statement's terminating semicolon instead of offering the previous statement's columns. The same 4 MiB paste now takes 63 ms for that hint, 29 ms for that completion, and 3 ms per keystroke in a script; a single 4 MiB statement still rescans on each keystroke, in about 60 ms. Execution splits statements with the same scanner, so `clutch-execute-buffer` on that paste prepares its statements in 33 ms instead of 290 ms. Every dialect rule is unchanged: strings, `--` and `/* */` comments, quoted identifiers, PostgreSQL dollar quotes and MySQL backslash escapes split statements exactly as before.
- Reduced per-keystroke work in SQL consoles: statement-context lookups scan the buffer once instead of twice, keyword completion candidates are computed once, delimited bulk import no longer allocates a string per character, and MongoDB console indentation uses one syntax scan per line instead of a character-by-character buffer walk.
- Released connections that reconnecting left behind. Connecting over a dead connection now tears down its old transport, so a stale SSH or container tunnel no longer outlives each reconnect; a failure or quit while the old connection is torn down now disconnects and releases the freshly built one instead of orphaning it; and the JDBC agent's process buffer is killed with the process on every restart instead of accumulating hidden buffers.
- Display SQL execution status as colored dots in the left margin on text terminals, using the graphical marker faces and preserving existing wider margins.
- Kept the schema listing off describe and the object warmup. Describing a table read a full listing of the schema's browseable objects twice (to find its indexes, then its triggers) and each background warmup category listed it again; on a 32,780-table Oracle schema every listing cost 1.3 s, so a describe spent over 3 s before fetching its own metadata and paid it again right after connecting. Both now read only the warmed categories, and on Oracle the listing the object picker still needs is kept for one schema cache generation; other backends keep listing it on each use, because their objects also change through ordinary commands such as Redis writes. Resolving the object at point on a backend that searches by name (Oracle) stopped listing the schema too: it uses the prefix search plus the warmed categories, so a describe two seconds after connecting resolves in half a second instead of ten.
- Parsed `SELECT *` row-identity augmentation independently of the buffer's syntax table, so multi-line statements executed from SQL buffers no longer inject `SELECT nil.*` (MySQL error 1051, "Unknown table 'nil'"). A bare `*` whose table qualifier cannot be derived is now left unaugmented instead of producing invalid SQL.
- Matched SQL clause keywords the same way from every buffer, and never inside a name that contains `_`, `#` or `@`. From a SQL buffer, a clause split across lines (`ORDER` / `BY`) and a semicolon followed by a newline went unseen: SQL Server paging appended a second `ORDER BY`, and `DELETE ... WHERE 1 = 1` followed by such a clause skipped its `YES` confirmation. From any buffer, columns such as `valid_from`, `group_id` and `credit_limit` matched the keyword after the underscore, which took `FROM` for the source table, turned off row editing and server-side rewrites, or ran the query without a row limit. An Oracle name such as `valid#where` or a SQL Server variable such as `@where` also hid a missing `WHERE` from the full-table `UPDATE`/`DELETE` confirmation.
- Left hidden row identity columns out of a select list that contains a comment or optimizer hint, and qualified a lowercase `select *` whatever `case-fold-search` is. Columns appended after a trailing `--` comment were commented out along with `FROM`, and Oracle rejects extra columns after `SELECT /*+ hint */ *` or an unqualified lowercase `select *` (ORA-00923).
- Kept the clauses that paging, sorting, counting and filtering add to a statement out of its trailing comment. A `SELECT` whose last line ended in a `--` comment failed on Oracle with ORA-00907 (missing right parenthesis); on other backends it fetched the whole table with every page starting at the first row, and its row count and filters failed.
- Listed a table's indexes and triggers in describe on JDBC connections before the object warmup has loaded them, by asking the agent for that table's objects only. On Oracle, whose warmup takes seconds on a large schema, both sections were silently left out until it finished.
- Ran a region or buffer that ends with a comment after its last semicolon, instead of running the comment as a statement of its own and failing with "Statement 2 failed".
- Preserved JSON serialization and clipboard read errors instead of misreporting them as invalid JSON or an empty kill ring.
- Stopped re-cropping the result header on every redisplay. The header-line is evaluated on each frame; a horizontally scrolled crop is now kept per offset, font width and header string, so a 31-column result spends 0.2 ms per frame while scrolled instead of up to 3 ms, and at offset zero the rendered header is returned as is instead of being truncated to its own width.
- Rejected stale JDBC handles before sending requests, so restarting the agent cannot redirect old queries or disconnects to a new connection with a reused numeric id.
- Cached successful empty column metadata until schema refresh, avoiding repeated completion requests for empty collections or tables.
- Ignored collection-like text inside MongoDB strings and comments when resolving field completion, without copying and scanning the whole preceding buffer.
- Kept query page ranges and totals independent of current-page filtering. Matching-row counts are shown separately, and zero-match pages explain how to change or clear the filter, including after adding or discarding a staged insert.
- Removed an unused whole-buffer table-name scan from SQL completion; current-statement table/alias caching and completion candidates are preserved.
- Cleared stale NULL/default field state on single-row CSV/TSV import, including cloned rows; submitted values now match the imported text.
- Preserved UTF-16 byte order and line endings with a single BOM across export batches, and selected compression from the requested filename even when a symbolic link points to a differently named target.
- Resolved local SQLite filenames against the command source directory before connection caching, preserving special in-memory and temporary database names.
- Indexed MongoDB document grids in linear field traversal while preserving sparse fields, type categories, duplicate-key lookup behavior and original source documents.
- Kept native MySQL Manual-mode staged batches inside transactions opened by result-set queries when using the corresponding mysql.el EOF-status fix.
- Pinned the published clutch-jdbc-agent 0.2.23 and its verified release checksum. It retains the 0.2.22 SQL diagnostics and value-conversion fixes, reclaims idle per-connection locks, and reuses centralized integer validation for diagnostics.
- Pinned the published clutch-jdbc-agent 0.2.24, which runs Oracle schema-wide listings (`get-tables`, `get-sequences`, `get-procedures`, `get-functions`, and `get-indexes`/`get-triggers` without a table) on a third, lazily opened session. Queries issued while the background object warmup lists an Oracle schema no longer wait for that listing to release the metadata session before their row identity lookup can run; an account that cannot open a third session keeps listing on the metadata session, and other products keep two sessions and an unchanged request path. The agent also validates an idle metadata or bulk session before using it, after `clutch-jdbc-validate-after-idle-seconds`: a session silently dropped by a NAT or firewall made the next metadata request wait 30 seconds and then end the whole connection, losing an uncommitted transaction.
- Pinned the published clutch-jdbc-agent 0.2.25. A schema switch on Oracle now closes the cursors of the listing session it drops, so a listing paged across the switch reports an unknown cursor instead of reaching the closed session, and when a metadata or listing session fails the agent forgets all of its cursors without calling into the dead driver.
- Bounded column sizing for long values and reduced repeated list traversal in local aggregation, filtering, and CSV/TSV formatting and copying. INSERT exports resolve the target table once per batch, and Org copying computes widths in one pass. Full table rendering now copies fewer intermediate strings while preserving cell properties and Unicode behavior.
- Released value-dependent pixel-render caches on every newly installed query result, while retaining compatible font measurements and cache reuse within the current result.
- Collected pageable export rows in linear time. CSV, TSV, INSERT and UPDATE file exports now format and write one batch at a time, preserve the selected encoding and a single BOM, and replace the destination only after success. Exports follow symbolic links without replacing the links themselves and preserve filename-based transformations such as gzip compression.
- Preserved schema-qualified INSERT targets when cloning, submitting, or exporting result rows. Literal `NULL`, SQL NULL, and empty strings remain distinct through insert forms and staged-insert reopening; explicit insert commands select NULL, empty text, or the server default. Cancelling a JSON child editor leaves the parent insert field's value and state intact.
- Kept incomplete JDBC CLOB values marked as previews and rejected lossy edits, clones, and exports before writing data. Completeness uses JDBC UTF-16 lengths, so complete short CLOBs, including emoji and empty text, remain usable as text.
- Preserved TOP, FETCH and OFFSET clauses in query pagination, filtering, counting, and full-result export so rewrites retain the original bounded row set. TOP and FETCH detection respects clause context, keeping ordinary column, table and alias names pageable.
- Kept the SQLite adapter connection on SELECT, DML and parameterized results, preserving the result buffer's live connection context.
- Kept repeated `n` / `M-n` result-row navigation in the last data cell instead of falling back into the non-data row-number gutter, where further row navigation stopped working.
- Kept graphical result headers aligned with rows after `C` column jumps and horizontal Tab paging. Result-body cells now use the same explicit pixel-padding representation as headers on every supported Emacs version, so a horizontal-scroll position inside a cell cannot make Emacs crop the two grid layers differently.
- Kept Result Browser row numbering and data-edge navigation inside the grid. Native line numbers now stay disabled across query refreshes, while `{` and `}` move to the first and last visible data columns without entering the virtual row-number prefix or moving beyond the final cell.
- Kept Result Browser cursor details inside its own footer instead of overwriting Emacs's shared `mode-line-position` and leaking query row/column text into unrelated buffers.

## 0.5.0 - 2026-08-17

### Breaking Changes

- Native PostgreSQL now requires [`pgsql.el`](https://github.com/LuciusChen/pgsql.el) instead of `pg.el` / `pg-el`. Install `pgsql` from MELPA (or from a source checkout) before using `:backend pg`.

### Changed

- Replaced PostgreSQL protocol workarounds in the Clutch adapter with `pgsql.el` public APIs for connections, prepared values, result metadata, transaction status, errors, escaping, and cancellation; protocol framing, authentication, TLS, type decoding, and synchronization now stay in the protocol package.

### Fixed

- Pinned clutch-jdbc-agent 0.2.20 and its verified release checksum. Oracle drivers that reject optional explicit savepoint release no longer break staged-batch cleanup; rollback and release also invalidate every later opaque savepoint handle so Clutch cannot reuse database state that JDBC has already discarded.
- Kept deferred native column completion inside the schema metadata lifecycle. PostgreSQL, MySQL, and MongoDB no longer query or cache columns for a parsed table absent from the refreshed schema; a failed background load waits for an explicit schema refresh instead of retrying on every keystroke, and idle metadata calls on one native connection are serialized so MongoDB cannot start a second command on an already busy client.
- Kept DuckDB's default `main` schema visible in schema switching by filtering `duckdb_schemas()` to the current catalog instead of excluding schemas DuckDB marks as internal; the `system` and `temp` catalogs remain hidden.
- Allowed PostgreSQL array parameters with explicit dimension bounds, such as `[0:2]={1,2,3}`, by passing them through as native array syntax instead of rejecting them. Result decoding still normalizes arrays to vectors and does not preserve explicit bound metadata.
- Kept native PostgreSQL responses synchronized through completion input, server errors, and cancellation so later queries and metadata can reuse the connection safely.
- Preserved PostgreSQL boolean false values as `false` instead of displaying and exporting them as SQL NULL. The native pgsql.el boundary assigns SQL NULL `pgsql-null`, normalizes it back to Clutch's NULL representation afterward, and carries false mutation parameters back to PostgreSQL without turning them into NULL.
- Displayed and copied PostgreSQL boolean true as `true` to match `false`, instead of pgsql.el's raw `t` rendering. Result tables, cell previews, copy/export, and edit-buffer prefill now all use the same `true`/`false` spelling.
- Stopped JDBC boolean false from leaking Clutch's private JSON false sentinel into results. The JDBC row boundary now normalizes decoded JSON false — including values nested in lists and vectors — to the generic `:false`, so false cells display and copy as `false` and edit back as a real boolean instead of a literal sentinel string.
- Sorted numeric result columns by exact decimal and exponent magnitude, including arbitrarily large values and deterministic infinity/NaN ordering, without lossy float conversion.
- Kept simple single-table `SELECT ... LIMIT ...` results editable when a safe row identity is available. A top-level page tail still disables server-side pagination, filtering, sorting, and count rewrites, but no longer discards the independently verified source table used by staged edits and deletes.
- Kept graphical Result Browser headers aligned with rows when `text-scale-mode` changes the buffer font. Result buffers now opt header lines into buffer-local scaling, avoid applying the default-face scale twice through mode-line inheritance, and measure column content with the same default-face remappings used by redisplay.
- Kept graphical Result Browser columns aligned when the truncation ellipsis is wider than one logical cell in the active font or its fallback. The font-metric probe now includes the same `…` glyph emitted by truncated cells, so Clutch automatically selects its pixel-aware layout before the extra glyph width can shift later columns.

## 0.4.0 - 2026-07-31

### Breaking Changes

- Renamed the public staged-mutation commands from `clutch-result-commit` to `clutch-result-submit` and from `clutch-result-insert-commit` to `clutch-result-insert-stage`. The names now distinguish local staging, submission to the database session, and `clutch-commit`, which alone commits a Manual-mode server transaction. `C-c C-c` is unchanged, and no compatibility aliases are retained.

### Added

- Added full-result TSV export with delimiter-aware quoting, automatic paging for pageable queries, and the same explicit spreadsheet-friendly encoding choices as CSV. Copy and Export now use consistent Transient menus with headers enabled by default; Export also exposes Clipboard/File as a destination switch.

### Fixed

- Pinned clutch-jdbc-agent 0.2.19, which keeps the JSON protocol on a dedicated stdout handle and redirects third-party Java `System.out` messages to captured stderr before loading drivers. Snowflake external-browser login status and equivalent JDBC driver console output can no longer corrupt protocol framing.
- Made staged Result Browser submissions atomic in the connection's existing transaction mode, matching DataGrip's data-editor model without exposing partial retries. In Auto mode, `C-c C-c` validates and commits the submitted batch automatically on transaction-capable backends, rolling it back on statement failure. In Manual mode, it wraps that submission in a savepoint, so a later statement failure removes this batch's earlier statements while preserving pre-existing user work; successful work stays pending until explicit commit or rollback. MySQL and PostgreSQL use native savepoints, while JDBC uses standard savepoint primitives from agent 0.2.18 and rejects unsupported drivers before staged DML starts. A failed recovery or unknown commit outcome, including explicit `clutch-commit`, marks the transaction Uncertain and blocks further queries, commit, and transaction-mode changes until rollback or reconnect; recovery restores a usable session without claiming that an uncertain commit did not happen.
- Kept graphical result grids aligned across Emacs redisplay versions. Emacs 30 and later use `min-width` for result-body values, improving mixed-glyph and custom-display alignment; Emacs 29 uses explicit pixel padding because its redisplay does not enforce those widths reliably. Headers retain explicit pixel padding through Emacs 30, while Emacs 31.1 and later use safely terminated `min-width` carriers after upstream fixed mode-line string handling; the carrier accounts for fonts that paint the nominally zero-width terminator as one pixel. All paths retain the same logical widths for navigation, horizontal scrolling, and terminals.
- Made automatic child-frame cell previews wait for a configurable idle delay and hide stale content immediately when point moves to another cell, preventing the preview from visibly following navigation across adjacent rows.

## 0.3.0 - 2026-07-28

### Breaking Changes

- Removed the `:ssh-tunnel` saved-connection parameter, its `direct-first` route probing and fallback, and `clutch-ssh-direct-first-probe-timeout-seconds`. The old key now fails fast. Define separate direct and `:ssh-host` saved connections, optionally sharing one `:profile-entry`; `:ssh-host` now unconditionally requests an SSH tunnel.
- **Result-cell preview overhaul:** Removed the `V` live-view commands, their bottom-window viewer, and freeze/refresh/quit controls.  `v` remains the explicit full value viewer; optional automatic child-frame previews are now controlled by `clutch-cell-preview-style`, appear only for visibly truncated cells, fit tightly to their formatted content, follow window resizing, use a theme-relative contrasting surface, and silently stay disabled on unsupported displays.
- Removed the public `clutch-execute-query-at-point` and `clutch-execute-statement-at-point` commands.  Use `clutch-execute-dwim`, `clutch-execute-region`, or `clutch-execute-buffer`; select a region first when exact execution boundaries matter.
- Removed the undocumented `clutch-execute` command and its direct arbitrary-buffer execution behavior.  Execute through the connection-local DWIM, region, or buffer commands; the explicit indirect-edit workflow remains available for SQL embedded in other source buffers.
- Removed the ClickHouse-only `clutch-switch-database` command.  Use `clutch-switch-schema` for every backend; ClickHouse still selects a database by reconnecting internally.
- Removed `clutch-switch-console`.  `clutch-query-console` now lists both open consoles and saved connections, including open temporary and SQLite consoles.
- Removed the table-specific `clutch-describe-table`, `clutch-describe-table-at-point`, and `clutch-browse-table` commands.  Use `clutch-describe-dwim` or `clutch-act-dwim`.
- Removed the standalone `clutch-result-insert-mode` entry point and its public map/hook.  Open insert forms with `clutch-result-insert-row` from a result.
- Removed the `:tramp` saved-connection parameter spelling.  Use `:tramp-default-directory` for explicit TRAMP connection origins.
- Native MongoDB now requires mongodb.el's public connection host, port, and username accessors. Update mongodb.el when Clutch reports a missing public API instead of relying on configured parameters that may not describe the effective endpoint.
- Reduced the native MongoDB console to common reads, generated single-document mutations, `runCommand`, and `ObjectId` / `ISODate`.  Database switching now uses `clutch-switch-schema`; dedicated admin/index helpers, database aggregation, multi-document mutations, cursor `batchSize` / `comment`, and numeric/timestamp constructor aliases were removed.
- Generated Redis hash Browse now requires Redis 6.2 or newer because bounded sampling uses `HRANDFIELD`.  On older servers, issue `HSCAN` or `HGETALL` manually instead.

### Added

- **Explicit DEFAULT cell editing:** Single-cell edit buffers now show `Set NULL` only for nullable columns and `Set DEFAULT` only for columns and backends that support it.  DEFAULT remains staged SQL syntax rather than a bound string, and displays as `<default>` with the NULL placeholder face.
- Added backend-owned namespace switching through the shared `clutch-switch-schema` entrypoint: file-backed DuckDB can switch schemas within its current catalog, MongoDB enumerates visible databases through `mongodb.el`, and ClickHouse keeps reconnect-based database switching without leaking its mechanics into the command layer.

### Documentation

- Replaced the root `README.org` with GitHub-flavored `README.md`, moved the built-in SQLite Quick Start to the top, rewrote capability and installation sections around user outcomes, added README authoring guardrails, and updated active repository references to the new path.

### Fixed

- Stopped treating every known tabular SQL command as SELECT-pageable. `SHOW`, `DESCRIBE`, and `EXPLAIN` now execute unchanged as non-pageable result grids; only `SELECT` and SELECT-producing CTEs receive automatic pagination and row-identity preparation. This fixes MySQL `SHOW INDEX` syntax errors, PostgreSQL `SHOW` failures, changed `EXPLAIN` semantics, and equivalent JDBC-dialect breakage. Regression coverage also pins the existing non-pageable handling of SQLite `PRAGMA` / `VALUES` / `RETURNING` and stored-procedure calls.
- Converged the three end-of-session paths on one teardown transition, so closing a live connection, releasing an already dead one, and preserving one for reconnect no longer each spell out their own step sequence. The differences between them are now guarded lines in a single function with a test asserting each kind's steps, which is how a step added to one path but forgotten in another gets caught.
- Bounded object-completion metadata enrichment by time as well as candidate count. Redis answers each candidate's value type with its own round trip, so the previous 64-candidate cap still let one completion display block for the round-trip time of 64 keys — noticeable on a remote server and no longer interruptible by typing. Enrichment now stops at a 0.05s budget per affixation call; unenriched candidates keep their discovered type and are filled in by later calls as earlier results cache.
- Taught the SQL scanner which dialect it is reading. Statement splitting, masking, and context bounds now take a dialect plist derived from the connection's `sql-product`, so a MySQL escaped quote no longer ends a literal early -- previously `UPDATE t SET note = 'it\\'s here; keep' WHERE ...` split at the semicolon inside the value and sent the fragment as a statement. PostgreSQL dollar-quoting reaches context bounds through the same parameter, so completion and Eldoc split statements the way execution does.
- Extended dialect coverage to engines the `sql-product` mapping missed: Snowflake and ClickHouse have no `sql-mode` product, and Redshift's PostgreSQL 8.0 lineage always processes backslash escapes, so all three now register explicit lexical rules (backslash escapes and dollar-quoted bodies) that statement splitting, JDBC literal escaping, and buffer-side statement selection consult through the connection.
- Stopped rewriting jsonb's question-mark operators as PostgreSQL placeholders. Parameter substitution and the PostgreSQL `$N` rewrite now share one placeholder scanner that passes `?|` / `?&` through, accepts `??` as the spelling for a bare `?` operator, skips dollar-quoted bodies, and reads literals with the connection's dialect; the PostgreSQL rewrite also verifies the placeholder count against the supplied parameters so an operator taken for a placeholder fails loudly instead of binding parameters to the wrong positions.
- Made the REPL execute only when the trailing semicolon really ends a statement. A semicolon at end of line inside an open string literal used to execute the fragment before it, sending half a statement with an unterminated literal; input now keeps accumulating until a top-level terminator, judged with the connection's dialect.
- Kept lost-transaction evidence across connection retirement. The preserve teardown cleared the transaction-dirty flag along with everything else, but for a session that died holding uncommitted DML that flag is the only record the server rolled the transaction back — with it gone, `clutch-commit` on the replacement session reconnected and committed an empty transaction instead of refusing, and reconnect stopped reporting the loss. Preserve now keeps the flag for `clutch--lost-transaction-p` to consume; the two tests that had pinned the clearing as expected now pin the survival.
- Made MongoDB generated mutations target the documents they came from. mongodb.el's decoder used to produce values its encoder could not read back — a decoded ObjectId re-encoded as an embedded document, so an update or delete keyed on a decoded `_id` silently matched nothing, and decoded arrays could not re-encode at all. mongodb.el's codec is now bijective (arrays decode to vectors, empty documents and empty arrays stay distinct from null, non-finite doubles and every non-scalar type round-trip through their Extended JSON tags), and a regression test pins that an `_id` filter built from a decoded document encodes as a real ObjectId.
- Scoped the JDBC RPC-timeout fallback to the connection that timed out, and gave the release a path that actually lands. The shared agent serves requests on a thread pool, so one stuck JDBC call — easiest to trigger through metadata introspection, which has no server-side statement timeout — says nothing about other connections' sessions; the previous fallback killed the whole JVM, destroying every other JDBC connection and their open transactions (Oracle sessions default to manual commit). A silent request now retires only its own connection and asks the agent to drop it through the new lock-bypassing `force-disconnect` op (agent 0.2.17): the ordinary disconnect queues behind the very locks the stuck call is holding, so it could never land, while the forced release removes the session immediately and closes its resources off-thread. The process-wide reset remains for a dead agent process and for requests no connection owns, such as the startup handshake and connect; older agents answer `force-disconnect` with an unknown-op error that is ignored, leaving behaviour no worse than before.
- Stopped re-hashing the JDBC agent jar on every logical connect. The 2.4MB checksum cost 10-20ms per connection while verifying nothing the already-running JVM cared about; verification now happens where integrity matters — shared-JVM startup and right after download. Agent 0.2.17 also cheapens every response line: values serialize straight to UTF-8 bytes over the raw file descriptor with exactly one flush per protocol line instead of materializing an intermediate UTF-16 string and double-flushing through `System.out`, and fractional-second formatting drops its per-value format-spec parse and regex compile.
- Made MySQL values arrive as the server sent them. mysql.el decodes BLOB and binary-charset columns to raw bytes instead of corrupting them through UTF-8 decoding, and DECIMAL values keep their exact digit string in both protocols instead of rounding through a float, so a DECIMAL cell now displays the stored digits exactly. Interrupted MySQL sessions also fail closed once any part of a response has been consumed — a cancelled or abandoned query can no longer leave a connection that silently feeds the previous response to the next command, while a query interrupted before its response started still recovers in place through the out-of-band cancel-and-drain path.
- Stopped connection transports from surviving an interrupted connect. Connection building only translated `clutch-db-error`, so a `C-g` while the database connect waited — or any other error class — crossed the function without stopping the SSH tunnel or TRAMP forward it had just started, leaving an `ssh -N` process running with nothing tracking it. The same window existed inside tunnel startup itself, whose readiness wait is quittable before any owner knows the process. Both now clean up on every non-success exit.
- Escaped backslashes in JDBC string literals for ClickHouse and Snowflake, whose literals read one as an escape. The escaped literal is concatenated into executed SQL by foreign-key navigation and ClickHouse table discovery, so a value ending in a backslash closed the literal early. Engines that keep backslash literal are unchanged, because doubling it there would store a character the user never typed.
- Stopped routing a commented or newline-led SQLite `SELECT` to the DML path, which ran the statement and discarded its rows. Leading comments are stripped before the keyword test, and whitespace is matched explicitly rather than through `\\s-`, which resolved against `sql-mode' syntax where newline ends a comment instead of being whitespace.
- Closed the backend connection when initialization fails or is quit. Initialization runs statements, so the backend already held a socket that no caller had a reference to.
- Gave the JDBC agent process an explicit UTF-8 coding system rather than inheriting the locale's, and cleared the reused stderr buffer at startup so a previous agent's output cannot be reported as the current one's startup failure.
- Made top-level SQL clause detection linear instead of quadratic in statement length. Clause, paging, row-identity, transaction-dirty, and completion scans collected their candidate positions by re-searching the rest of the statement at every scanned character. Long generated statements paid for that on every execution and every completion keystroke: a 15 KB statement spent 489 ms in three representative clause checks and now spends 0.32 ms, and per-keystroke completion token lookup on a 5.5 KB statement dropped from 11.4 ms to 0.6 ms.
- Stopped `clutch-commit` from reporting success for a transaction the server had already discarded. A manual-commit session that dies is no longer silently replaced by a reconnect whose empty transaction commits cleanly; `clutch-commit`, `clutch-rollback`, and `clutch-toggle-auto-commit` now report the loss and stop. Automatic reconnect still recovers query workflows, but says that uncommitted changes were lost and marks open DML result buffers as rolled back.
- Recovered the MySQL wire session after a parameterized statement times out. `clutch-db-execute-params` now runs the same cancel-and-drain recovery as plain queries instead of treating the timeout as an ordinary error, which left the connection desynchronized and corrupted every later query on it. The prepared statement is released only after recovery has resynchronized the wire.
- Escaped the symbol in MySQL `HELP` lookups instead of interpolating it into the statement.
- Made `C-c C-m`, `C-c C-u`, and `C-c C-a` available directly in attached SQL Result Browser and Record views when the connection supports manual transactions. Result `C-c C-c` still executes locally staged row mutations; transaction commit remains the separate `C-c C-m` step.
- Fixed Oracle/JDBC staged edits of BLOB and RAW/BINARY columns that could fail with `ORA-01465: invalid hex number`, and updated the agent pin to 0.2.16. Clutch now retains exact JDBC column types and text-BLOB source encodings, transports binary values through a reserved base64 parameter envelope, and preserves the distinction between typed SQL NULL and a non-null zero-byte value. The agent binds non-empty BLOB values through the JDBC binary data interface to avoid Oracle's temporary-LOB round trips, uses an explicitly managed empty BLOB for a non-null zero-byte value, and binds RAW/BINARY-family values with `setBytes`; ordinary prepared parameters keep their existing behavior.
- Kept SQL identifier and keyword completion ahead of global fallback CAPFs regardless of package load order, without depending on Corfu-specific hook reordering.
- Returned point-local Embark object targets with scalar bounds, so `embark-act` on a Query Console table name no longer passes a one-element list as the target end position. Non-default object action labels now use standard keymap menu items instead of advising an Embark private function.
- Reorganized the result dispatch into two balanced workflow rows, kept staged mutation actions together under Edit, and hid pending-only actions until changes are staged without changing any command keys.
- Allowed the native live-test runner to continue under Podman instead of exiting during the macOS-only OrbStack guard.
- Extended the active column-header background across the full cell width instead of highlighting only the label text.
- Suppressed automatic child-frame cell previews while refining a rectangular result selection.
- Made staged SQL mutations fail closed: hidden row-identity columns are verified at their injected trailing positions, computed or uncertain projections are read-only, writable identifiers are reconciled with canonical backend metadata, and multi-statement batches cannot partially commit.  SQLite batches use a real transaction; unsupported autocommit and already-dirty manual transactions fail before execution.
- Kept SQL highlighting enabled when query consoles are created, with dialect state local to each console, object definition, and preview buffer. Connection binding and rebinding select or reset the product deterministically, including Oracle, SQL Server, DB2, and Redshift mappings, without changing the user's global `sql-product` default.
- Updated the JDBC agent pin to 0.2.14. The agent now poisons connections whose timed-out driver work does not stop, serializes each metadata session, redacts embedded JDBC URL credentials, validates exact protocol integers, bounds large response cells, and avoids an unconditional liveness round trip before every query. It also recognizes Oracle `ORA-12592` as a fatal JDBC connection failure, replaces only an affected metadata session, limits recovery to one retry, and invalidates any replacement whose schema cannot be restored. Fatal primary-session responses explicitly invalidate only their local JDBC handle. After a configurable idle interval, the agent validates the primary session before statement creation; only a query-console, REPL, or batch statement proven not to have started may reconnect and run once in auto-commit or a clean manual transaction. Dirty manual transactions, partially completed batches, staged mutations, and failures after statement preparation or execution are never replayed. Manual-commit connection setup now fails rather than silently continuing in auto-commit when a driver lacks that capability. Metadata recovery treats an unsupported `Connection.isValid` probe as unavailable while still replacing sessions after concrete connection failures. Column metadata now includes optional default expressions from standard JDBC `COLUMN_DEF` and Oracle `DATA_DEFAULT`.
- Kept row-identity metadata failures in structured diagnostics instead of displaying raw backend errors as a primary-key warning. Read-only results retain a visible warning icon and color for `row editing unavailable E/D off`; edit and delete commands still surface the precise failure with debug-buffer guidance.
- Bounded native MongoDB find results and Redis key discovery/generated collection browsing.  Redis discovery now has both key-count and SCAN-batch limits, with exact key lookup beyond the initial object snapshot.  MongoDB endpoint labels use required public client metadata, and MongoDB/Redis object paths consistently translate protocol failures to `clutch-db-error`.
- Kept PostgreSQL dollar-quoted function bodies intact during statement selection, and stopped a permanently failing object-metadata category from retrying forever or starving later warmup categories.
- Made fragmented JDBC responses scan incrementally instead of repeatedly from the start of the process buffer, dropped late timeout responses and deferred callbacks for disconnected sessions, required an exact cancel acknowledgement before preserving a session, and bounded fetch batches to 1–10,000 rows.
- Reused warm SQL statement analysis without rescanning the whole query buffer, refreshed only the result footer after aggregation, and coalesced resize bursts through the existing column-width timer.
- Preserved the active `WHERE`-filtered result view after committing staged SQL mutations by refreshing through the result buffer's normal rerun contract.
- Kept connection chrome synchronized across transaction changes and connection loss: headers detect asynchronously closed backends, attached result footers update immediately without stale transaction state, failed query interruption invalidates derived buffers, and DML outcome banners remain intact.
- Isolated schema, table metadata, async refresh, and object warmup state by live connection identity, so simultaneous connections with the same display label no longer share caches or refresh each other's result buffers, and retired connections are not retained by warmup freshness bookkeeping.
- Rejected Oracle URLs configured through generic `:backend jdbc` before connection setup, with guidance to use the Oracle backend and its SQL dialect.
- Prevented point-local DWIM execution from sending detached `--` divider paragraphs before the semicolon-delimited SQL at point.
- Removed hidden connection-construction retries and broad capability fallbacks, so backend failures reach the normal command error boundary with their original cause.
- Stopped hiding native and JDBC disconnect failures or non-database errors during synchronous schema refresh; transport cleanup still runs at the owning connection boundary.
- Replaced PostgreSQL primary-key ordering through `array_position(int2vector, smallint)` with explicit array subscripts over `pg_index.indkey`, restoring row identity and result editing on GaussDB in PostgreSQL compatibility mode while preserving composite-key order.

## 0.2.4 - 2026-07-10

### Changed

- Updated the bundled JDBC agent pin to 0.2.8. JDBC staged mutations now bind positional values through `PreparedStatement` instead of rendering literals into SQL.

### Fixed

- Recovered an idle-timed-out JDBC metadata session independently, restoring its schema and retrying the metadata request once without replacing the healthy primary session or its transaction state.
- Encoded JDBC boolean parameters as JSON booleans, including false autocommit, and made the agent reject non-boolean protocol values.
- Preserved catalog, schema, and table components from qualified JDBC source names when resolving row identity, including delimited SQL Server names.
- Surfaced native MySQL, PostgreSQL, and SQLite metadata failures through the shared backend error boundary; synchronous Eldoc lookups remain quiet while recording recoverable warnings for diagnostics.

## 0.2.3 - 2026-07-10

### Added

- Added `:profile-entry` saved-connection profiles so encrypted pass or `.authinfo.gpg` entries can provide connection metadata while explicit `clutch-connection-alist` keys override profile defaults.

### Changed

- Updated the bundled JDBC agent pin to 0.2.7, adding generic JDBC table remarks while retaining checksum verification against the published jar.
- Unified header-line shortcut hints around status-first text followed by colored key/action pairs.
- Result headers now fall back to built-in text sort indicators (`↕`, `↑`, `↓`) when `nerd-icons` is unavailable, so sortable columns remain visible.

### Fixed

- Finished failed background schema refreshes when the connection closes, so query consoles no longer remain stuck at `[schema...]` after a MySQL metadata query hits a closed process.
- Prevented Query Console Eldoc from looping indefinitely when resolving table aliases in a non-final UNION branch.
- Allowed sorting UNION, grouped, derived, and other non-rewritable query results by falling back to a stable client-side sort of the current page.
- Reduced result-grid render work for wide pages by precomputing visible column metadata, avoiding repeated row-identity extraction while rendering staged state, and fast-pathing ordinary non-JSON/XML cell text.
- Extended graphical font-metric detection to Japanese and Korean fallback glyphs so mixed CJK result grids enable pixel alignment when those scripts do not match Emacs logical cell widths.
- Kept the current result cell selected when clicking the empty window area below the rendered table, while preserving normal cell clicks and mouse drag selection.
- Kept the result cursor on the last rendered row when mouse-wheel scrolling to the bottom of the table.
- Displayed database NULL as `<null>` in value viewers to match result and record cells.
- Opened REPL `SELECT` results in the standard result buffer instead of expanding wide tables inline in the REPL history, and styled REPL prompts, errors, and execution summaries for clearer command history.
- Recreated the REPL's dummy comint process before sending input or printing output so `RET` keeps working after the process disappears.
- Kept semicolons and parameter markers inside quoted SQL identifiers from being parsed as statement boundaries or placeholders, including doubled delimiter escapes in MySQL backticks and SQL Server brackets.
- Routed CTE-prefixed `UPDATE`, `DELETE`, and `INSERT` statements through the DML path instead of treating every `WITH` statement as a pageable query.
- Reported delimiter-only query buffers as empty input instead of dispatching an invalid internal query.
- Avoided broad auth-source password lookups when connection params have no host/user/port target, and avoided resolving saved connection passwords twice during interactive connect.
- Let explicit saved-connection `:backend` values guide backend-specific parsing for `:profile-entry` fields, so profiles can omit `backend` while keeping typed values such as Redis database numbers.
- Kept query consoles with the same display name but different connection identities in separate buffers instead of overwriting the existing console.
- Kept malformed JSON-looking text values in the plain value viewer instead of routing them to the JSON viewer.
- Copied Org tables with display-width alignment and right-aligned numeric columns.
- Required JSON edit sub-editors to start from valid JSON text, keeping invalid insert/edit buffer contents in place with a field-specific error.
- Rendered PostgreSQL array mutation parameters as curly-brace array literals, so editing array cells no longer sends JSON-style `[ ... ]` text as a string.
- Rejected stale edit buffers when the target row or original cell value changes before the edit is finished, avoiding staged updates against replaced results.
- Kept record view, region TSV copy, aggregate, edit/re-edit, and clone-to-insert actions aligned with the currently visible filtered rows, including filters that match no rows.
- Centered the target column in the result window when jumping by column name.
- Preserved the result buffer viewport when returning from cell edit buffers and when query-result refreshes restore the current cell.
- Rendered SQL NULL values in record view with the same `<null>` placeholder used by result cells.
- Allowed `C-c '` to edit fields from record view and refreshed the record view after staging the field edit.
- Avoided staging unchanged cell edits whose editable text still matches the original value, including numeric cells.
- Allowed `C-c C-k` in record view to discard the staged change at the current field.
- Removed the redundant `Field : Value` heading from record view.
- Cleared SQL WHERE-filter state when a new query replaces the result, avoiding stale filters in rerun, sort, and footer state.
- Escaped CSV column names and carriage returns using the same rules as result values so exported records remain structurally valid.
- Required native MongoDB `deleteOne` and `deleteMany` helpers to receive an explicit filter document instead of treating missing filters as `{}`.
- Rejected native MongoDB `insertOne` and `insertMany` helper calls whose payloads are not document values.
- Reduced large-schema completion and object discovery spikes by scanning query buffers once for referenced table identifiers and grouping object-cache entries without repeated list appends.
- Reduced Query Console Eldoc table-comment latency by priming comments from table discovery for MySQL/PostgreSQL and accepting optional JDBC table-entry comments when the agent supplies them.
- Reduced wide result-grid TAB navigation latency by caching normalized header sort indicators and reusing computed column widths during horizontal visibility checks.
- Avoided synchronous foreign-key and insert-placeholder metadata loads while rendering result buffers, and used row-local redraws for staged insert rows when the rendered grid shape stays stable.
- Made insert buffers show all fields by default and advertise the `C-c .` current-time shortcut in the header line.
- Clarified result footer cursor text by labeling column position as `Col current/total [column-name]`.
- Opened valid JSON object and array text cells in the JSON cell editor so JSON-like text fields get formatting and highlighting while editing.
- Made `C-c C-c` and `C-c C-k` in automatically opened JSON cell editors stage or cancel the whole cell edit instead of falling back to the compact parent edit buffer first.
- Kept result header horizontal scrolling aligned with the body when graphical pixel padding and icon sort indicators are active.
- Kept result headers aligned with rows when fallback sort indicators and short NULL columns are displayed together.
- Classified Oracle sources before row-identity metadata lookup, so dictionary views such as `ALL_TABLES` and `USER_TABLES` skip JDBC primary-key, column, index, and `ROWID` probes.  This prevents ORA-01445 and ORA-12592 while keeping `ROWID` fallback for confirmed base tables.  Schema-qualified JDBC queries retain the same schema for metadata and staged mutation targets.

## 0.2.2 - 2026-07-02

### Fixed

- Reduced graphical result-grid redraw work by caching plain cell pixel widths per character, avoiding display-space properties for ordinary padding, reusing rendered cells across redraws and same-shape page refreshes, skipping body scans when sorting the same rows, rendering rows in a single pass, and measuring only changed columns after manual column-width adjustments. Result buffers now also skip pixel layout entirely when the frame's font metrics already match Emacs logical cell widths.
- Fixed result rendering on Emacs builds where `string-pixel-width` accepts only one argument.

## 0.2.1 - 2026-07-02

### Fixed

- Aligned graphical result headers and body cells using measured pixel widths, including mixed ASCII/CJK font fallback configurations whose glyph widths do not follow a 1:2 ratio. Logical column sizing, terminal rendering, navigation, and existing column-width controls are unchanged. Result rendering now also uses the displayed result window's font metrics, keeps header-line horizontal scrolling aligned with pixel padding, and refreshes stale pixel layout after buffer-local face metric changes.

## 0.2.0 - 2026-07-01

This section summarizes the 0.2.0 release.

### Breaking Changes

- Native MySQL and PostgreSQL protocol packages are no longer installed through `clutch` package dependencies. Install `mysql.el` for `:backend mysql` and `pg.el` / `pg-el` for `:backend pg` in environments that do not already have those packages.
- Internal backend facade consumers must require `clutch-backend.el` instead of `clutch-db.el`. Custom backend adapters also need to follow the current backend contract, including `clutch-db-object-definition` rather than the old show-create-specific hooks.
- Generic JDBC URL configurations now require an explicit `:driver-class`. Built-in JDBC backend aliases such as Oracle, SQL Server, DB2, Snowflake, Redshift, and ClickHouse still provide their own driver classes.

### Added

- Added the native MongoDB backend as `:backend mongodb`. The default MongoDB surface uses the external `mongodb.el` package and a basic MongoDB Shell / MQL helper query buffer, not `mongosh`, JavaScript evaluation, or JDBC.
- Added MongoDB SQL Interface as a `:surface sql-interface` path on the same `mongodb` backend. This keeps MongoDB as one user-facing backend while still supporting Atlas / Enterprise Advanced SQL Interface endpoints through JDBC when that surface exists.
- Added `clutch-document.el` for document query-buffer behavior. It currently provides MongoDB helper syntax, highlighting, completion, statement boundaries, and document query-buffer dispatch.
- Added MongoDB object and metadata workflows: collection describe/profile output, object definition JSON, index insight, validation metadata, collection stats, sample explain, browse command generation, and database/collection schema refresh.
- Added MongoDB result-grid mapping for sampled document fields. Nested documents and arrays are treated as JSON-valued cells and native MongoDB result copy/export can generate helper snippets such as `insertOne`, `insertMany`, `replaceOne`, `updateOne`, and `deleteOne`.
- Added a basic Redis key/value backend as `:backend redis`, using the external `redis.el` RESP client. Redis supports command execution, key browsing, type-aware value display, TTL metadata, and result-grid mapping for common Redis data structures.
- Added backend support-level documentation that separates core SQL support, basic SQL/query-first support, basic document support, basic key/value support, and SQL Interface surfaces.
- Added architecture documentation with diagrams for module layering, backend surfaces, connection flow, query/result flow, object flow, and lazy optional dependency loading.

### Fixed

- Fixed copy transient loading with the Transient version bundled in Emacs 29. The copy refine toggle no longer depends on newer `:refresh-suffixes` support.

### Changed

- Renamed the generic database facade from `clutch-db.el` to `clutch-backend.el`. Workflow modules now route through the generic backend contract instead of depending on concrete protocol packages.
- Extended the backend registry with data-model, support-level, query-mode, surface, and normalization metadata. This keeps SQL, document, key/value, and JDBC surfaces explicit at the registry boundary.
- Moved backend-specific connection parameter normalization into backend registry entries instead of hard-coding concrete backend normalization inside the facade.
- Made optional protocol dependencies lazy and backend-specific. Native `mysql.el`, `pg.el`, `mongodb.el`, and `redis.el` are required only when the matching backend is used, and missing packages report connection-time errors.
- Refined result action ownership. `clutch-result.el` owns result state, paging/filter/sort/refine state, value/record workflows, and the result action registry; `clutch-ui.el` owns shared grid/header/footer rendering helpers; `clutch-edit.el` owns staged mutation state.
- Updated result-cell truncation so incomplete cell display uses a compact single-character ellipsis (`…`) instead of silently cutting text.
- Updated header-line shortcut hints so shortcut keys and their descriptions use distinct faces, matching the visual separation used by Transient.
- Made result column sorting a single three-state cycle. Pressing `s` on the current column or clicking a result column header now cycles unsorted, ascending, descending, then unsorted again; use `C` to jump to another visible column first. Headers show original-size neutral, ascending, and descending icons after column names.
- Made transient menus expose current operational state using highlighted choices. Auto-commit, copy refinement, filters, sorting, result layout, staged mutation counts, and Record field actions now update their labels from the active buffer context; unavailable stateful actions remain visible but inapt.
- Updated JSON result-cell display to match a DataGrip-like rule: short JSON is shown inline with lightweight token highlighting, while long JSON shows a compact prefix ending in `…` and remains unhighlighted.
- Kept binary BLOB cells compact with `<BLOB>` placeholders, while allowing small JDBC JSON/XML text BLOBs to use the normal compact text display path.
- Reworked live workflow test backend selection around a shared capability table so SQL-native and JDBC workflow coverage no longer depends on scattered hard-coded backend lists.
- Reworked MongoDB query-console completion around common helpers, collection names, sampled field names, aggregation stages/operators, and supported cursor helper chains.
- Clarified that DuckDB belongs to the SQL-first model and is currently reached through generic JDBC configuration.

### Fixed

- Fixed copy transient state labels so toggling `-r` follows the live switch value and immediately refreshes the highlighted `No|Yes` choice.
- Preserved manually adjusted result column widths when sort or paging reloads rows for the same column set.
- Fixed result header sort icons so their graphical width stays aligned with the monospace result grid.
- Refined result header sort indicators and column-name underlining so spacing after the name stays visually clean.
- Prevented result column navigation and stale header clicks from silently targeting hidden or different columns during sorting.
- Reduced SQL first-query latency by stopping row-identity metadata lookup after the first usable candidate across MySQL, PostgreSQL, SQLite, and JDBC; MySQL unique-index fallback now uses scoped `SHOW KEYS` metadata.
- Delayed automatic schema cache refresh after connecting until Emacs has been idle for the configured delay, so native metadata refresh is less likely to occupy the foreground connection before the first query.
- Recover native MySQL connections after a client-side query read timeout by cancelling and draining the timed-out server query; when recovery fails, close the connection instead of letting later UI metadata requests reuse an unsynchronized protocol stream.
- Deferred automatic JDBC schema refresh until the configured idle window, so Oracle/JDBC metadata preheat does not start immediately after connecting.
- Updated the bundled JDBC agent pin to 0.2.6. JDBC metadata requests no longer block foreground execution, and small UTF-8/GB18030 JSON/XML BLOB values can render through the normal text/JSON/XML cell display path.
- Fixed result-grid rendering for JDBC JSON text stored in BLOB columns, so the cell shows a compact JSON prefix with `…` instead of falling back to `<BLOB>`.
- Throttled repeated result-grid column width changes, so holding `=` or `-` updates the width state continuously while limiting full table redraws and skipping cursor-only header/footer refresh work.  Reduced the default width step so manual column resizing feels smoother.
- Kept SQL expression completion scoped to columns, so `WHERE` and similar clauses no longer include statement table names as identifier candidates.
- Kept point on the edited result cell after staging or cancelling a cell edit, instead of returning to the start of the result table.
- Preserved clear boundary errors for unsupported MongoDB helper syntax instead of passing unsupported shell-only constructs to an external process.
- Improved MongoDB metadata buffers so JSON object definitions, collection profiles, stats, validation, and explain output are rendered as formatted JSON instead of table-style describe output.
- Fixed row-identity metadata error visibility so MySQL, PostgreSQL, SQLite, and JDBC adapter lookup failures are surfaced instead of being indistinguishable from absent metadata.
- Improved object action availability and presentation so MongoDB-only actions are enabled only for MongoDB collection entries and do not leak into SQL object buffers.
- Kept native document and key/value surfaces out of SQL-only staged mutation, manual transaction, row-identity edit, and SQL rewrite workflows.
- Made JDBC connections send an explicit driver class to the sidecar. This prevents unrelated registered JDBC drivers from claiming the same URL prefix; generic `:backend jdbc` connections now require `:driver-class`.

### Documentation

- Added `docs/mongodb-backend.org` with MongoDB native and SQL Interface requirements, configuration examples, query-buffer behavior, supported helper families, Clutch concept mapping, object actions, and live test notes.
- Added `docs/backend-support.org` to document support levels and boundaries for MongoDB, MongoDB SQL Interface, DuckDB, Redis, and future database categories.
- Added `docs/architecture.md` as the current module and backend architecture map.
- Updated README and existing backend docs for MongoDB, Redis, JDBC driver setup, optional protocol packages, and support-level terminology.
- Added postmortem records for MongoDB JDBC boundaries, query-mode facets, object actions, validation/stats actions, cursor-chain completion, document result capability gates, Redis basic support, metadata error visibility, and result action ownership.
- Updated `AGENTS.md` with architecture, optional dependency, MongoDB, protocol-package, and refactoring guardrails for future work.

### Tests

- Split the large test suite into more focused files for connection, debug, live workflow, object workflow, backend behavior, and shared helpers.
- Added native MongoDB unit coverage for helper parsing, BSON constructor handling, query result mapping, schema sampling, object metadata, collection actions, SQL Interface routing, and error translation.
- Added Redis backend tests for key scanning, key metadata, type-aware browse queries, command result mapping, and live connection/query/schema behavior.
- Extended the live test runner to cover PostgreSQL, MySQL, MongoDB, and Redis containers under the native live test workflow.
- Added result rendering tests for JSON inline display, JSON truncation, compact ellipsis behavior, custom column displayers, and BLOB compact width.

### Compatibility Notes

- MongoDB user configuration should use `:backend mongodb`. `:backend mongodb :surface sql-interface` is the only MongoDB SQL Interface configuration path.
- Native MongoDB requires the external `mongodb.el` package. MongoDB SQL Interface requires the JDBC sidecar and MongoDB JDBC driver jar.
- Redis requires the external `redis.el` package.
- Native MongoDB and Redis support are intentionally basic and do not expose SQL row editing, joins, SQL transaction UI, SQL row identity editing, or SQL-only rewrite workflows.
