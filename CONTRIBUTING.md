# Development checks

For local development, start with the [focused runs](#focused-runs).

## Non-live code gate

Run from the repository root:

```sh
./test/run-ci.sh all
```

## Focused runs

Focused local runs can start with tagged smoke coverage, or pass any ERT selector to `main` or `db`. `main` defaults to the historical `clutch-test` gate; it can also load a colon-separated module list for focused runs:

```bash
./test/run-ci.sh smoke
CLUTCH_TEST_MODULES=clutch-test-sql ./test/run-ci.sh main
CLUTCH_TEST_SELECTOR='"^clutch-test-completion-"' ./test/run-ci.sh main
```

Backend targets such as `db-jdbc`, `db-mysql`, `db-pg`, `db-mongodb`, `db-redis`, and `db-sqlite` remain available.

Async statement tests use `clutch-test-conn` for connection identity and liveness. The callback fixture scripts result classification and async dispatch, while normal activity, transaction and execution-display hooks run. Keep fault injection local to the behavior being exercised. Before replacing a call-order test with a database workflow, run the same relevant mutations against both versions and assert server state, displayed state and recovery behavior.

Default ERT runs intentionally skip live tests when database credentials are not set. Treat those runs as unit/regression coverage, not proof that real database workflows still work. External protocol packages and the Org-Babel bridge live in separate repositories and carry their own focused test suites.

## Real database workflows

For changes requiring native live coverage:

```sh
./test/run-ci.sh native-live
```

The runner starts or reuses local containers, preferring Podman on Linux and OrbStack-backed Docker on macOS. Its native baseline covers UI PostgreSQL/MySQL/XTDB and backend PostgreSQL/MySQL/cross-SQL/MongoDB/Redis. Verify that selected fixtures are disposable before allowing writes; do not point the runner at arbitrary user databases.

JDBC coverage requires explicit artifact selection. Replace the example paths with the intended jar and an isolated runtime containing the required drivers:

```sh
CLUTCH_TEST_JDBC_AGENT_JAR=/absolute/path/to/agent.jar \
CLUTCH_TEST_JDBC_AGENT_DIR=/absolute/path/to/isolated-runtime \
./test/run-ci.sh native-live
```

This adds Oracle, SQL Server and ClickHouse containers plus local DuckDB and their supported UI/backend checks. MongoDB SQL Interface and other service-specific endpoints require separate configuration; a community mongod container does not provide SQL Interface. Report passes and capability skips separately, and identify the tested jar. Do not replace the user's installed runtime to run tests. See [JDBC setup](docs/jdbc-backend.md) for the runtime and drivers.

Live tests read ordinary host/port connection variables, so a server you start yourself works too; Docker here is only a portable example:

```sh
docker run --name clutch-mysql-80 -e MYSQL_ROOT_PASSWORD=test -p 127.0.0.1:55306:3306 mysql:8.0
docker run --name clutch-pg-16 -e POSTGRES_INITDB_ARGS=--auth-host=md5 -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:16 -c password_encryption=md5
```

Run the standalone MySQL protocol live suite from the [`mysql.el`](https://github.com/LuciusChen/mysql.el) checkout:

```sh
emacs -Q --batch -L . -l ert -l test/mysql-test.el \
  --eval '(setq mysql-test-password "test" mysql-test-port 55306)' \
  --eval "(ert-run-tests-batch-and-exit '(tag :mysql-live))"
```

Current native MySQL validation targets are MySQL 5.6, 8.0, 8.4 LTS, and MariaDB 10.11.  Re-run MySQL 8.0/8.4 TLS auth tests after touching handshake, capability, or password-plugin code.

## Release and documentation details

- Collect changes under `## Unreleased`. Set the version and date when cutting a release.
- Before 1.0, use patch releases for bug-fix-only changes and minor releases for new backends, substantial features or public configuration/API/backend-contract breaks. A real Breaking Changes section precedes Added; omit empty sections.
- Update README and the relevant guide for changed user-facing behavior. Pure tests, internal cleanup and instruction maintenance need no release note unless they change a documented product contract.
- Keep historical postmortems intact. Record non-obvious decisions, abandoned designs and deferred limitations once in the relevant decision record; ordinary instruction maintenance does not require a separate history file.
