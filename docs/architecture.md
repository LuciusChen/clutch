# Clutch architecture

Clutch keeps a single result workflow across database products. SQL, MongoDB document commands and Redis commands enter through the console appropriate to their data model.

```mermaid
flowchart LR
  Entry[clutch.el] --> Workflow[Console, results and editing]
  Workflow --> API[clutch-backend.el]
  API --> Native[Native adapters]
  API --> JDBC[clutch-db-jdbc.el]
  Native --> Protocol[Protocol packages or Emacs SQLite]
  JDBC --> Agent[JDBC agent and drivers]
```

Run `./test/run-ci.sh architecture` for the actual `require` and `declare-function` edges. The [boundary checker](../test/check-architecture.el) owns the graph limits.

- **Results and writes.** A result keeps the context in which its rows were read. The editor owns mutation order and expected affected-row counts. Adapters own transaction or savepoint recovery. The distinction matters when a commit has an unknown outcome. [Edit workflows](../test/clutch-test-edit.el)
- **Connections and metadata.** Buffers can share a session across reconnects. Metadata belongs to that session and namespace. The JDBC agent uses separate metadata connections so catalog queries can proceed independently of foreground SQL. [Connection workflows](../test/clutch-test-connection.el) · [JDBC protocol](jdbc-agent-protocol.md)
- **Backend capabilities.** MongoDB's native document console and optional SQL Interface share one public backend. Capabilities determine which result actions are available. [Backend support](backend-support.md)
- **Design history.** The reasons for earlier trade-offs and the alternatives that were tried are in the [decision records](../postmortem/).
