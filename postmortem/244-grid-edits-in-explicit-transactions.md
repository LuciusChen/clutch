# 244 — Grid edits after BEGIN in Auto mode

In a native MySQL or PostgreSQL console, `BEGIN`, an insert and a query left the result grid editable. Confirming a staged delete then required switching to Manual mode. [The original batch rule](177-staged-submit-follows-transaction-mode.md) guarded against starting a second transaction on MySQL or committing the user's transaction on PostgreSQL. [Server-based tracking](213-the-server-says-when-work-is-uncommitted.md) later protected uncommitted work on disconnect but left that refusal in place.

The server can report an open transaction even before its first write. Use that report to choose the same savepoint as a Manual submission. A successful first grid write then marks the connection as `Auto*`. The console owns the final `COMMIT` or `ROLLBACK`. XTDB inherits the PostgreSQL batch method but lacks savepoints, so it still refuses submission inside an open transaction.

The live regression checks both outcomes from a second connection. It replaces the test that required refusal. The invariant is that a grid submission cannot commit the user's transaction.
