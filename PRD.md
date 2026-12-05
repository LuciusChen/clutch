# clutch — Product Requirements

## Purpose

Clutch is a keyboard-first database client for Emacs. It should let users connect, inspect metadata, execute queries or native commands, review results, and perform supported mutations without leaving their editor.

The product is for developers, data engineers, analysts, and researchers who prefer an Emacs-native workflow over a separate GUI. It is not intended to reproduce every database vendor's administration console or shell.

## Product principles

- Keep the common path direct: connect, discover an object, run a query, inspect the result, and act on it.
- Expose only workflows that a backend can support honestly; capability gates must prevent SQL-only actions from leaking onto document or key/value surfaces.
- Prefer one consistent result and object workflow over backend-specific user interfaces, while preserving backend-specific query languages where the data model requires them.
- Make destructive operations staged, inspectable, and fail-closed.
- Keep optional protocol clients and the JDBC sidecar behind explicit backend boundaries and load them only when needed.
- Bound interactive and protocol work so metadata refreshes, large responses, or unbounded discovery do not freeze Emacs.

## Supported surfaces

The authoritative support-level definitions and current backend matrix live in [`docs/backend-support.md`](docs/backend-support.md). Installation instructions live in [`README.md`](README.md), and user configuration in [`docs/user-guide.md`](docs/user-guide.md).

## Required user workflows

### Connection and discovery

Users must be able to save connection parameters, resolve secrets through supported credential sources, connect directly or through supported SSH/TRAMP forwarding, reconnect, switch a database or schema when the backend permits it, and see connection and transaction state in attached buffers.

Object discovery must use backend metadata, remain bounded, and distinguish current, loading, and stale cache state. Two live connections with the same display label must not share connection-scoped metadata or refresh each other's buffers.

### Query and command consoles

Relational and SQL Interface buffers must provide SQL editing, syntax highlighting, statement execution, completion, Eldoc, and result navigation. Native MongoDB and Redis buffers must use their own documented command syntax instead of pretending to be SQL.

Query cancellation and timeout handling must leave the connection reusable only when the backend can establish that recovery is safe. Errors must retain enough redacted diagnostic context to explain the failing operation without exposing credentials.

### Results and object views

Results must support keyboard navigation, record/value views, bounded paging, sorting and filtering where semantically safe, copying/export, and context export. Rendering should use cached structured data rather than reparsing displayed text.

Describe and object-definition views must use the generic backend contract and degrade clearly when a capability is unavailable. Presentation refreshes must not own connection or metadata policy.

### Mutations

Supported relational backends must provide a single staged edit, insert, and delete vocabulary. Users must be able to inspect the execution preview, discard pending changes, and commit only after validation and confirmation.

Mutation identity must be stable across lookup, rendering, preview, and commit. Local validation must happen before the editing context is destroyed, and missing identity, table provenance, affected-row guarantees, or backend capability must stop execution rather than fall back to an unsafe guess.

SQL mutation execution must bind values through the backend contract, including JDBC `execute-params`; readable previews may render literals, but preview formatting is not an execution fallback.

## Architecture and compatibility

[Architecture](docs/architecture.md) describes ownership. The [package header](clutch.el), [JDBC setup guide](docs/jdbc-backend.md), and [CI workflow](.github/workflows/ci.yml) specify the supported runtime baselines. Raising a baseline requires an explicit release decision.

## Non-goals

- Full database administration, migration management, monitoring, or vendor-console parity.
- Full `mongosh` or arbitrary JavaScript compatibility in the MongoDB query adapter.
- Redis cluster administration, pub/sub loops, or stream-consumer management.
- Pretending query-first JDBC integrations have core mutation support before their identity, dialect, and transaction contracts are verified.
- Frameworks, registries, accessors, or state containers introduced only to improve a metric or hide a direct and stable dependency.
- An AST-based SQL rewriter, for now. The top-level clause scanner, direct LIMIT/OFFSET pagination and conservative result capability checks cover the known WHERE, filter, count and pagination cases without making derived-table wrapping the default escape hatch; a full parser is reconsidered only if concrete rewrite bugs or optimization features justify its complexity.
