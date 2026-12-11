# Error handling

Function notes for [src/error.js](../src/error.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

Codes shared with MonsterFt retain their values. MonsterXt-only codes start at `11_000`.
`ARGUMENT_ILLEGAL` is reserved for caller mistakes on public APIs, public constructors and options, and user-configured environment variables.
`RPC_ILLEGAL` guards receive boundaries; `RAFT_ILLEGAL` covers internal Raft state, log operation, or transaction invariants; `MONSTER_ILLEGAL` covers internal Monster, Proc, Apply, Gate, and coordination invariants.
`RPC_TIMEOUT` identifies an individual peer request deadline; `APPEND_TIMEOUT` identifies the public append or quorum-commit deadline.
`REPAIR_NO_QUORUM` means agreement is already impossible; `REPAIR_OUTCOME_TIMEOUT` means the command outcome agreement deadline expired.
`REPAIR_TIMEOUT` means an ongoing repair exceeded its total deadline; severity depends on the repair phase.

## `ErrorWithCode.constructor`

Creates an error with library and SQLite error codes.

### findings

no findings

## `wrapError`

Normalizes thrown values into coded errors while preserving available stack traces.

### findings

- **Accepted limitation:** exotic thrown values can make normalization throw, including null-prototype values and frozen errors.
