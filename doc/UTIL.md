# General utilities

Function notes for [src/util.js](../src/util.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `schemas / logSchemas / raftSchemas / peerSchema`

Define primitive fields (including 8-byte hex runs/nonces and monotonic peer RPC `cid`s), log records, Raft messages, and peer envelopes.

### findings

no findings

## `normalizeRaftOptions`

Supplies defaults and validates Raft timing and replication limits.

### findings

- **Deferred:** explicitly undefined timing or replication options override their defaults and fail validation.

## `raftRetryMs / raftRpcTimeout`

Derive retry delays and control-RPC timeouts from the election timeout.

### findings

no findings

## `hash / hashParts`

Compute zero-seed XXH3-128 digests over byte buffers.

### findings

no findings

## `oneShot`

Creates an externally settled promise whose first completion wins.

### findings

no findings

## `firstIssue`

Selects a validation error from nested schema alternatives.

### findings

no findings

## `validate`

Validates a value or raises a coded error identifying its invalid field.

### findings

no findings
