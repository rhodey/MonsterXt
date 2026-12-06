# Monster helpers

Function notes for [src/utilm.js](../src/utilm.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## Local, command, and event schemas

Define accepted startup, execution, completion, command, and event messages.

### findings

no findings

## `digestEntry`

Hashes a log entry together with its run and sequence.

### findings

no findings

## `digestCmd`

Hashes the command context, final RAM hash, and all ordered result bytes.

### findings

- **Accepted agreement contract:** all result bytes, including application error codes, must match across members.

## `outcomesPublic`

Converts wire outcome tuples into public fulfilled results.

### findings

no findings

## `normalizeKeepOptions`

Validates retention limits or selects disabled retention.

### findings

no findings

## `decodeEntry`

Decodes and validates a CMD, SYNC, or repair_begin log entry.

### findings

no findings

## `validateCmdEntry`

Validates a command entry and its replication positions.

### findings

no findings

## `validateSyncEntry`

Validates a recorded quorum decision and its member lists.

### findings

- **Open documentation gap:** different quorum settings can make a member reject a committed SYNC. The README does not yet state that members must use matching quorum settings.

## `validateCommandResult`

Validates a command result against the requested item count.

### findings

no findings

## `validateRequest`

Validates local startup, shutdown, and DB1 installation requests.

### findings

no findings

## `validateApplyRequest`

Validates Apply execution, repair, and lifecycle requests.

### findings

no findings

## `validateLocalAckErr`

Validates local completions against their request and sender role.

### findings

no findings

## `validateEvent`

Validates a protocol event for the configured cluster.

### findings

no findings

## `parseProcRequest`

Validates a Proc input and extracts any enclosed peer message.

### findings

no findings
