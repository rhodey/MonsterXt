# SQLiteLog

Function notes for [src/log.js](../src/log.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Prepares a private in-memory log with bounded iteration.

### findings

- **Deferred:** explicitly undefined iterStepSize overrides the default and fails validation.

## `_assertOpen`

Rejects operations on a closed log.

### findings

no findings

## `_validateSeq`

Validates a sequence or term against the supported bigint range.

### findings

no findings

## `_validateEntry`

Validates an append argument and its Buffer payload.

### findings

no findings

## `_validateElection`

Validates an election term and vote supplied for storage.

### findings

no findings

## `_entryFromRow`

Validates a stored row and returns its entry bytes.

### findings

no findings

## `sizes`

Returns payload sizes for a bounded retained log range.

### findings

no findings

## `readHead`

Restores cached log bounds, head, and election state.

### findings

- **Accepted:** stored votes accept any nonempty member ID; this helper does not validate membership.

## `iter`

Iterates validated entries through the head captured at iterator creation.

### findings

- **Accepted:** a missing trailing range ends iteration without error; callers needing a specific entry must check for it.

## `election`

Records the election term and vote in DB1.

### findings

no findings

## `trim`

Deletes entries after a requested sequence and refreshes cached log state.

### findings

no findings

## `append`

Appends one consecutive entry and updates cached log state.

### findings

- **Accepted ownership policy:** the cached head retains the submitted Buffer; callers must leave it unchanged.

## `appendBatch`

Appends consecutive entries within the caller's transaction.

### findings

- **Accepted ownership policy:** the cached head retains the last submitted Buffer, as in append.

## `close`

Closes DB1 and clears cached log state.

### findings

no findings

## `open`

Opens a fresh or restored private DB1 with exclusive locking.

### findings

- **Accepted:** closing the connection loses this DB1; persistence across local restarts is outside Xt's design.
- **Accepted helper behavior:** an empty schema initializes as a fresh log.
- **Deferred:** fresh `:memory:` DB1 enables `PRAGMA auto_vacuum = FULL` to reclaim freed pages on commit, while full manual `VACUUM` for internal B-tree fragmentation is deferred.
