# ProtocolStore

Function notes for [src/storage.js](../src/storage.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `saveRun`

Records the adopted run nonce in DB1.

### findings

no findings

## `resetRun`

Starts a run with an empty log boundary and fresh application progress.

### findings

no findings

## `install`

Validates and installs a donated checkpoint while retaining newer local election state.

### findings

no findings
