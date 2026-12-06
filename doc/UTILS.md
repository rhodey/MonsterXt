# Protocol SQL helpers

Function notes for [src/utils.js](../src/utils.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## Metadata and receipt schemas

Define stored run, application progress, pending command, and repair state.

### findings

no findings

## `validateReceipt`

Validates an Apply receipt for DB1 progress updates.

### findings

no findings

## `createMeta`

Initializes protocol metadata for a fresh DB1.

### findings

no findings

## `readMeta`

Reads and validates the singleton protocol metadata row.

### findings

no findings

## `verifyEntry`

Checks that a retained entry matches its recorded run, sequence, and digest.

### findings

no findings

## `copyApplyInto`

Records an Apply receipt as the next pending command.

### findings

no findings
