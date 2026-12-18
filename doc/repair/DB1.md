# RepairDb1

Function notes for [src/repair/repair-db1.js](../../src/repair/repair-db1.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `pin`

Captures a private DB1 checkpoint and its complete image digest.

### findings

no findings

## `read`

Returns the next page group or repeats the last group.

### findings

no findings

## `release`

Releases the checkpoint matching the supplied run and sequence.

### findings

no findings

## `close`

Releases the private checkpoint connection and image.

### findings

no findings
