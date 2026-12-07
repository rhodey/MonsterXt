# Random

Function notes for [src/random.js](../src/random.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Initializes a Proc's deterministic random sequence from the shared seed.

### findings

no findings

## `cid`

Generates a 16-byte local request identifier from that random sequence.

### findings

no findings

## `nonce`

Generates a non-zero 8-byte lowercase hex nonce for runs and repair attempts from that random sequence.

### findings

no findings
