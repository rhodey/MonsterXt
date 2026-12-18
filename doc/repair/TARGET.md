# RepairTarget

Function notes for [src/repair/repair-target.js](../../src/repair/repair-target.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `start`

Starts a target repair attempt, switches donor cleanly if a new leader announces the same run before installation begins, or repeats an installed confirmation. Total deadline expiry is fatal with `REPAIR_TIMEOUT`.

### findings

- **Accepted:** retries retain the original total deadline; unfinished repair restarts the member when it expires.

## `request`

Requests a donor operation with retries bounded by the active attempt.

### findings

- **Deferred: repair RPCs share the derived Raft `rpcTimeout`.**
  Large single-frame repair RPCs (`repair_read_db1`, `repair_read_ram`) can time out and trigger retries on slower links or large images. Future work is to support overriding `rpcTimeout` or configuring a repair-specific RPC timeout.

## `status`

Waits for a quorum-approved donor inventory and validates its transfer parameters.

### findings

no findings

## `readDb1`

Collects ordered DB1 page groups from the donor.

### findings

no findings

## `readRam`

Transfers the next RAM chunk into Apply's staged image.

### findings

no findings

## `onRamStaged`

Accepts a matching staging completion and advances RAM transfer.

### findings

no findings

## `install`

Requests coordinated installation into the target's Proc and Apply owners.

### findings

no findings

## `acceptInstall`

Requires installation work to match the active, unexpired attempt.

### findings

no findings

## `onInstalled`

Verifies the installed `moduleHash` and checkpoint digest, then confirms installation with the donor before resuming ordinary processing.

### findings

- **Accepted:** lost confirmation ACKs are retried within the original deadline; expiry still restarts an installed target.

## `close`

Retires the active attempt and cancels its pending requests and timers.

### findings

no findings
