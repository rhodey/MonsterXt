# MonsterProc

Function notes for [src/proc.js](../src/proc.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Prepares a Proc to execute the cluster protocol.

### findings

no findings

## `_emitSafe`

Delivers Proc events and handles listener failures.

### findings

no findings

## `_fatal`

Shuts down the Proc and reports an unrecoverable error.

### findings

no findings

## `_send`

Sends a reply to Gate and treats local transport failure as fatal.

### findings

no findings

## `_armWatchdog`

Restarts the watchdog for lost Gate communication.

### findings

no findings

## `queueLocalEvent`

Queues diagnostics for delivery after the active input commits.

### findings

no findings

## `output`

Records an output or its verification checksum for Gate.

### findings

no findings

## `_close`

Closes protocol resources and reports fatal or cleanup errors.

### findings

no findings

## `_input`

Applies an ordered input and publishes its committed results, including restart
fences. Rejects input reordering, clock regressions, and post-start clock steps
exceeding `max(10 * electionTimeout, 2 * localTimeout)` with `MONSTER_ILLEGAL`.

### findings

no findings

## `onReceive`

Handles Gate’s startup, runtime, repair installation, and shutdown requests.

### findings

no findings
