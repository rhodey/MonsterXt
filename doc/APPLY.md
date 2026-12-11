# WASM Apply

Function notes for [src/apply.js](../src/apply.js), in source order.
Trivial guards and reply helpers are omitted; nested callbacks belong to their
enclosing function.

## `createReactor`

Adapts a compiled WASM reactor to the guest interface.

### findings

- **Accepted guest constraint:** snapshots cover exported linear memory only.
  Other mutable WASM state must match a fresh instance between calls; arbitrary
  globals and tables are not restored.

## `createReactor.init`

Creates and initializes a fresh guest instance.

### findings

- **Accepted scope:** the adapter supports import-free reactors.

## `createReactor.step`

Passes the input bytes, CMD sequence and zero-based batch position to the guest and returns an independent output Buffer.

### findings

no findings

## `createReactor.snapshot`

Returns an independent copy of the guest's entire linear memory.

### findings

no findings

## `createReactor.swap`

Restores a RAM image into the initialized guest.

### findings

- **Accepted scope:** restoration requires the same memory size; growing the
  target's memory to fit an image is unsupported.

## `MonsterApply.constructor`

Prepares Apply for a WASM module or guest factory.

### findings

no findings

## `MonsterApply._emitSafe`

Delivers Apply events and treats non-error listener failures as fatal.

### findings

no findings

## `MonsterApply.close`

Stops Apply and discards guest state after active execution settles.

### findings

no findings

## `MonsterApply._fatal`

Reports an unrecoverable error and shuts down Apply.

### findings

no findings

## `MonsterApply._send`

Sends a reply to Gate and treats transport failure as fatal.

### findings

no findings

## `MonsterApply._execute`

Executes a batch and produces its output bytes, RAM hash, and receipt.

### findings

- **Accepted:** an escaping guest exception or trap restarts the member;
  partial RAM changes have no command rollback. Application error codes returned
  as bytes are ordinary results.

## `MonsterApply._repair`

Captures, serves, releases, or installs the repair RAM image.

### findings

no findings

## `MonsterApply.onReceive`

Handles Gate's startup, execution, repair, and shutdown requests.

### findings

- **Accepted:** execution-error reporting is best effort and does not delay
  fatal shutdown for an acknowledgment. Waiting for Gate could stall teardown
  if local IPC is already broken, and Supervisor restart plus the leader's
  decision/append timeout still recover cleanly if the error frame is lost.
