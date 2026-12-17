# Gate

Function notes for [src/gate.js](../src/gate.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Prepares Gate for the cluster and its local components.

### findings

no findings

## `_emitSafe`

Delivers Gate events and handles listener failures.

### findings

no findings

## `_emitClock`

Emits the `clock` event once per run only while Gate is open and still has the
matching active run, a known leader, and a ready clock.

### findings

no findings

## `_emitEvent`

Publishes agreed protocol events with the corresponding node status.

### findings

no findings

## `_clientResult`

Completes a public request with agreed results or a request-level error.

### findings

no findings

## `_clientApiCall`

Submits a public operation and bounds the caller’s append wait.

### findings

no findings

## `append`

Submits one command and returns its run, sequence, and output bytes.

### findings

- **Accepted input-ownership policy:** submission transfers ownership of the
  Buffer. An append timeout neither returns ownership nor cancels execution.

## `appendBatch`

Submits a command batch and returns its run, sequence, and ordered output Buffers.

### findings

- **Accepted input-ownership policy:** submission transfers ownership of the
  array and its Buffers, including after an append timeout.

## `now`, `sample`, `samples`

Expose run-relative monotonic time and leader-collected timestamped samples via
[RunClock](CLOCK.md) without routing through `ProcA`/`ProcB`.

### findings

no findings

## `awaitEvent`

Waits for an event satisfying the caller’s condition.

### findings

no findings

## `awaitLeader`

Waits until a leader is known.

### findings

no findings

## `_stop`

Stops Gate’s processing and rejects outstanding work.

### findings

no findings

## `stop`

Stops Gate without closing its local components.

### findings

no findings

## `_fatal`

Stops Gate and reports an unrecoverable local error.

### findings

no findings

## `_request`

Sends a local request and waits for its reply or failure.

### findings

no findings

## `_hello`

Establishes contact with a local component for this startup.

### findings

no findings

## `_closeComponents`

Closes the local components that participated in startup.

### findings

- **Accepted: only one close failure is returned.** Gate waits for all close
  requests and returns the first failure in request order; owners report their
  own cleanup errors locally.

## `close`

Stops Gate and waits for coordinated local shutdown.

### findings

no findings

## `drainCmd`

Drains outstanding commands and closes the node.

### findings

no findings

## `_scheduleTick`

Schedules periodic protocol clock inputs.

### findings

no findings

## `_release`

Delivers local outputs and forwards the original agreed peer bytes to their encoded destination.

### findings

no findings

## `_install`

Coordinates checked DB1 and guest RAM installation into the target’s live owners.

### findings

no findings

## `_runInput`

Requires both Procs to agree on every output before releasing any.

### findings

no findings

## `_nextTimems`

Computes monotonic elapsed milliseconds since the first ordered input (`start`)
using `process.hrtime.bigint()`, failing fatally with `MONSTER_ILLEGAL` if the
monotonic clock regresses, `timems` was corrupted upward, or a post-start step
exceeds `max(10 * appendTimeout, 2 * localTimeout)`.

### findings

no findings

## `_schedulePump`

Schedules ordered processing of queued inputs.

### findings

no findings

## `onReceive`

Routes received frames to local replies, Gate-only clock/sample handling, or ordered cluster processing.

### findings

no findings

## `_receiveLocal`

Validates and completes pending local requests.

### findings

- **Accepted: malformed cleanup replies can end in `LOCAL_TIMEOUT`.** A stopped
  Gate leaves an unidentifiable request pending until a valid reply or timeout.

## `open`

Initializes the local owners and starts protocol processing with their agreed settings.
If pre-open cluster traffic fills the ordered input queue to `XT_MAX_INBOX`, Gate
evicts the oldest droppable `cluster_message` (or `tick`) to make room for `start`
(and does the same at runtime for critical internal completions like `apply_result`
and repair replies).

### findings

no findings
