# Clock

Function notes for [src/clock.js](../src/clock.js), in source order.
Trivial helpers are omitted; nested callbacks are covered with their enclosing
function.

## `normalizeClockSyncInterval`

Validates the clock sync interval option and zero disabling.

### findings

no findings

## `normalizeSampleOptions`

Validates Gate's sample count and byte limits.

### findings

no findings

## `ProcClock.constructor`

Prepares Proc-side run-clock, servo, and divergence tracking state.

### findings

no findings

## `ProcClock.reset`

Cancels scheduled probes and clears run-clock and watchdog state.

### findings

no findings

## `ProcClock.onStatus`

Updates run-clock anchors, probe schedule, and Gate leases across role and run
transitions.

### findings

no findings

## `ProcClock.now`

Returns strictly monotonic run-relative nanoseconds for the active run.

### findings

no findings

## `ProcClock.probe`

Sends a follower `clock_req` to the leader and schedules the next probe.

### findings

no findings

## `ProcClock.onClockReq`

Replies with leader run timestamps and checks quorum divergence dissent.

### findings

no findings

## `ProcClock.onClockRes`

Updates the follower min-RTT servo, slews the clock, and evaluates divergence
against the leader.

### findings

no findings

## `ProcClock._updateSkew`

Estimates oscillator frequency skew from separated min-RTT anchors.

### findings

no findings

## `ProcClock.sample`

Stamps and emits a `GatePeer` sample envelope for the active run.

### findings

no findings

## `GateClock.constructor`

Prepares Gate-side clock lease evaluation and leader sample buffering state.

### findings

no findings

## `GateClock.onStatus`

Tracks the active run and role and clears stale leases or buffered samples.

### findings

no findings

## `GateClock.applyLease`

Installs an agreed clock lease from the Procs.

### findings

no findings

## `GateClock.now`

Evaluates the active clock lease monotonically using Gate's local clock.

### findings

no findings

## `GateClock.pushFrame`

Validates and buffers a raw framed sample on the leader within configured
bounds.

### findings

no findings

## `GateClock.samples`

Re-verifies and drains the leader's buffered samples sorted by timestamp.

### findings

- **Deferred:** WASM `step()` does not yet verify raw `XXH3` sample frames
  directly; high-assurance callers should still include application-level
  checksums in critical sample payloads.
