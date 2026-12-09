# RunClock

Function notes for [src/clock.js](../src/clock.js), in source order.
Trivial helpers are omitted; nested callbacks are covered with their enclosing
function.

## `normalizeClockOptions`

Validates `maxSamples` and `clockSyncInterval` defaults and zero-pair disabling.

### findings

- **Accepted policy:** setting both `maxSamples` and `clockSyncInterval` to `0`
  disables clock sync and sampling; setting only one to `0` throws
  `ARGUMENT_ILLEGAL`.

## `RunClock.constructor`

Prepares monotonic run-clock state, follower sync servo state, and the leader
sample buffer.

### findings

no findings

## `RunClock.reset`

Cancels scheduled probes and clears run clock, servo, and buffered sample state.

### findings

no findings

## `RunClock.onStatus`

Anchors `t = 0` on fresh leader run adoption (returning `readyRun`), prepares
burst-then-steady probing on follower run adoption (returning `shouldProbe`),
preserves monotonic run time across role and leader transitions within the same
run without emitting duplicate `clock` events, and resets on run exit or run
replacement.

### findings

no findings

## `RunClock.startProbe`

Triggers the initial follower clock probe after Gate finishes publishing the
status event.

### findings

no findings

## `RunClock.now`

Returns strictly monotonic nanoseconds elapsed since the start of the active
run, or `null` when closed, outside a run, or before follower initial sync.

### findings

- **Accepted scope:** bypasses `ProcA`/`ProcB` and reads the local monotonic
  clock in Gate directly.
- **Accepted policy:** throws `ARGUMENT_ILLEGAL` when clock sampling is
  disabled.

## `RunClock._probe`

Sends a `clock_req` carrying local monotonic `t1` to the leader (correlating replies by `t1`) and schedules the next burst or steady-state probe.

### findings

no findings

## `RunClock._onClockReq`

Records leader run-relative `t2` and `t3` and replies with `clock_res`.

### findings

no findings

## `RunClock._onClockRes`

Completes the four-timestamp exchange at `t4`, updates the min-RTT sliding
window and skew estimate, and re-anchors the follower virtual clock without
stepping backward. Returns the active `run` once when initial sync completes.

### findings

- **Accepted policy:** large positive phase lag may step forward; negative
  phase error always slews smoothly so `now()` remains strictly monotonic.

## `RunClock._updateSkew`

Estimates oscillator frequency skew in parts per billion from separated min-RTT
anchors, clamped to realistic crystal bounds.

### findings

no findings

## `RunClock._pushSample`

Appends a sample to the leader buffer, dropping the oldest entry and warning
when `maxSamples` is reached.

### findings

no findings

## `RunClock._onSample`

Validates and buffers an incoming follower sample for the active run.

### findings

- **Accepted policy:** follower-stamped timestamps for the active run are
  trusted as received; outlier filtering belongs to the application.

## `RunClock.onReceive`

Decodes and dispatches Gate-only `clock_req`, `clock_res`, and `sample` frames
for the active run, ignoring them when disabled. Returns the active `run` when
a follower completes its initial sync.

### findings

no findings

## `RunClock.sample`

Stamps a sample with `now()` and queues it locally on the leader or forwards it
to the leader on a follower.

### findings

- **Accepted input-ownership policy:** leader queuing retains the caller's
  Buffer without copying.
- **Accepted policy:** returns `null` when closed, outside a run, or before a
  follower completes initial sync; throws `ARGUMENT_ILLEGAL` when disabled or
  passed a non-Buffer.

## `RunClock.samples`

Drains the leader's buffered samples for the active run sorted ascending by
timestamp, or returns `null` when not leader.

### findings

- **Accepted policy:** throws `ARGUMENT_ILLEGAL` when clock sampling is
  disabled.
