# MonsterEngine

Function notes for [src/monster.js](../src/monster.js), in source order. Trivial helpers are
omitted; nested callbacks are covered by their enclosing function.

## `commandBytes`

Computes a deterministic upper bound on a command batch's worst-case wire frame
size across all cluster members (accounting for `FRAME_CHK_BYTES`, the longest
member ID in `nodes`, `matchIndex`, and MessagePack/Protobuf framing overhead).

### findings

no findings

## `constructor`

Prepares command agreement, application progress, and retention state.

### findings

no findings

## `readyChanged`

Refreshes leader heartbeats and resumes command admission after readiness changes.

### findings

no findings

## `repairError`

Returns the error for a valid repair fence.

### findings

no findings

## `available`

Rejects commands while fenced, awaiting repair, or draining.

### findings

no findings

## `fatal`

Records a terminal protocol error and stops executor work.

### findings

no findings

## `writeOne`

Requires a protocol metadata update to change exactly one row.

### findings

no findings

## `advanceApplied`

Records the newly applied log entry.

### findings

no findings

## `prune`

Removes completed log history according to retention settings.

### findings

- **Accepted:** retention does not reserve a repair suffix. Transfer and catch-up must fit the configured window or the target restarts for another repair.
- **Deferred:** full manual `VACUUM` is deferred (`PRAGMA auto_vacuum = FULL` reclaims freed pages on commit).

## `start`

Starts protocol processing with the boot-time module and RAM hashes.

### findings

no findings

## `reply`

Delivers a command result or error to its caller at most once.

### findings

no findings

## `protocolFailure`

Reports a failed leader append and steps down to follower so a quorum can elect a new leader on the same run.

### findings

no findings

## `replicationCancelled`

Fences and stops a node whose replication has been cancelled.

### findings

no findings

## `finishDrain`

Acknowledges drain requests once outstanding application work settles.

### findings

no findings

## `drain`

Stops command admission and waits for outstanding application work.

### findings

no findings

## `execute`

Requests execution of a committed command batch from Apply.

### findings

no findings

## `nextCommand`

Selects the next queued command unless draining.

### findings

no findings

## `syncAgrees`

Checks whether a command digest matches the committed quorum decision.

### findings

no findings

## `writeCommandDecision`

Records the completed command decision and resulting repair fence.

### findings

no findings

## `applySync`

Applies command agreement, emits the `sync` event (including verified output `values` when quorum matches this node, or `null` otherwise), and stops a node that must restart.

### findings

no findings

## `rememberReport`

Records a member’s first command outcome and resumes agreement.

### findings

no findings

## `announceOutcome`

Reports the local command digest to the leader.

### findings

no findings

## `appendCommand`

Appends a command, optionally paired with the preceding SYNC.

### findings

no findings

## `decide`

Requires quorum agreement with the leader’s outcome before replying and appending SYNC.

### findings

- **Accepted:** a leader outside the agreeing quorum restarts; it does not continue from another member’s outcome.

## `awaitDecision`

Requests missing command outcomes and raises `REPAIR_OUTCOME_TIMEOUT` if the agreement deadline expires.

### findings

no findings

## `leaderChanged`

Retires old command work and resumes scheduling for the current leader.

### findings

no findings

## `pumpLeader`

Advances leader command execution and agreement in order once the current term has committed (`commitTerm === term`).

### findings

no findings

## `applyNextReady`

Applies committed entries in order while respecting local execution and repair holds.

### findings

no findings

## `receiveApply`

Accepts a matching Apply completion or stops after an execution failure.

### findings

no findings

## `submit`

Queues a local command or forwards it to the known leader.

### findings

no findings

## `receive`

Handles command forwarding, outcome reports, and trap reports.

### findings

- **Accepted:** duplicate `fwd_cmd` deliveries can execute multiple times. Forwarded commands have no sender/CID deduplication; the caller still receives at most one result.
