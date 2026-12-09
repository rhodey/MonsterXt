# RaftEngine

Function notes for [src/raft.js](../src/raft.js), in source order. Trivial helpers are
omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Prepares election, replication, and request state for one Proc.

### findings

no findings

## `followers`

Returns the leader’s recently responsive peers in member order.

### findings

no findings

## `entry`

Returns a retained log entry at the requested sequence.

### findings

no findings

## `send`

Emits a peer message, omitting `cid` for one-way notifications.

### findings

no findings

## `startRun`

Starts a fresh run at sequence zero with genesis term `0`.

### findings

- **Accepted:** a new run (started when a quorum boots without an active run) discards any previous run, including successful commands. Within an active run, leadership changes preserve the run and its in-memory state as long as a quorum of run members survives. Application state is not durable across full-quorum loss.

## `event`

Publishes protocol events and changed node status to Gate.

### findings

no findings

## `finishAppend`

Completes a pending log append once.

### findings

no findings

## `request`

Tracks a peer RPC through its validated reply or original deadline, reporting `RPC_TIMEOUT` unless the operation specifies another code.

### findings

- **Accepted:** an incoming reply can win over an already-due timeout; see
  [Executor.run](EXECUTOR.md#run).

## `stop`

Stops peer-request and replication tracking.

### findings

no findings

## `resetElection`

Schedules an election for a fresh startup or when an attached follower loses contact with its leader on the current run.

### findings

no findings

## `cancelLeadership`

Cancels election retries, leader replication, and pending append waits.

### findings

no findings

## `follower`

Adopts follower state without discarding an active run.

### findings

no findings

## `advanceTerm`

Records a newer election term and adopts follower state.

### findings

no findings

## `voteSelf`

Starts an election and retries its vote requests until that election ends.

### findings

no findings

## `voteRequest`

Grants or rejects a candidate’s election request, enforcing same-run matching (`run === null` when `repairNeeded`) and Raft log freshness (`termP`, `seqP`).

### findings

no findings

## `voteReply`

Counts current election votes, starting a fresh run when unattached or continuing the existing run with a term no-op (`appendNoop`) on leader failover.

### findings

no findings

## `appendEntries`

Appends leader entries tagged with the current term and waits for quorum commitment through the last entry.

### findings

no findings

## `appendNoop`

Appends an empty entry in the new leader’s term after failover so prior-term entries can commit under Raft’s current-term commit rule, retrying until committed or leadership changes.

### findings

no findings

## `checkCommit`

Advances commitment from acknowledged replication progress once the quorum-matched entry belongs to the current term.

### findings

no findings

## `notifyCommit`

Announces a new commit to each admitted follower whose outgoing data append has not already carried it. Membership and cancellation notices use the regular heartbeat.

### findings

no findings

## `heartbeatFollower`

Checks peer liveness and exchanges readiness and replication status.

### findings

no findings

## `heartbeat`

Checks majority contact and sends leader heartbeats.

### findings

no findings

## `replicate`

Sends retained log entries and retries their acknowledgement; an expired peer request reports `RPC_TIMEOUT`.

### findings

- **Accepted:** lost data ACKs can let retention overtake a follower that already has the entries, causing unnecessary repair. Heartbeat ACKs do not certify data progress.

## `appendRequest`

Processes leader announcements, heartbeats, and replicated log entries.

### findings

- **Accepted:** a malformed heartbeat with `seqP = MAX_INT` overflows `seqP + 1` when building the ACK and crashes the Proc instead of replying `RPC_ILLEGAL`. Proc crashes are non-catastrophic and handled by supervision.

## `receiveCommit`

Advances commitment at a matching local log head (`seq` and `term`) on a one-way announcement from the current leader.

### findings

- **Accepted:** a lost announcement can delay Apply until a later data append or periodic heartbeat carries the commit position.

## `receive`

Validates peer envelope and run context, then dispatches Raft requests and replies.

### findings

no findings
