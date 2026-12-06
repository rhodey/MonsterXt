# RaftEngine

Function notes for [src/raft.js](../src/raft.js), in source order. Trivial helpers are
omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Prepares election, discovery, replication, and request state for one Proc.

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

Addresses peer traffic to the known startup and records discovery context.

### findings

no findings

## `learnPeer`

Adopts a peer startup and discards its previous votes, admission, and replication progress.

### findings

no findings

## `discover`

Accepts correlated nonce replies and resumes the matching peer exchange.

### findings

no findings

## `confirmPeer`

Confirms an unfamiliar sender startup before accepting its request.

### findings

no findings

## `startRun`

Starts a fresh run at sequence zero.

### findings

- **Accepted:** leadership replacement discards the previous run, including successful commands. Application state is not durable.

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

Schedules an election for a fresh startup or a restart after an adopted run loses contact.

### findings

no findings

## `cancelLeadership`

Cancels election retries, leader replication, and pending append waits.

### findings

no findings

## `follower`

Adopts follower state and ends a displaced leader’s run.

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

Grants or rejects a candidate’s election request.

### findings

no findings

## `voteReply`

Counts current election votes and starts the winning leader’s run.

### findings

no findings

## `appendEntries`

Appends leader entries and waits for quorum commitment through the last entry.

### findings

no findings

## `checkCommit`

Advances commitment from acknowledged replication progress.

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

- **Accepted:** delayed `replCancelled: true` traffic from the same run can restart an already-repaired target. Installation keeps its member nonce; peer delivery need not be ordered.

## `receiveCommit`

Advances commitment at a matching local log head on a one-way announcement from the current leader.

### findings

- **Accepted:** a lost announcement can delay Apply until a later data append or periodic heartbeat carries the commit position.

## `receive`

Validates peer startup and run context, then dispatches Raft requests and replies.

### findings

no findings
