# RepairEngine

Function notes for [src/repair/repair-engine.js](../../src/repair/repair-engine.js), in source order. Trivial helpers are
omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Prepares donor coordination, target repair, and checkpoint tracking.

### findings

no findings

## `reloadInstalled`

Resumes protocol state from the installed DB1 and RAM checkpoint.

### findings

no findings

## `stop`

Stops target repair and closes local DB1 donation state.

### findings

no findings

## `leaderChanged`

Ends donor coordination when leadership is lost.

### findings

no findings

## `nextCommand`

Holds new commands until the repair checkpoint wins its vote.

### findings

no findings

## `pumpLeader`

Schedules a repair boundary after the current term has committed and outstanding command agreement settles.

### findings

no findings

## `applyControl`

Applies a repair marker and starts the corresponding checkpoint capture or report. On a leader that inherited an uncommitted `repair_begin` from a dead leader on the same run, treats the orphaned marker as a no-op.

### findings

no findings

## `reportToLeader`

Retries the checkpoint’s RAM report until acknowledged or retired.

### findings

no findings

## `afterCommit`

Captures DB1 after its repair boundary commits.

### findings

no findings

## `receiveRepairRamPinResult`

Accepts the captured RAM image and resumes checkpoint voting.

### findings

no findings

## `chooseImage`

Determines whether the leader’s captured RAM image has quorum agreement.

### findings

- **Accepted:** the target does not vote. A three-node majority requires both other members; an all-member quorum cannot repair. A leader whose image cannot win restarts.

## `admitRepair`

Admits one repair attempt (keyed by `repairNonce`) under an unchanged total repair deadline, resetting the target's replication progress and cancelling in-flight replication requests; competing attempts receive `REPAIR_BUSY`. Expiry reports `REPAIR_TIMEOUT`: fatal after the marker is appended until checkpoint agreement, otherwise a warning.

### findings

- **Accepted:** a first request arriving after target expiry can still start donor work for that `repairNonce`. Donor expiry or run change releases it; the expired target cannot install.

## `requireDonor`

Requires a request to belong to this leader’s active target and checkpoint.

### findings

no findings

## `status`

Returns checkpoint readiness and the approved transfer metadata.

### findings

no findings

## `endRepair`

Retires the attempt, releases donation state, and resumes replication after installation.

### findings

- **Accepted:** resumed replication can immediately require another repair if retention has expired. See [MonsterEngine.prune](../MONSTER.md#prune).
- **Accepted:** `repairRetired` is append-only for the lifetime of the Proc and never evicts older `repairNonce` entries.

## `receiveRepairRamReadResult`

Returns a correlated RAM chunk to the requesting target.

### findings

no findings

## `receiveControl`

Handles repair admission, voting, transfer, one-way cancellation, and installed confirmations. Target deadline cancellation before checkpoint agreement raises `REPAIR_TIMEOUT`.

### findings

- **Accepted:** concurrent per-session `ramReads` tracking entries are not independently capped beyond the active repair session lifetime.
