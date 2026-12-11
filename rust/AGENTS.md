# Working on MonsterXt Rust

See [README.md](README.md) for test and example commands. The
[JS implementation](../src/) is the behavioral reference. Read its
[review notes](../doc/) before reporting findings. Follow MonsterFt Rust's
structure and naming where behavior matches. Preserve the agreed simplifications
and accepted limitations, adding guards or protocol machinery only for a concrete
need. Rust supports Linux and macOS.

## Architecture

Components own their state on current-thread Tokio loops. Listeners need neither
`Send` nor `Sync`. `example1/` uses owner threads. `example2/` uses three children
with Gate and Supervisor in the parent.

- `gate` orders inputs, supplies a shared protocol clock, checks two-Proc
  agreement, and exposes command results and events.
- `proc` owns one in-memory DB1. `engine`, `raft`, `monster`, and `executor` run
  the synchronous protocol. `startup`, `storage`, and `log` manage run state.
- `apply` owns the Wasmtime guest, its receipt, and RAM snapshots. The guest takes
  input bytes, CMD sequence, and zero-based batch position, and returns output bytes.
- `repair/` coordinates the donor, freezes DB1, transfers DB1 and RAM, and installs
  the target checkpoint before ordinary replication resumes.
- `supervisor` cleans up and reaps old owners before restart. A lifetime pipe
  signals parent loss, and blocked children still need termination.
- `net` carries unchanged frames over TCP between nodes, shmem-ipc on Linux,
  and iceoryx2 on macOS locally. Send callbacks synchronously enqueue and must
  avoid blocking or recursively invoking receivers. Peer traffic may be lost,
  duplicated, or delayed. Local transport failure stops the attempt.

## Rules to preserve

- Each Proc processes an ordered input, continuations, and timers in one guarded
  DB1 transaction, committing before publication. A supplies payloads and B their
  checksums. Gate verifies the entire output list before releasing it or dispatching
  the next input. Input work precedes due timers.
- Keep protocol time, seeded randomness, iteration, and encoding deterministic.
  Preserve checked sequence arithmetic and captured event values. Cluster messages
  use protobuf, local messages use MessagePack, and checksums use XXH3 with the
  configured `XT_CHK_FRAME` and `XT_CHK_CMD` widths. Keep Node and Rust codecs aligned.
- A startup has a fresh member nonce. The elected leader's nonce identifies its
  run. Preserve discovery correlation and recipient nonce checks. Log entries are
  scoped to the run. Leadership loss after adoption restarts the member, and a new
  run starts from initialized state. Successful commands can be lost across runs.
- Apply CMD only after quorum commitment. Keep one unresolved CMD at a time and
  record outcome agreement in SYNC. Preserve paired SYNC/CMD appends, commit
  announcements, and initialization agreement before the first command.
- Guest state between calls must be represented in fixed-size exported linear
  memory. Use import-free reactors and preserve deterministic Wasmtime settings.
  Snapshots restore that memory into an initialized instance. Guest error codes
  returned as bytes are ordinary results. Traps restart the member, and partial
  writes have no command rollback.
- Repair uses the leader's quorum-approved RAM image and the locally agreed DB1
  image at committed `repair_begin`. An excluded leader restarts. The target does
  not vote. Keep private DB1 copies and RAM snapshots valid during transfer,
  validate installation (reporting `REPAIR_FAILED` on digest or installation
  mismatches), warn and retry on malformed donor replies, and preserve run,
  member nonce, checkpoint, and expiry checks. Retries retain the original total
  deadline. Retention can require repair again.
- Preserve distinct public append, peer RPC, outcome, and repair timeout behavior.
  Restart fences leave Procs inert with watchdogs and cleanup available. Gate
  coordinates shutdown after both Procs agree. Dropping a result future stops
  waiting while admitted work continues. Timeouts do not undo effects.
- Preserve error-code boundaries (`ARGUMENT_ILLEGAL` for public APIs, constructors,
  and env vars; `RPC_ILLEGAL` at receive boundaries; `RAFT_ILLEGAL` and
  `MONSTER_ILLEGAL` for internal invariants) and best-effort fatal `ERR` replies
  from owners to Gate. Keep queues, mailboxes, buffers, and retries strictly
  bounded (`XT_*` / `XT_NET_*` env overrides); Gate rejects or fatals on
  saturation rather than exceeding mailbox capacity, and RAM staging checks
  guest memory size before allocating.

## Development

Keep tests under `test/`, registered in `Cargo.toml`. Use focused regressions,
then formatting, Clippy, the full suite, both examples, and supervised failure
tests for runtime changes. [CI](../.github/workflows/rust.yml) lists the full checks.
Use WASI SDK 34.0 for the guest. Isolate IPC resources and prefer deterministic
fault injection over timing thresholds. See [README.md](README.md#tests) and
[bench/README.md](bench/README.md) for commands. Keep dependencies pinned, README
introductory, and review notes focused on what functions do and known findings.
