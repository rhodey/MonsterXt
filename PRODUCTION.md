# MonsterXt Production Guide

## 1. Configuration

### How to Optimize: 64 MiB WASM RAM

Each node stores two in-memory state types: **DB1** (two in-memory SQLite copies, one per `Proc`, holding Raft logs and protocol metadata) and **WASM RAM** (one copy in `Apply`, holding deterministic guest linear memory). The library defaults are already tuned for a **3-node cluster** running 64 MiB WASM RAM (`16,384` 4 KiB pages) over private LAN networking (1 Gbps, < 1 ms RTT) at **10,000 CMD/s** (`100` batches/s × `100` CMDs/batch, generating up to `200` Raft log entries/s). See [MODEL.md](MODEL.md) for 3-node and 5-node reliability numbers plus tuned 4 MiB and 256 MiB tiers:

```rust
// Rust configuration (monsterxt::{proc, engine, gate, repair, supervisor})
// All values below match the library defaults for a 3-node 64 MiB WASM RAM baseline.
let mut proc_opts = monsterxt::proc::Options::default();
proc_opts.protocol.election_timeout = 200; // 500 for higher-RTT links; rpc_timeout = 0.3x (60 ms), retryms = 0.1x (20 ms)
proc_opts.protocol.append_timeout = 500;   // tolerate brief stalls/failovers without spurious client timeouts
proc_opts.protocol.keep = Some(monsterxt::engine::Retention {
    target: 500,                           // 2.5 s catch-up at 200 entries/s (25 s at 10 Hz); ~9.2 MiB avg (~12.2 MiB max)/DB1 (~49 MiB donor 4x peak)
    trigger: 1_000,                        // prune 500 entries every ~2.5 s at peak rate (0.40% of batches — outside p99)
});
proc_opts.protocol.repair = monsterxt::repair::types::RepairOptions {
    pages: 128,                            // 512 KiB/chunk -> 128 RAM chunks; ~6.8 ms per RPC on 1 Gbps LAN
    timeout: 10_000,                       // 10 s: full DB1 + 64 MiB RAM rebuild (~1.3 s typical on 1 Gbps LAN)
};

let gate_opts = monsterxt::gate::GateOptions {
    tick_interval: Duration::from_millis(5),
    local_timeout: Duration::from_millis(500),
    apply_timeout: Some(Duration::from_millis(1_000)), // default: 2 x append_timeout
    ..Default::default()
};

let supervisor_opts = monsterxt::supervisor::SupervisorOptions {
    restart_delay: Duration::from_millis(25),
    startup_timeout: Duration::from_secs(3),
};
```

Sizing notes for a 3-node 64 MiB WASM RAM cluster at 10,000 CMD/s (`100` batches/s × `100` CMDs/batch):
- **Repair chunk & RPC budget:** `repair.pages = 128` transfers `512 KiB` per DB1 batch and WASM RAM chunk (`128` RAM chunks, `~13` DB1 chunks), well below the `64 MiB` `XT_MAX_FRAME_BYTES` ceiling. Do not push `repair.pages` so high that a single chunk transfer approaches `rpc_timeout` (`0.3 × election_timeout`, default `60 ms`), or repair RPCs will time out and retry whole chunks. On slower 100 Mbps / WiFi links (e.g., Raspberry Pi Zero 2 W), lower `repair.pages` to `64` (`256 KiB`, `~28 ms`/chunk).
- **RAM growth during repair:** Donors pin a frozen copy of WASM linear memory in `Apply` (`2×` WASM RAM = `128 MiB`) and synchronously serialize an immutable DB1 snapshot in each `Proc` (`2×` DB1 per `Proc` = **`4×` DB1** across `procA` + `procB`, see [doc/repair/DB1.md](doc/repair/DB1.md)) until repair finishes or `repair.timeout` expires. Targets stage the incoming WASM image (`2×` WASM RAM) before swapping it in.
- **Why `keep.target = 500, keep.trigger = 1,000` stays compact and fast:** Because MonsterXt is RAM-only, any restarted node starts with an empty `:memory:` DB1 and always recovers via online repair — never via Raft log catch-up. `keep.target` only needs to cover brief network/TCP blips on already-running followers. Keeping `keep.target = 500` absorbs standard LAN TCP reconnects and 3-step RTO backoff (`2.5 s` at `200` entries/s; `25 s` at `10 Hz`), keeps synchronous `DB1::pin()` pauses fast and well under `rpc_timeout` (no intermediate backup handle), and keeps full repair down to `~1.31 s` if a longer partition ever triggers `Code::RepairNoRepl`. Raising `keep.trigger = 1,000` prunes `500` entries every `500` user CMDs (`0.40%` of batches at 2 entries/batch, pushing prune pauses cleanly outside `p99` latency).
- **Total memory budget:** Each node holds `2×` DB1 (`procA`, `procB`) + `1×` live WASM RAM (`apply`) + `Gate`'s sample buffer (`16 MiB` default). At ≈ 200 B/CMD (≈ 20 KiB per 100-CMD batch; ≈ 10 KiB average entry with unpaired SYNCs + ~25% SQLite overhead), `keep = 500 / 1,000` (avg `750` entries, max `1,000`) is ≈ `9.2 MiB` avg (`≈ 12.2 MiB` max) per DB1 (`≈ 18.3 MiB` avg / `≈ 24.4 MiB` max across both Procs; `≈ 49 MiB` donor `4×` repair peak), putting steady-state memory at `≈ 98 MiB` and **donor repair peak at ≈ 193 MiB** (`128 MiB` peak WASM RAM + `≈ 49 MiB` donor `4×` DB1 + `16 MiB` sample buffer) — comfortably inside a **256–512 MiB** per-node RAM budget.

---

### Option Reference

#### `engine::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `election_timeout` | `200` ms | Min `10` ms. Derives `rpc_timeout = 0.3 × election_timeout` (`60` ms) and `retryms = max(2, 0.1 × election_timeout)` (`20` ms). Raise when network RTT is high or scheduling pauses cause spurious elections. |
| `append_timeout` | `500` ms | Total caller wait for `Gate::append()` / `Gate::append_batch()` and Raft replication. Timing out does **not** cancel in-flight execution. |
| `keep.target` | `500` | Entries kept after pruning (`>= 2`, or `0` in `Some(Retention { target: 0, .. })` / `None` to disable retention and ignore `trigger`). |
| `keep.trigger` | `1_000` | Prune threshold; must be strictly greater than `target` when enabled. |
| `repair.pages` | `128` | 4 KiB pages per DB1 donation batch and WASM RAM transfer chunk (`512 KiB`; must be `> 0`). |
| `repair.timeout` | `10,000` ms | Total wall-clock budget per repair attempt; retries do not extend it (must be `> 0`). |
| `rpc_max` | `1,024` | Max log entries per replication RPC. |
| `rpc_max_bytes` | `32 MiB` | Max bytes per replication RPC. |

#### `proc::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `protocol` | `engine::Options::default()` | From the above table. |
| `local_timeout` | `500` ms | Local IPC/ack timeout between `Gate` and `Proc*`. |
| `iter_step` | `1,024` | Max SQLite entries read per replication scan step. |

#### `gate::GateOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `tick_interval` | `5` ms | Protocol clock cadence. |
| `local_timeout` | `500` ms | Handshake/local RPC deadline to workers (`procA`/`B`, `apply`). |
| `apply_timeout` | `None` (`2 × append_timeout`) | Local `apply` execution watchdog; defaults to twice Proc's resolved `append_timeout`. |
| `max_samples` | `1,024` | Maximum buffered leader clock samples (set `max_samples = 0` and `clock_sync_interval = 0` to disable clock sampling). |
| `max_sample_bytes` | `16 MiB` | Maximum total buffered sample payload bytes at the leader (must be `> 0` when clock sampling is enabled). |
| `clock_sync_interval` | `100` ms | Steady-state follower clock sync interval (`0` with `max_samples = 0` disables clock sampling). |

#### `net::tcpcluster::TcpOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `bind_host` | `0.0.0.0` | Listen address for incoming peer connections. |
| `reconnect_delay` | `25` ms | Delay before reconnecting a closed outgoing peer socket. |
| `connect_timeout` | `500` ms | Outbound TCP connect timeout per attempt. |
| `frames.max_frame_bytes` | `XT_MAX_FRAME_BYTES` (`64 MiB`) | Maximum single encoded frame size. |
| `frames.max_queued_bytes` | `max(128 MiB, 2 × max_frame_bytes)` | Outbound queued byte limit per peer connection (worst-case total `(N - 1) × limit`). |
| `frames.max_queued_messages` | `64` | Outbound queued frame count limit per peer connection. |
| `inbound_bytes` | `max(128 MiB, 2 × max_frame_bytes)` | Shared inbound byte budget across all accepted peer sockets waiting for `recv()` (must be `>= max_frame_bytes + 8`). |
| `inbound_messages` | `64` | Shared inbound channel capacity for decoded frames waiting for `recv()`. |

#### `net::ipc::IpcOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `namespace` | `None` | Named IPC directory and prefix (macOS `iceoryx2` only; unused on Linux `shmem-ipc`). |
| `max_frame_bytes` | `XT_MAX_FRAME_BYTES` (`64 MiB`) | Maximum single encoded IPC frame size. |
| `max_queued_bytes` | `max(128 MiB, 2 × max_frame_bytes)` | Queued byte limit per IPC endpoint. |
| `max_queued_messages` | `64` | Queued frame count limit per IPC endpoint. |

#### `supervisor::SupervisorOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `restart_delay` | `25` ms | Backoff between supervision restart attempts. |
| `startup_timeout` | `3,000` ms | Maximum wait for `Gate` + all 3 workers to open cleanly; raise if instantiating large WASM modules takes > 3 s. |

---

## 2. Environment Variables

Environment variables cover defaults kept out of the main option structs — most deployments don't need to change these. All `XT_*` integer variables must be positive (`>= 1`), except `XT_CHK_FRAME` / `XT_CHK_CMD` (`1..=16`) and `XT_IPC_POLL_US` (`>= 0`).

| Variable | Default | Scope | Description |
| --- | --- | --- | --- |
| `XT_MAX_FRAME_BYTES` | `67,108,864` (`64 MiB`) | Wire | Maximum wire/IPC frame size in bytes. |
| `XT_CHK_FRAME` | `8` | Wire | Frame checksum width in bytes (`1..=16`). |
| `XT_CHK_CMD` | `16` | Wire | Command and state digest checksum width in bytes (`1..=16`). |
| `XT_NET_MAX_CONNECTIONS` | `64` | `TcpCluster` | Maximum concurrent inbound TCP connections accepted per node. |
| `XT_NET_BODY_TIMEOUT_MS` | `10,000` | `TcpCluster` | Maximum milliseconds to receive a TCP frame body once its 8-byte checksummed length header has started arriving. |
| `XT_MAX_INBOX` | `1,024` | `Gate` | Maximum pending messages and client operations queued on `Gate`. |
| `XT_MAX_WAITERS` | `1,024` | `Gate` | Maximum concurrent `await_event()` / `await_leader()` waiters on `Gate`. |
| `XT_MAX_COMMANDS` | `1,024` | `Engine` | Maximum queued pending commands in `Engine` (`Code::RepairBusy` / capacity rejection above limit). |
| `XT_MAX_REQUESTS` | `1,024` | `Engine` | Maximum concurrent in-flight Raft/replication requests tracked by `Engine`. |
| `XT_IPC_POLL_US` | `0` | Linux `shmem-ipc` | Cooperative reply poll window in microseconds before sleeping (set e.g. `XT_IPC_POLL_US=60` for low-latency Linux). |

---

## 3. Events

| Emitter | Event / Hook | Payload / Meaning |
| --- | --- | --- |
| `Gate` | `GateEvent::Change(Status)` | Emitted on role/leader/term/follower changes: `Status { state, leader, term, seq, commit_seq, followers, run }`. |
| `Gate` | `GateEvent::Commit(Seq)` | Committed Raft log index advanced (`Seq`). |
| `Gate` | `GateEvent::Cmd { cmd_seq, cmd_count }` | Application batch committed (`cmd_count == 0` marks an internal protocol command such as repair). |
| `Gate` | `GateEvent::Sync { ... }` | Result of command quorum verification: `cmd_seq`, `sync_seq`, `quorum`, `agree`, `disagree`, and `values` (`Some(Vec<Bytes>)` when quorum agrees with this node; `None` otherwise). |
| `Gate` | `GateEvent::Clock(String)` | Run-relative synchronized clock became ready for the given run ID. |
| `Gate` | `on_warn`, `on_error`, `GateEvent::Close` | Non-fatal transport/protocol warnings, fatal node errors (`Error::code`), and `Gate` shutdown. |
| `Proc` / `Apply` | `on_warn`, `on_error`, `on_close` | Per-worker warnings and errors (see [rust/example2/](/rust/example2)). |
| `TcpCluster` | `on_warn`, `on_error` | Connection/framing drops (`io::Error` via `on_warn`) and socket/listener failures (`io::Error` via `on_error`). |
| `Supervisor` | `on_open`, `on_error`, `on_close` | New supervised `&Gate` ready, supervision/repair failure, and permanent stop. |

---

## 4. Final Notes

- **Application checksums & idempotency:** If you're really serious you'll choose to checksum your commands before they're sent from their source to `Gate` where they are appended, and have your WASM `step()` verify the input checksum and add a checksum (bound to `run`, `cmdSeq`, and request identity) to return values too. This library protects commands once appended, but what happens before `Gate` and on return values handed back to your caller is outside our control. Deduplicate by `requestId` in WASM state if duplicate `fwd_cmd` execution must be idempotent.
- **Idle integrity pump:** MonsterXt hashes 100% of WASM linear memory on every command batch and has no separate background scrubber. For workloads that can sit idle with zero commands, run an internal **pump** — any node in the cluster (the leader locally, or any follower via `gate.append(...)`) appends a lightweight no-op command on a schedule whenever no real traffic has executed (recommended: **`1 s`** pump for 3-node clusters, costing `~0.4%` of 1 core on 64 MiB; **`1–60 s`** for 5-node clusters) so latent WASM RAM bit-flips are caught and cold `DB1` logs continue rotating. See [MODEL.md](MODEL.md) for the exact pump sensitivity numbers.
- **2-physical-core CPU pinning (Linux):** To isolate `procA` and `procB` against deterministic single-core CPU ("mercurial core") defects across all Raft, `XXH3`, and `DB1` paths, pin `procA` and `procB` to **2 distinct physical cores** (never SMT/Hyper-Threading siblings of the same core). This fits cleanly on both cloud servers and 4-core edge boards such as the Raspberry Pi Zero 2 W. See [MODEL.md](MODEL.md) for details.
- **Allocator (`mimalloc`):** On Linux the `monsterxt` library stays allocator-agnostic. We've found that production binaries benefit with `mimalloc`. See [rust/bench/README.md](rust/bench/README.md) for exact allocator flags and details.
