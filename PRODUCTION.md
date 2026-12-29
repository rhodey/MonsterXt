# MonsterXt Production Guide

## 1. Configuration

### How to Optimize: 64 MiB WASM RAM

Each node stores two in-memory state types: **DB1** (two in-memory SQLite copies, one per `Proc`, holding Raft logs and protocol metadata) and **WASM RAM** (one copy in `Apply`, holding deterministic guest linear memory). The library defaults are tuned for a **3-node ECC Linux cluster** running 64 MiB WASM RAM (`16,384` 4 KiB pages) over private LAN networking (1–10 Gbps, < 1 ms RTT) at **10,000 CMD/s** (`100` batches/s × `100` CMDs/batch at `≈ 128 B/CMD`, generating up to `200` Raft log entries/s) — clearing **`1 in 100 Million` cluster-years** on integrity and transient error run continuity (see [MODEL.md](MODEL.md) for 3-, 5-, and 7-node comparisons across 8 MiB, 64 MiB, and 256 MiB WASM RAM tiers):

```rust
// Rust configuration (monsterxt::{proc, engine, gate, repair, supervisor})
// All values below match the library defaults for a 64 MiB WASM RAM baseline.
let mut proc_opts = monsterxt::proc::Options::default();
proc_opts.protocol.election_timeout = Duration::from_millis(100); // rpc_timeout = 0.3x (30 ms), retryms = 0.1x (10 ms)
proc_opts.protocol.append_timeout = Duration::from_millis(300);   // tolerate brief stalls/failovers without spurious client timeouts
proc_opts.protocol.keep = Some(monsterxt::engine::Retention {
    target: 1_000,                         // 5.0 s catch-up at 200 entries/s (50 s at 10 Hz); ~9.5 MiB avg (~11.4 MiB max)/DB1 (~46 MiB donor 4x peak)
    trigger: 1_500,                        // prune 500 entries every ~2.5 s at peak rate (0.40% of batches — outside p99)
});
proc_opts.protocol.repair = monsterxt::repair::types::RepairOptions {
    pages: 256,                            // 1 MiB/chunk -> 64 RAM chunks; ~13 ms per RPC on 1 Gbps LAN (~5 ms on 10 Gbps)
    timeout: Duration::from_secs(10),      // 10 s: full DB1 + 64 MiB RAM rebuild (~1.65 s on 1 Gbps LAN, ~0.87 s on 10 Gbps)
};

let gate_opts = monsterxt::gate::GateOptions {
    tick_interval: Duration::from_millis(5),
    local_timeout: Duration::from_millis(500),
    apply_timeout: Some(Duration::from_millis(600)), // default: 2 x append_timeout
    ..Default::default()
};

let supervisor_opts = monsterxt::supervisor::SupervisorOptions {
    restart_delay: Duration::from_millis(25),
    startup_timeout: Duration::from_secs(3),
};
```

Sizing notes for a 64 MiB WASM RAM cluster at 10,000 CMD/s (`100` batches/s × `100` CMDs/batch at `≈ 128 B/CMD`):
- **Repair chunk & RPC budget:** `repair.pages = 256` transfers `1 MiB` per DB1 batch and WASM RAM chunk (`64` RAM chunks, `10` DB1 chunks avg), well below the `64 MiB` `XT_MAX_FRAME_BYTES` ceiling. Repair chunk RPCs use `max(append_timeout, rpc_timeout)` (`300 ms` default), giving ample headroom over `~13 ms` 1 Gbps chunk RTT. For dedicated low-jitter 20 Hz control loops tuning `election_timeout = 50` ms, set `append_timeout = 150` ms and lower `tick_interval` to `2` ms.
- **RAM growth during repair:** Donors pin a frozen copy of WASM linear memory in `Apply` (`2×` WASM RAM = `128 MiB`) and synchronously serialize an immutable DB1 snapshot in each `Proc` (`2×` DB1 per `Proc` = **`4×` DB1** across `procA` + `procB`) until repair finishes or `repair.timeout` expires. Targets stage the incoming WASM image (`2×` WASM RAM) before swapping it in.
- **Sizing `keep.target` / `keep.trigger` for online repair catch-up:** Because `prune()` continues running while a donor copies WASM RAM, choose `keep.target >= entry_rate × T_repair` with headroom so the newly repaired target can catch up from `repair_begin` without hitting `REPAIR_NO_REPL`. At `200` entries/s (`100` batches/s), `keep = 1_000 / 1_500` gives a **`5.0 s`** catch-up window (`~3×` typical repair time on 1 Gbps LAN; `50 s` at `10 Hz`) while pruning `500` entries every `~2.5 s` (`0.40%` of batches — outside `p99`). For higher batch rates or longer repair budgets, scale `keep.target` proportionally (e.g., `2_000 / 2_500` covers the full `10 s` `repair.timeout` at `200` entries/s).
- **Total memory budget:** Each node holds `2×` DB1 (`procA`, `procB`) + `1×` live WASM RAM (`apply`) + `Gate`'s sample buffer (`16 MiB` default). At `≈ 128 B/CMD` (`≈ 12.8 KiB` per 100-CMD batch; `≈ 6.4 KiB` average entry with unpaired SYNCs + ~25% SQLite overhead), `keep = 1_000 / 1_500` (avg `1,250` entries, max `1,500`) is `≈ 9.54 MiB` avg (`≈ 11.4 MiB` max) per DB1 (`≈ 19.1 MiB` avg across both Procs; `≈ 45.8 MiB` donor `4×` repair peak), putting steady-state data memory at `≈ 99 MiB` and **donor repair data peak at ≈ 190 MiB** (`128 MiB` peak WASM RAM + `≈ 45.8 MiB` donor `4×` DB1 + `16 MiB` sample buffer). Adding the `~130–170 MiB` fixed 4-process runtime overhead (`mimalloc` + `wasmtime`/Cranelift + IPC buffers) gives **`~334 MiB` measured peak donor RSS** (`VmHWM`) — fitting comfortably inside a **512 MiB** per-node RAM budget.

---

### Option Reference

#### `engine::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `election_timeout` | `100` ms | Min `10` ms. Derives `rpc_timeout = 0.3 × election_timeout` and `retryms = max(2, 0.1 × election_timeout)`. |
| `append_timeout` | `300` ms | Total caller wait for `Gate::append()` / `Gate::append_batch()` and Raft replication. Timing out does **not** cancel in-flight execution. |
| `keep.target` | `1,000` | Entries kept after pruning. `None` to disable retention. Size `>= entry_rate × T_repair`. |
| `keep.trigger` | `1,500` | Prune threshold; must be strictly greater than `target` when enabled. |
| `repair.pages` | `256` | Pages per DB1 donation batch and WASM RAM transfer chunk (`1 MiB` default). |
| `repair.timeout` | `10,000` ms | Total wall-clock budget per repair attempt. |
| `rpc_max` | `1,024` | Max log entries per replication RPC. |
| `rpc_max_bytes` | `32 MiB` | Max bytes per replication RPC. |
| `clock_sync_interval` | `100` ms | Steady-state follower 2-Proc clock sync interval (`0` disables clock and sampling; `Gate` inherits via `hello`). |

#### `proc::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `protocol` | `engine::Options::default()` | From the above table. |
| `local_timeout` | `500` ms | Local IPC/ack timeout between `Gate` and `Proc*`. |

#### `gate::GateOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `tick_interval` | `5` ms | Protocol clock cadence. Drives timers. Not throughput. |
| `local_timeout` | `500` ms | Handshake/local RPC deadline to workers (`procA`/`B`, `apply`). |
| `apply_timeout` | `None` (`2 × append_timeout`) | Local `apply` execution watchdog; defaults to twice Proc's resolved `append_timeout`. |
| `max_samples` | `1,024` | Maximum buffered leader clock samples (`>= 1`). |
| `max_sample_bytes` | `16 MiB` | Maximum total buffered sample payload bytes at the leader (`>= 1`). |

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
| `startup_timeout` | `3,000` ms | Maximum wait for `Gate` + all 3 workers to open cleanly. |

---

## 2. Environment Variables

Environment variables cover defaults kept out of the main option structs.

| Variable | Default | Scope | Description |
| --- | --- | --- | --- |
| `XT_MAX_FRAME_BYTES` | `67,108,864` (`64 MiB`) | Wire | Maximum wire/IPC frame size in bytes. |
| `XT_CHK_FRAME` | `8` | Wire | Frame checksum width in bytes (`1..=16`). |
| `XT_CHK_CMD` | `16` | Wire | Command and state digest checksum width in bytes (`1..=16`). |
| `XT_NET_MAX_CONNECTIONS` | `64` | `TcpCluster` | Maximum concurrent inbound TCP connections accepted per node. |
| `XT_NET_BODY_TIMEOUT_MS` | `10,000` | `TcpCluster` | Per-read idle timeout in milliseconds while receiving a TCP frame body after its 8-byte checksummed header has been read. |
| `XT_MAX_INBOX` | `1,024` | `Gate` | Maximum pending messages and client operations queued on `Gate`. |
| `XT_MAX_WAITERS` | `1,024` | `Gate` | Maximum concurrent `await_event()` / `await_leader()` waiters on `Gate`. |
| `XT_MAX_COMMANDS` | `1,024` | `Engine` | Maximum queued pending commands in `Engine` (`Code::SendError` capacity rejection above limit). |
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
| `Proc` / `Apply` | `on_warn`, `on_error`, `on_close` | Per-worker warnings and errors (see [rust/example2/](rust/example2/)). |
| `TcpCluster` | `on_warn`, `on_error` | Connection/framing drops (`io::Error` via `on_warn`) and socket/listener failures (`io::Error` via `on_error`). |
| `Supervisor` | `on_open`, `on_error`, `on_close` | New supervised `&Gate` ready, supervision/repair failure, and permanent stop. |

---

## 4. Final Notes

- **Application checksums:** If you're really serious you'll choose to checksum your commands before they're sent from their source to `Gate` where they are appended, and have your WASM `step()` verify the input checksum and add a checksum to return values too. This library protects commands once appended, but what happens before `Gate`, and on return values handed back to your caller, is outside our control. For `sample()` / `samples()`, pass each returned raw `frame` into `append()` and verify it inside `step()` (see [wasm/sample.h](wasm/sample.h) and [example3/](example3/)).
- **Idle integrity pump:** MonsterXt hashes 100% of WASM linear memory on every command batch and has no separate background scrubber. For workloads that can sit idle with zero commands, run an internal **pump** — any node in the cluster (the leader locally, or any follower via `gate.append(...)`) appends a lightweight no-op command on a schedule whenever no real traffic has executed (recommended: **`1 s`** pump for 3-node clusters; **`1–60 s`** for 5-node clusters) so latent WASM RAM bit-flips are caught and cold `DB1` logs continue rotating. See [MODEL.md](MODEL.md) for the exact pump sensitivity numbers.
- **3-physical-core CPU pinning (Linux):** To isolate `procA`, `procB`, and `Gate` against deterministic single-core CPU ("mercurial core") defects, pin each of those three processes to a distinct physical core (never SMT/Hyper-Threading siblings of the same core), deploy `procA` and `procB` as distinct binary copies on disk (ideally statically linked with `musl`), and keep the Hardened User Contract's output-CRC consumer off `Gate`'s core (on a remote client, sharing a `Proc` core, or on a separate core). See [MODEL.md](MODEL.md) for details.
- **Allocator (`mimalloc`):** On Linux the `monsterxt` library stays allocator-agnostic. We've found that production binaries benefit with `mimalloc`. See [rust/bench/README.md](rust/bench/README.md) for exact allocator flags and details.
