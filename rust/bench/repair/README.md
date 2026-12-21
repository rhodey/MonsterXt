# MonsterXt Online Repair Benchmark

Measures real wall-clock online repair timings for RAM-only WASM linear memory
(`8 MiB`, `64 MiB`, `256 MiB`) and retained in-memory SQLite `DB1` across three
supervised MonsterXt members on loopback TCP.

Running on loopback isolates MonsterXt's own CPU, `shmem-ipc`, Cranelift WASM
compilation, `XXH3-128` hashing, and `:memory:` `DB1` serialize/install costs
without assuming a specific embedded transport. Users can add their target
link's serialization time (`(db1_bytes + ram_bytes) / link_bandwidth`) and
per-chunk RTT (`chunk_count × link_rtt`) directly on top of the measured
loopback baselines.

## Scenarios

Before every trial, the elected leader pre-fills `650` batches (`~1,300` Raft
log entries at `100` CMDs/batch × `128 B/CMD` ≈ `8.3–9.0 MiB` `:memory:` `DB1`)
and verifies 3/3 `SYNC` agreement so `DB1` snapshot, transfer, and install run
at realistic steady-state retention (`keep = 1_000 / 1_500`).

1. `idle` (`8m-idle`, `64m-idle`, `256m-idle`): sends `SIGKILL` to a follower's
   `apply` child process and measures full `Supervisor` recovery (`restart_delay`
   + 3 child spawns + Cranelift compile + initial `memory_hash` + TCP reconnect
   + `repair_begin` pin/vote + sequential `DB1` & WASM RAM transfer +
   `ProtocolStore::install` + `Apply` swap + `repair_installed` ack), then
   verifies 3/3 post-repair consensus on the same unbroken `run`.
2. `active` (`8m-active-100hz`, `64m-active-100hz`, `256m-active-30hz`): runs a
   live paced workload (`100` CMDs/batch × `128 B/CMD` at `100 Hz` =
   `10,000 CMD/s` for `8 / 64 MiB`, and `30 Hz` = `3,000 CMD/s` for `256 MiB`)
   while crashing and repairing a follower through `Supervisor`, measuring end-to-end
   vulnerability time through post-install `SYNC` catch-up as well as live
   workload throughput, failures, and latency during repair.
3. `poll0` (`64m-idle-poll0`, `64m-active-100hz-poll0`): repeats the `64 MiB`
   trials with `XT_IPC_POLL_US=0` (polling disabled) to isolate the `shmem-ipc`
   `64 KiB` ring-hop sensitivity.

## Usage

From `rust/`, build and run the repair benchmark with Rust 1.94+ and Python 3.9+
(no WASI SDK required; `write-wasm` emits and validates a fixed-memory WASM 1.0
guest directly):

```sh
python3 bench/repair/local.py --repeats 3 --output target/repair-bench-results.json
```

See `python3 bench/repair/local.py --help` for options (`--trials`, `--repeats`,
`--keep-target`, `--keep-trigger`, `--repair-pages`).

## Results

On December 20, 2026, MonsterXt `0.9.1` (Rust `1.94.0`, `mimalloc`, Amazon Linux
2023) ran on one AWS `c8g.4xlarge` (16 Graviton4 vCPUs, 30 GiB RAM) using
loopback TCP and Linux `shmem-ipc` with library defaults (`keep = 1_000 / 1_500`,
`repair.pages = 256` = `1 MiB`/chunk, `election_timeout = 100 ms`,
`append_timeout = 300 ms`, `repair.timeout = 10 s` for `8 / 64 MiB` and `15 s`
for `256 MiB`). Every value is the median of 3 runs. All 24 runs completed on
the same unbroken `run` nonce with 3/3 `SYNC` agreement, `0` disagreements, and
`0` failed workload batches.

### Loopback online repair timings (median of 3 runs)

| Trial | `XT_IPC_POLL_US` | Total $T_{\text{vuln}}$ | Spawn + compile | Pin + status | DB1 transfer (`~8.3–9.0 MiB`) | RAM transfer | Install + confirm | Catch-up | RAM chunk RTT (p50 / max) | Peak donor RSS (4-proc tree) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `8m-idle` | `60` | 118.1 ms | 32.1 ms | 36.8 ms | 15.3 ms | 26.2 ms (305 MiB/s) | 7.6 ms | 0.0 ms | 1.72 / 2.07 ms | 197.1 MiB |
| `8m-active-100hz` | `60` | 122.2 ms | 32.1 ms | 38.7 ms | 15.7 ms | 26.9 ms (298 MiB/s) | 7.5 ms | 1.3 ms | 1.74 / 2.50 ms | 190.3 MiB |
| `64m-idle` | `60` | 325.7 ms | 42.1 ms | 42.0 ms | 13.8 ms | 195.9 ms (327 MiB/s) | 31.6 ms | 0.0 ms | 1.60 / 2.52 ms | 314.4 MiB |
| `64m-active-100hz` | `60` | 427.1 ms | 42.4 ms | 40.4 ms | 15.4 ms | 291.3 ms (220 MiB/s) | 32.7 ms | 4.8 ms | 1.75 / 5.56 ms | 334.3 MiB |
| `64m-idle-poll0` | `0` | 340.4 ms | 41.6 ms | 55.2 ms | 13.7 ms | 199.6 ms (321 MiB/s) | 30.1 ms | 0.0 ms | 1.65 / 2.64 ms | 316.5 MiB |
| `64m-active-100hz-poll0` | `0` | 448.1 ms | 41.7 ms | 54.5 ms | 15.3 ms | 297.5 ms (215 MiB/s) | 34.5 ms | 4.6 ms | 1.75 / 5.68 ms | 318.4 MiB |
| `256m-idle` | `60` | 1,013.0 ms | 71.3 ms | 48.2 ms | 14.0 ms | 771.5 ms (332 MiB/s) | 107.8 ms | 0.0 ms | 1.60 / 2.37 ms | 725.9 MiB |
| `256m-active-30hz` | `60` | 1,422.4 ms | 72.3 ms | 48.3 ms | 14.1 ms | 1,157.5 ms (221 MiB/s) | 115.0 ms | 14.7 ms | 1.67 / 7.91 ms | 710.1 MiB |

### Live workload during repair

Target rate: `100` CMDs/batch × `128 B/CMD` at `100 Hz` (`10,000 CMD/s`) for
`8 / 64 MiB` and `30 Hz` (`3,000 CMD/s`) for `256 MiB`.

| Trial | Achieved rate | Failed batches | Batch p50 | Batch p95 | Batch p99 | Batch max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `8m-active-100hz` | 100.8 Hz (10,083 CMD/s) | 0 | 0.85 ms | 0.96 ms | 2.44 ms | 2.44 ms |
| `64m-active-100hz` | 100.5 Hz (10,048 CMD/s) | 0 | 3.71 ms | 5.76 ms | 6.95 ms | 7.61 ms |
| `64m-active-100hz-poll0` | 100.4 Hz (10,041 CMD/s) | 0 | 3.71 ms | 5.78 ms | 6.85 ms | 7.81 ms |
| `256m-active-30hz` | 30.3 Hz (3,025 CMD/s) | 0 | 16.39 ms | 18.15 ms | 27.12 ms | 27.12 ms |

### Extrapolated non-loopback LAN deployments

Adding sequential wire serialization + LAN RTT (`1 Gbps LAN`: `112 MiB/s` usable
TCP payload + `0.15 ms` RTT/chunk; `10 Gbps LAN`: `950 MiB/s` usable TCP payload
+ `0.10 ms` RTT/chunk) on top of the measured loopback baselines:

| Tier & workload | Measured loopback | Extrapolated 1 Gbps LAN | Extrapolated 10 Gbps LAN |
| --- | ---: | ---: | ---: |
| `8 MiB` `idle` / `active 100 Hz` | `0.12 s` / `0.12 s` | `0.27 s` / `0.28 s` | `0.14 s` / `0.14 s` |
| `64 MiB` `idle` / `active 100 Hz` | `0.33 s` / `0.43 s` | `0.98 s` / `1.09 s` | `0.41 s` / `0.51 s` |
| `256 MiB` `idle` / `active 30 Hz` | `1.01 s` / `1.42 s` | `3.41 s` / `3.82 s` | `1.32 s` / `1.73 s` |
