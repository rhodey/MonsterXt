# MonsterXt + MonsterFt Fault-Tolerant Avionics Demo

## Goal

Demonstrate **MonsterXt** (deterministic WASM state machine replication) and **MonsterFt** (fault-tolerant SQLite) flying an **F-14 Tomcat** through live aerobatics (`ORBIT`, `ROLL`, `BARREL`, `LOOP`, `TURN`, `DIVE`) in **X-Plane 12** while surviving live hardware, software, network, and RF faults — streamed via OBS with a transparent live HUD overlay.

---

## Architecture

### Two Clusters, Realistic Avionics Split

1. **Onboard Flight Control Computer — MonsterXt (3 nodes)**
   - Runs as 3 nodes on `mac2` (local TCP) or on **3× Raspberry Pi Zero 2 W** connected in a full 3-node UART mesh via **SC16IS752** dual-UART SPI breakouts (`/dev/ttySC0`, `/dev/ttySC1`, 115200 baud in `--pi` mode, up to 1000000 baud supported, **COBS** framing with `0x00` packet delimiter and no redundant CRC because MonsterXt already verifies an 8-byte XXH3 checksum on every frame).
   - Each `xt-node` runs **4 isolated OS processes** (`gate`, `procA`, `procB`, `apply`) via `monsterxt::supervisor::Supervisor` communicating over shared-memory IPC (`iceoryx2`/`shmem-ipc`).
   - Executes a deterministic C11 WASM autopilot (`demo/autopilot/target/step.wasm`) at 30 Hz (10 Hz in `--pi-115200` mode) with end-to-end app-level IEEE CRC32 across all three boundaries:
     - **IMU in:** `flight-bridge` stamps IEEE CRC32 onto every IMU sample; `step.c` verifies each sample's CRC32 before triplex median voting under MonsterXt `SYNC`.
     - **RF commands in:** `ft-node` (`apply_sql`) seals an IEEE CRC32 onto each committed RF command in SQLite and `demo` broadcasts it; all 3 Xt nodes relay received RF commands via tagged `gate.sample()` (so the leader borrows a follower's radio if its own RF link is down), and `step.c` verifies CRC32 and votes/selects the winning command deterministically under MonsterXt `SYNC`.
     - **Control outputs out:** `step.c` stamps IEEE CRC32 onto every `control_output`; `flight-bridge` (`voter.zig`) verifies CRC32 and requires 2-of-3 node agreement before moving flight surfaces.
   - Includes stall/overspeed guards, two-band altitude envelope (`7,000–12,000 ft` start box, `4,500–24,000 ft` hard abort), an SF Bay soft geofence (`8–10.5 NM` homing blend), seamless `LOOP -> DIVE` backside energy recovery, and gimbal-lock-free body-rate aerobatics.

2. **Ground Control Station (GCS) — MonsterFt (3 nodes)**
   - Runs on `mac2` alongside X-Plane 12 as 3 nodes.
   - Each `ft-node` runs **5 isolated OS processes** (`gate`, `procA`, `procB`, `procC`, `apply`) via `monsterft::supervisor::Supervisor` managing replicated SQLite databases (`mission_state`, `black_box_log`, `fault_log`).
   - Persists every airshow maneuver before radio uplink and logs black-box snapshots and fault events every 1.5 seconds via `record_black_box`.

3. **Zig Orchestration Layer (`demo/super/`)**
   - **`super-node`** — One per cluster node (6 locally, or 3 on the Pis + 3 on `mac2`). Supervises its Rust `xt-node` or `ft-node` with dual liveness watchdogs (`5 s` `SuperLink` silence + `15 s` Xt / `45 s` Ft gate-closed), rotates its `--log-file` asynchronously in place at `20 MiB`, sends `1 s` `--director-addr` heartbeats and unexpected child-exit reports to `demo`, proxies peer RPC frames over TCP or COBS-framed UART, caches latest UDP IMU (`500 ms` TTL) and RF/GCS commands for embedded-style polling (`POLL_REQ`/`POLL_RES`), forwards pushed `TAG_OUT_SEND` messages over UDP to `--out-addr` (with optional `corrupt_out_crc` / `rogue_out` fault injection), and runs the per-node **fault switchboard** (including `wipe_sqlite` and `damage_sqlite` storage faults for Ft).
   - **`flight-bridge`** — Minimal X-Plane 12 hardware adapter (zero child processes). Binds fixed default `--xp-bind 0.0.0.0:49302` (`RREF`/`DREF`/`PREL`/`CMND`), reads X-Plane `RREF` datarefs (`SIM_DATAREFS`) with 30 Hz stall detection/resubscription, fans out 3 independent IMU streams (supporting `corrupt_imu` and `corrupt_imu_crc` injection), verifies each Xt node's `step.c` **output CRC32** and runs a **2-of-3 actuator voter** (`voter.zig`) across `Control` outputs emitted from `GateEvent::Sync` by all 3 Xt nodes before writing X-Plane `DREF` (with `500 ms` stale-control / post-unpause grace and a **30 Hz closed-loop wings-level / pull-out emergency PD fail-safe**), auto-teleports to SF Bay via `PREL`, recovers from crashes/water impacts via `PREL`, sets weather/daylight wrap/Circle view with startup camera distance framing, auto-refuels, auto-unpauses on ready and auto-pauses on exit, and mirrors `sim_state` and Xt messages to `demo`.
   - **`demo`** — Root show director. Spawns and self-heals the chosen topology (auto-respawning `flight-bridge` and `super-node`s with hang detection, skipping local Xt in `--external-xt` mode and `flight-bridge` in `--no-xplane` smoke tests), monitors cluster blackouts with staggered `XT_RECOVERY_RESTART` and `FT_RECOVERY_RESTART` (escalating prolonged Ft blackouts to 3-node `FT_RECOVERY_WIPE`), writes durable anomalies to `error.txt`, rotates `error.txt`/`log.txt` (`--log-file`) in place at `100 MiB`, runs the simulated 1-radio multi-drop RF bus, Ft-driven airshow scheduler, **24-fault Chaos Director**, live console status, and the embedded HTTP/SSE **OBS Browser Source HUD** server (`hud.zig` + `hud.html` on port `49400`). `step.wasm` boots directly into F-14 `ORBIT` (`9,000 ft`, `350 kt`, `15°` bank), so every RF command carries `mission_seq >= 1` through the normal Ft -> RF -> Xt path.

---

## Transport Map

| Hop | Transport | Framing / Protocol |
| --- | --- | --- |
| `xt-node` / `ft-node` internal workers (`gate`, `proc*`, `apply`) | Shared memory (`iceoryx2` / `shmem-ipc`) | Native MonsterXt / MonsterFt local RPC (zero proxy overhead) |
| Rust node <-> local Zig `super-node` | Unix socketpair (`--super-fd`) | `[u32 BE len][u8 tag][payload]` (`PEER_SEND`, `PEER_RECV`, `POLL_REQ`, `POLL_RES`, `OUT_SEND`, `FAULT_INJECT`, `PING`, `PONG`) |
| `super-node` <-> `super-node` (mac2 local) | TCP | `[u32 BE len][from_len][from_id][cluster_frame]` |
| `super-node` <-> `super-node` (3× Pi Zero 2 W) | UART (`/dev/ttySC0`, `/dev/ttySC1`) | **COBS** + `0x00` delimiter (raw 8N1, 115200 baud in `--pi` mode, up to 1000000 baud) |
| `flight-bridge` <-> `super-node`s (Xt) | UDP (localhost or LAN/WiFi) | JSON (3× IMU fan-out, 3× `Control` streams voted 2-of-3 before moving flight surfaces) |
| `demo` <-> `super-node`s / `flight-bridge` | UDP (localhost or LAN/WiFi) | JSON (RF commands, Ft SQLite commands, Chaos switchboard, mirrored Xt messages & `sim_state`) |
| `flight-bridge` <-> X-Plane 12 | Localhost UDP (`127.0.0.1:49000`, local `--xp-bind 0.0.0.0:49302`) | X-Plane native `RREF` (datarefs), `DREF` (yoke/throttle/override), `PREL` (teleport/reset), `CMND` |

---

## Directory Layout

```text
demo/
  SUMMARY.md              # This document
  run-mac2.sh             # Builds, syncs, launches detached under caffeinate (and deploys/stops --pi), and fetches logs via --stop
  wasi/                   # WASI SDK fetch script (toolchain gitignored)
  pi/                     # ARM64 cross-compile scripts for Raspberry Pi Zero 2 W
  autopilot/              # Pure C11 WASM autopilot (step.c -> target/step.wasm)
  cluster/                # Rust consensus engines (xt-node, ft-node) + autopilot.rs ABI/tests
  super/                  # Zig orchestration (demo director, super-node, minimal flight-bridge)
```

---

## 24-Fault Chaos Director

All faults are triggered by `demo` over UDP (`corrupt_imu` / `corrupt_imu_crc` via `flight-bridge`, RF faults in `demo`, and node/worker/network/output/SQLite faults via each target `super-node`'s switchboard), alternating evenly across both followers (round-robin) and interleaving Xt, Ft, and RF:

### MonsterXt Faults (12)
- **IMU Bad** — `+90°` roll spike on 1 Xt follower for 4 s; rejected by triplex median voting in `step.c`.
- **IMU CRC Bad** — Flips CRC32 on 1 Xt follower's IMU stream for 4 s; dropped by `step.c` CRC32 check under `SYNC`.
- **Cosmic Ray Bit-Flip** — `SIGUSR1` → Xt follower's `apply` worker flips live WASM RAM & output; caught by `SYNC` and repaired.
- **Worker Damage (`procA`)** — `SIGUSR1` → flips last byte of `procA`'s reply frame to Gate.
- **Worker Crash (`procB`)** — `SIGKILL` → kills `procB` OS process; supervisor recovers on 2/3.
- **Worker Freeze (`procB`)** — `SIGSTOP` for 1.5 s → trips `LOCAL_TIMEOUT` watchdog; supervisor recovers.
- **Net Partition (`cut_net`)** — Drops all TX/RX peer frames on 1 Xt follower for 4 s.
- **Packet Loss (`drop_rate`)** — Drops 35% of peer frames on 1 Xt follower for 4.5 s.
- **Actuator CRC Bad** — `super-node` corrupts outgoing `Control` CRC32 for 4 s; dropped by `voter.zig` while 2/3 fly.
- **Actuator Disagree** — `super-node` rewrites outgoing `Control` to a valid-CRC32 rogue hard-left deflection (`roll = -1.0`); rejected by 2-of-3 `voter.zig`.
- **Power-Off Xt Follower / Leader** — `SIGKILL` Xt follower or leader for 3 s; mid-flight Raft failover with run survival.

### MonsterFt Faults (9)
- **Worker Damage (`procA`)**, **Worker Crash (`procB`)**, **Worker Freeze (`procB`)** — Exercises 5-process isolation & watchdog recovery on Ft.
- **Net Partition (`cut_net`)** & **Packet Loss (`drop_rate`, 35%)** — Exercises Ft Raft resilience over degraded links.
- **Power-Off Ft Follower / Leader** — `SIGKILL` Ft follower or leader for 4 s; SQLite commits on 2/3 and fails over cleanly.
- **SQLite Disk Gone (`wipe_sqlite`)** — Power-offs an Ft follower and deletes all its SQLite DB1/DB2 files; node rebuilds from peers on restart.
- **SQLite Disk Damage (`damage_sqlite`)** — Power-offs an Ft follower and corrupts its SQLite DB2 header on disk; MonsterFt detects `RepairStartup` and heals DB2 online via `sqlite_dbpage` peer repair.

### RF Link Faults (3)
- **Leader-Only RF Failure** — Drops RF uplink packets only to the active Xt leader for 10 s; followers relay the CRC32 command via `gate.sample()`.
- **RF CRC Bad** — Broadcasts a spoofed RF command with invalid CRC32; rejected deterministically by `step.c` under `SYNC`.
- **RF Link Blackout** — Drops the shared GCS ⇄ Aircraft radio link for 6 s; Xt flies autonomously while Ft queues pending maneuvers until RF returns.

---

## Future Fault & Recovery Modes Backlog

1. **Single-Channel Output Loss** — Silence the active Xt leader's output channel to `flight-bridge` while keeping its cluster link alive.
2. **Single-Cable Asymmetric Cut** — Cut just 1 edge of the 3-node triangle (`cut_net` with `peer: "<id>"`, already supported in `super-node`).
3. **Frozen / Stuck IMU Sensor** — Freeze 1 Xt node's IMU at a stale snapshot for 4 s mid-roll (gyro lockup).
4. **Simultaneous Cross-Cluster Fault** — Fault 1 Ft follower and 1 Xt follower concurrently.

---

## Build & Run

```sh
# 1. Build WASM autopilot (once, or after editing step.c)
./demo/autopilot/build.sh

# 2. Test & build Rust cluster nodes (xt-node, ft-node)
(cd demo/cluster && cargo test && cargo build --release --bins)

# 3. Build Zig orchestration (demo, super-node, flight-bridge)
(cd demo/super && zig build test && zig build -Doptimize=ReleaseSafe)

# Optional: cross-compile ARM64 Pi artifacts (step.wasm, super-node, xt-node)
./demo/pi/build-arm64.sh

# 4. Build, sync, and launch live detached 24/7 F-14 airshow + chaos on mac2 (under caffeinate)
./demo/run-mac2.sh
./demo/run-mac2.sh --stop   # Stop detached demo cleanly and fetch log.txt* / error.txt*
./demo/run-mac2.sh --pi     # Also cross-compile/deploy Xt onto pi1/pi2/pi3 (--pi --stop fetches pi*.log*)

# Headless cluster smoke test (no X-Plane needed)
./demo/super/zig-out/bin/demo --no-xplane --chaos --seconds 25

# Running with 3 remote Raspberry Pi Xt super-nodes (IPv4:PORT)
./demo/super/zig-out/bin/demo --external-xt 1=<pi1-ip>:49101,2=<pi2-ip>:49101,3=<pi3-ip>:49101 --pi-115200 --chaos
```

---

## Remaining Maneuver Abort Cases

With MonsterXt run survival across leader failover enabled, none of the single-node faults in the 24-fault Chaos Director abort an active maneuver by themselves. Remaining cases to keep in mind and polish so live viewers rarely see unexplained maneuver aborts:

1. **Flight-envelope guards in `step.c` (carry forward for polish):**
   - `PHASE_ENTRY` immediately aborts to `ORBIT` if stalling (`< 185 kt`) or inverted (`>= 60°`), and times out after `6 s` if airspeed has not reached `min_ias` (`260 kt` for rolls, `280 kt` for high-G turns, `310 kt` for loops) or attitude has not stabilized wings-level. Tuning `demo` scheduling (e.g. requiring sufficient airspeed before dispatching a stunt) or relaxing entry pitch/speed thresholds will minimize these aborts.
   - Hard altitude box (`< 4,500 ft` or `> 24,000 ft`), overspeed (`> 520 kt`), and in-maneuver low-speed departure (`< 95 kt` loops, `< 145–155 kt` rolls/turns) safety guards. Keeping maneuver sizing and recovery well inside the `[7,000, 12,000] ft` start box avoids tripping these during normal shows.
2. **Host-level simultaneous quorum loss (mostly mitigated by `800 ms` laptop `local_timeout`):**
   - A host CPU stall long enough to trip `local_timeout` on 2+ local Xt nodes at once restarts the quorum into a fresh run (`seq = 1`, resetting `step.wasm` to `ORBIT/IDLE`). Moving Xt to dedicated Raspberry Pi nodes eliminates shared-laptop CPU contention.
3. **`CORRUPT IMU` with sparse per-tick sample arrival (mostly mitigated by healthy node timing):**
   - If only 1–2 IMU samples arrive in a 33 ms tick while one node's IMU is corrupted (`+90°` roll spike), the median/average cannot outvote the bad sensor on that tick and can kick attitude during `PHASE_ENTRY`.

---

## Milestones

- **Milestone 1 (Done):** C11 WASM autopilot + X-Plane 12 UDP bridge + F-14 Tomcat aerobatics (`ORBIT`, `ROLL`, `BARREL`, `LOOP`, `TURN`, `DIVE`).
- **Milestone 2 (Done):** Live 3-node MonsterXt (4-proc) + 3-node MonsterFt (5-proc SQLite) clusters wrapped in Zig `super-node`, `flight-bridge`, and `demo` launcher with COBS UART framing, 24-fault Chaos Director, and 24/7 self-healing supervision + log rotation.
- **Milestone 3 (Done — Hardware):** Deploy `super-node` + `xt-node` + `step.wasm` onto 3× Raspberry Pi Zero 2 W via `./demo/run-mac2.sh --pi` with SC16IS752 dual-UART boards (`dtoverlay=sc16is752-spi1`) and COBS UART mesh (`/dev/ttySC0`, `/dev/ttySC1`).
- **Milestone 4 (Done — Stream HUD):** Embedded HTTP + SSE server (`hud.zig` + `hud.html` on port `49400`) inside `demo` serving a transparent 1920×1080 flight-test HUD overlay for OBS Browser Source streaming to YouTube Live.
