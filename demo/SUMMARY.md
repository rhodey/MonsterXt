# MonsterXt + MonsterFt Fault-Tolerant Avionics Demo

## Goal

Demonstrate **MonsterXt** (deterministic WASM state machine replication) and **MonsterFt** (fault-tolerant SQLite) flying an **F-14 Tomcat** through live aerobatics (`ORBIT`, `ROLL`, `BARREL`, `LOOP`) in **X-Plane 12** while surviving live hardware, software, network, and RF faults — streamed via OBS with a transparent live HUD overlay.

---

## Architecture

### Two Clusters, Realistic Avionics Split

1. **Onboard Flight Control Computer — MonsterXt (3 nodes)**
   - Runs as 3 nodes on `mac2` (local TCP) or on **3× Raspberry Pi Zero 2 W** connected in a full 3-node UART mesh via **SC16IS752** dual-UART SPI breakouts (`/dev/ttySC0`, `/dev/ttySC1`, 921600 baud, **COBS** framing with `0x00` packet delimiter and no redundant CRC because MonsterXt already verifies an 8-byte XXH3 checksum on every frame).
   - Each `xt-node` runs **4 isolated OS processes** (`gate`, `procA`, `procB`, `apply`) via `monsterxt::supervisor::Supervisor` communicating over shared-memory IPC (`iceoryx2`/`shmem-ipc`).
   - Executes a deterministic C11 WASM autopilot (`demo/autopilot/target/step.wasm`) at 30 Hz with end-to-end app-level IEEE CRC32 across all three boundaries:
     - **IMU in:** `flight-bridge` stamps IEEE CRC32 onto every IMU sample; `step.c` verifies each sample's CRC32 before triplex median voting under MonsterXt `SYNC`.
     - **RF commands in:** `demo` stamps IEEE CRC32 onto RF commands; all 3 Xt nodes relay received RF commands via tagged `gate.sample()` (so the leader borrows a follower's radio if its own RF link is down), and `step.c` verifies CRC32 and votes/selects the winning command deterministically under MonsterXt `SYNC`.
     - **Control outputs out:** `step.c` stamps IEEE CRC32 onto every `control_output`; `flight-bridge` (`voter.zig`) verifies CRC32 and requires 2-of-3 node agreement before moving flight surfaces.
   - Includes stall and overspeed guards, two-band altitude envelope (`7,000–12,000 ft` start box, `4,500–18,000 ft` hard abort), and gimbal-lock-free body-rate aerobatics.

2. **Ground Control Station (GCS) — MonsterFt (3 nodes)**
   - Runs on `mac2` alongside X-Plane 12 as 3 nodes.
   - Each `ft-node` runs **5 isolated OS processes** (`gate`, `procA`, `procB`, `procC`, `apply`) via `monsterft::supervisor::Supervisor` managing replicated SQLite databases (`missions`, `black_box_log`, `faults`).
   - Persists every airshow maneuver before radio uplink and logs black-box snapshots and fault events every 1.5 seconds via `record_black_box`.

3. **Zig Orchestration Layer (`demo/super/`)**
   - **`super-node`** — One per cluster node (6 locally, or 3 on the Pis + 3 on `mac2`). Supervises its Rust `xt-node` or `ft-node`, proxies peer RPC frames over TCP or COBS-framed UART, caches latest UDP IMU and RF/GCS commands for embedded-style polling (`POLL_REQ`/`POLL_RES`), forwards pushed `TAG_OUT_SEND` messages over UDP to `--out-addr`, and runs the per-node **fault switchboard**.
   - **`flight-bridge`** — Minimal X-Plane 12 hardware adapter (~300 lines, zero child processes). Reads X-Plane `RREF` datarefs (`SIM_DATAREFS`), fans out 3 independent IMU streams (supporting `corrupt_imu` injection), verifies each Xt node's `step.c` **output CRC32** and runs a **2-of-3 actuator voter** (`voter.zig`) across `Control` outputs emitted from `GateEvent::Sync` by all 3 Xt nodes before writing X-Plane `DREF` (with 500 ms fail-safe stick centering), and mirrors `sim_state` and Xt messages to `demo`.
   - **`demo`** — Root show director. Spawns the chosen topology (local Xt/Ft `super-node`s + `flight-bridge`, skipping local Xt in `--external-xt` mode and skipping `flight-bridge` in `--no-xplane` smoke tests), listens for Ft `ft_change`/`maneuver_committed`/`black_box_stats` messages, runs the simulated 1-radio multi-drop RF bus, Ft-driven airshow scheduler, 9-fault Chaos Director, live console status, and (Milestone 4) the OBS HUD server. `step.wasm` boots directly into F-14 `ORBIT` (`9,000 ft`, `350 kt`, `25°` bank), so every RF command carries `mission_seq >= 1` through the normal Ft -> RF -> Xt path.

---

## Transport Map

| Hop | Transport | Framing / Protocol |
| --- | --- | --- |
| `xt-node` / `ft-node` internal workers (`gate`, `proc*`, `apply`) | Shared memory (`iceoryx2` / `shmem-ipc`) | Native MonsterXt / MonsterFt local RPC (zero proxy overhead) |
| Rust node <-> local Zig `super-node` | Localhost TCP (`--super-addr`) | `[u32 BE len][u8 tag][payload]` (`PEER_SEND`, `PEER_RECV`, `POLL_REQ`, `POLL_RES`, `OUT_SEND`, `WORKER_PIDS`) |
| `super-node` <-> `super-node` (mac2 local) | TCP | `[u32 BE len][from_len][from_id][cluster_frame]` |
| `super-node` <-> `super-node` (3× Pi Zero 2 W) | UART (`/dev/ttySC0`, `/dev/ttySC1`) | **COBS** + `0x00` delimiter (raw 8N1, up to 921600 baud) |
| `flight-bridge` <-> `super-node`s (Xt) | UDP (localhost or LAN/WiFi) | JSON (3× IMU fan-out, 3× `Control` streams voted 2-of-3 before moving flight surfaces) |
| `demo` <-> `super-node`s / `flight-bridge` | UDP (localhost or LAN/WiFi) | JSON (RF commands, Ft SQLite commands, Chaos switchboard, mirrored Xt messages & `sim_state`) |
| `flight-bridge` <-> X-Plane 12 | Localhost UDP (`127.0.0.1:49000`) | X-Plane native `RREF` (subscribe/datarefs) & `DREF` (yoke/throttle/override) |

---

## Directory Layout

```text
demo/
  SUMMARY.md              # This document
  sync-mac2.sh            # Syncs step.wasm + Rust & Zig binaries to mac2
  wasi/                   # WASI SDK fetch script (toolchain gitignored)
  autopilot/              # Pure C11 WASM autopilot (step.c -> target/step.wasm)
  cluster/                # Rust consensus engines (xt-node, ft-node) + autopilot.rs ABI/tests
  super/                  # Zig orchestration (demo director, super-node, minimal flight-bridge)
```

---

## 9-Fault Chaos Director

All faults are triggered by `demo` over UDP (`corrupt_imu` via `flight-bridge`, RF blackout in `demo`, and node/worker/link faults via each target `super-node`'s switchboard), so the exact same choreography runs locally on `mac2` and across remote Raspberry Pis:

1. **Corrupt IMU** — Injects a `+90°` roll spike on 1 Xt node for 4 s; rejected by triplex median voting.
2. **Cosmic Ray Bit-Flip** — `super-node` sends `SIGUSR1` to Xt follower's `apply` worker, flipping live WASM RAM and roll output; caught by MonsterXt sync hash and repaired.
3. **Local Worker Corruption** — `super-node` sends `SIGUSR1` to Xt follower's `procA`, flipping the last byte of its next reply frame to Gate (`LOCAL_DISAGREE` / `FRAME_CORRUPT`).
4. **Local Worker Crash** — `super-node` sends `SIGKILL` to Xt follower's `procB` OS process; supervisor tears down and recovers the node while the cluster flies on 2/3.
5. **Link Partition** — `super-node` drops all TX/RX peer frames (`cut_link`) on an Xt follower for 4 s, then restores it.
6. **Xt Follower Power-Pull** — `super-node` `SIGKILL`s an Xt follower and all its workers for 3 s, then restarts it for online repair.
7. **Xt Leader Power-Pull** — `super-node` `SIGKILL`s the active Xt leader; followers elect a new leader mid-flight.
8. **Ft Ground Control Node Kill** — `super-node` `SIGKILL`s an Ft follower for 4 s; SQLite continues committing on 2/3 quorum and repairs on rejoin.
9. **RF Blackout** — Drops the shared GCS <-> Aircraft radio link for 6 s; aircraft keeps flying autonomously on MonsterXt while Ft queues pending maneuvers until RF returns.

`super-node` also supports `freeze_worker` (`SIGSTOP`/`SIGCONT` for `LOCAL_TIMEOUT`) and `drop_rate` (probabilistic link loss) for targeted tests.

---

## Future Fault & Recovery Modes Backlog

Ideas to circle back to and wire into the Chaos Director / `super-node` switchboard:

1. **Leader-Only RF Failure (Radio Borrowing)** — Drop RF uplink packets to the active Xt leader while followers still hear the radio; prove the leader receives the valid CRC32 command relayed via a follower's `gate.sample()` and executes the maneuver with zero interruption.
2. **Corrupt RF / IMU Packet (Bad Checksum)** — Flip a byte in a broadcast RF command or an IMU sample; prove `step.c`'s deterministic CRC32 check rejects the corrupted frame under `SYNC` without affecting flight.
3. **Corrupt Actuator Output CRC32 (Output Wire Glitch)** — Have `super-node` flip a bit in one node's outgoing `Control` packet on the way to `flight-bridge`; prove `voter.zig` catches the bad `step.c` CRC32 and drops the corrupted vote immediately while the other 2 nodes fly the plane.
4. **Rogue Actuator Output Disagreement (Compromised Node/Gate)** — Have `super-node` rewrite one node's outgoing `Control` to a valid-CRC32 hard-left deflection (`roll = -1.0`) or spoofed future `seq`; prove `voter.zig` logs `ACTUATOR VOTE DISAGREEMENT`, refuses to move the yoke or advance `last_seq`, and applies the honest 2-of-3 majority output cleanly.
5. **Single-Channel Output Loss** — Silence one Xt node's output path to `flight-bridge` while keeping its cluster UART/TCP link alive; prove `flight-bridge` keeps flying smoothly on the remaining 2-of-3 output channels (removing the leader output path as a single point of failure).
6. **Worker Freeze (`LOCAL_TIMEOUT` / `APPLY_TIMEOUT`)** — Wire `super-node`'s existing `freeze_worker` (`SIGSTOP`/`SIGCONT`) into Chaos to demonstrate local watchdog recovery on hung workers.
7. **Noisy UART / Probabilistic Loss (`drop_rate`)** — Wire `super-node`'s existing `drop_rate` into Chaos to show MonsterXt surviving intermittent serial packet loss over COBS UART.

---

## Build & Run

```sh
# 1. Build WASM autopilot (once, or after editing step.c)
./demo/autopilot/build.sh

# 2. Build Rust cluster nodes (xt-node, ft-node)
(cd demo/cluster && cargo build --release --bins)

# 3. Build Zig orchestration (demo, super-node, flight-bridge)
(cd demo/super && zig build test && zig build -Doptimize=ReleaseSafe)

# Optional: cross-compile super-node for Raspberry Pi Zero 2 W (ARM64 Linux)
(cd demo/super && zig build -Dtarget=aarch64-linux-gnu -Doptimize=ReleaseSafe)

# 4. Sync binaries to mac2 (where X-Plane 12 runs)
./demo/sync-mac2.sh

# 5. Fly live F-14 airshow + 9-fault chaos on mac2
ssh mac2 "cd ~/dev/nitro/monsterxt && ./demo/super/zig-out/bin/demo --chaos"

# Headless cluster smoke test (no X-Plane needed)
./demo/super/zig-out/bin/demo --no-xplane --chaos --seconds 25

# Running with 3 remote Raspberry Pi Xt super-nodes
./demo/super/zig-out/bin/demo --external-xt 1=pi1:49101,2=pi2:49101,3=pi3:49101 --chaos
```

---

## Remaining Maneuver Abort Cases

With MonsterXt run survival across leader failover enabled, none of the 9 single-node Chaos faults abort an active maneuver by themselves. Remaining cases to keep in mind and polish so live viewers rarely see unexplained maneuver aborts:

1. **Flight-envelope guards in `step.c` (carry forward for polish):**
   - `PHASE_ENTRY` 6-second timeout (`step.c`) if airspeed has not yet reached `min_ias` (`260 kt` for rolls, `310 kt` for loops) or attitude has not stabilized wings-level. Tuning `demo` scheduling (e.g. requiring sufficient airspeed before dispatching a stunt) or relaxing entry pitch/speed thresholds will minimize these aborts.
   - Hard altitude box (`< 4,500 ft` or `> 18,000 ft`) and overspeed (`> 450 kt`) safety guards. Keeping maneuver sizing and recovery well inside the `[7,000, 12,000] ft` start box avoids tripping these during normal shows.
2. **Host-level simultaneous quorum loss (mostly mitigated by `800 ms` laptop `local_timeout`):**
   - A host CPU stall long enough to trip `local_timeout` on 2+ local Xt nodes at once restarts the quorum into a fresh run (`seq = 1`, resetting `step.wasm` to `ORBIT/IDLE`). Moving Xt to dedicated Raspberry Pi nodes eliminates shared-laptop CPU contention.
3. **`CORRUPT IMU` with sparse per-tick sample arrival (mostly mitigated by healthy node timing):**
   - If only 1–2 IMU samples arrive in a 33 ms tick while one node's IMU is corrupted (`+90°` roll spike), the median/average cannot outvote the bad sensor on that tick and can kick attitude during `PHASE_ENTRY`.

---

## Milestones

- **Milestone 1 (Done):** C11 WASM autopilot + X-Plane 12 UDP bridge + F-14 Tomcat aerobatics (`ORBIT`, `ROLL`, `BARREL`, `LOOP`).
- **Milestone 2 (Done):** Live 3-node MonsterXt (4-proc) + 3-node MonsterFt (5-proc SQLite) clusters wrapped in Zig `super-node`, `flight-bridge`, and `demo` launcher with COBS UART framing and 9-fault Chaos Director.
- **Milestone 3 (Next — Hardware):** Deploy `super-node` + `xt-node` onto 3× Raspberry Pi Zero 2 W with SC16IS752 dual-UART boards (`dtoverlay=sc16is752-spi1`), COBS UART mesh (`/dev/ttySC0`, `/dev/ttySC1`), and optional GPIO status LEDs.
- **Milestone 4 (Next — Stream HUD):** Add an HTTP + SSE/WebSocket server to `demo` serving a transparent, glassmorphic HTML/CSS HUD overlay for OBS Browser Source streaming to YouTube Live.
