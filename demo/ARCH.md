# MonsterXt + MonsterFt Demo Architecture

Internal architecture, transports, supervision, recovery, and build/run reference for the 24/7 F-14 **X-Plane 12** fault-tolerance demo.

---

## Architecture

### Two Clusters, Realistic Avionics Split

1. **Onboard Flight Control Computer — MonsterXt (3 nodes)**
   - Runs locally as 3 nodes over TCP (`mac2`) or distributed across **3x Raspberry Pi Zero 2 W** connected in a full 3-node UART mesh via **FT2232H** dual-channel USB-to-UART modules (`/dev/ttyUSB0`, `/dev/ttyUSB1`) running at **6,000,000 baud** (`6 Mbaud` via Linux `termios2`, raw 8N1 **COBS** framing with `0x00` packet delimiter, `256 KiB` max UART frame, and `ftdi_sio` udev tuning `latency_timer=1` + `event_char=256`, with no redundant wire CRC because MonsterXt already verifies an 8-byte XXH3 checksum on every frame).
   - Each `xt-node` runs **4 isolated OS processes** (`gate`, `procA`, `procB`, `apply`) via `monsterxt::supervisor::Supervisor` communicating over shared-memory IPC (`iceoryx2` on macOS, `shmem-ipc` on Linux).
   - Steps a deterministic C11 WASM flight control law (`demo/autopilot/target/step.wasm`) on a unified `RunClock`-aligned TDMA schedule (shared across local `mac2` and 3x Pi): `30 Hz` (`33 ms` period, `+12 ms` flight drain phase, `800 ms` `local_timeout` / `apply_timeout`, `450 ms` election / `600 ms` append, `3 s` startup timeout, `1,000/1,250` log retention, `rpc_max = 128` / `rpc_max_bytes = 32 KiB`, `repair.pages = 8`, `repair.timeout = 5 s`).
   - Enforces end-to-end IEEE CRC32 across all three boundaries:
     - **IMU in:** `flight-bridge` stamps IEEE CRC32 onto every IMU sample; `step.c` verifies CRC32 before triplex median voting under MonsterXt `SYNC`.
     - **RF commands in:** `ft-node` (`apply_sql`) seals an IEEE CRC32 onto each committed RF command in SQLite and `demo` broadcasts it; all 3 Xt nodes relay received RF commands via tagged `gate.sample()` (so the leader borrows a follower's radio if its own RF link is down), and `step.c` verifies CRC32 and selects winning commands deterministically under `SYNC`.
     - **Control outputs out:** `step.c` stamps IEEE CRC32 onto every `control_output`; `flight-bridge` (`voter.zig`) verifies CRC32, rejects retired runs, and requires **2-of-3** node agreement before moving flight surfaces.
   - `step.wasm` boots directly into F-14 `ORBIT` (`9,000 ft`, `350 kt`, `15°` bank), includes stall/overspeed guards, two-band altitude limits (`7,000–12,000 ft` start box, `4,500–24,000 ft` hard abort), an SF Bay soft geofence (`8–10.5 NM` homing blend + western coast rim), `LOOP -> DIVE` energy recovery, and body-rate aerobatics.

2. **Ground Control Station (GCS) — MonsterFt (3 nodes)**
   - Runs as 3 local nodes on `mac2` alongside X-Plane 12 (`1 s` `local_timeout`, `2 s` `apply_timeout`, `600 ms` election / `1,200 ms` append, `>= 5 s` startup timeout, `2,000/2,500` log retention, `1,024`-page / `30 s` DB2 scrub).
   - Each `ft-node` runs **5 isolated OS processes** (`gate`, `procA`, `procB`, `procC`, `apply`) via `monsterft::supervisor::Supervisor` managing replicated SQLite databases (`mission_state`, `black_box_log`, `fault_log`).
   - Commits every airshow maneuver (`mission_seq >= 1`, monotonic `min_mission_seq` floor across SQLite wipes) before RF uplink and logs `record_black_box` snapshots every `1.5 s`.

3. **Zig Orchestration Layer (`demo/super/`)**
   - **`super-node`** — One per cluster node (6 locally, or 3 on the Pis + 3 on `mac2`). Launches and supervises `xt-node` or `ft-node` over an inherited Unix socketpair (`--super-fd`) plus a per-child 1-way `LifelinePipe` (`--parent-fd`) with exclusive node `flock` serialization, stall-tolerant watchdogs (`5 s` `SuperLink` silence, `15 s` Xt / `45 s` Ft gate-closed, `2.2 s` EOF grace, `5 s` kill/pgroup drain timeouts), decoded Rust fatal exit codes (`70..74` -> `error.txt`), async in-place `20 MiB` `--log-file` rotation (with fast-exit if the tracked log file is moved/deleted), `1 s` director heartbeats, direct `fault` UDP forwarding, TCP/COBS-UART peer proxying, `500 ms` IMU caching + `POLL_REQ`/`POLL_RES`, and the per-node fault switchboard (including `wipe_sqlite` / `damage_sqlite` storage faults).
   - **`flight-bridge`** — Zero-child X-Plane 12 hardware adapter (`--addr 127.0.0.1:49000`, default `--xp-bind 0.0.0.0:49302` with ephemeral fallback if busy). Reads X-Plane `RREF` datarefs with `2 s` stall resubscription (and re-applies weather/daylight/physics-visual/Circle view after `>= 10 s` outages), fans out 3 IMU streams (`corrupt_imu` / `corrupt_imu_crc`), runs the authoritative 2-of-3 `voter.zig` actuator voter (`actuator_voted`), drives a `30 Hz` wings-level / pull-out emergency PD fail-safe (`500 ms` stale-control and post-unpause/post-crash grace), performs SF Bay `PREL` boot teleport and crash/water-impact recovery resets (holding actuator writes across the `300 ms` `PREL` settle window and preserving the `+1 s` post-`PREL` gear-retract / joystick-override timer across auto-paused crashes), maintains fuel/daylight wrap, and mirrors `sim_state` and Xt traffic to `demo`.
   - **`demo`** — Root show director (UDP director port `49300`, Ft port `49200`, bridge control port `49301`). Spawns `flight-bridge` and local `super-node`s with a shared `LifelinePipe`, runs active-loop hang watchdogs (`5 s` unpaused / `10 s` boot for `flight-bridge`, `6 s` heartbeat silence + `3.5 s` SIGTERM->SIGKILL escalation for `super-node`), gates respawns on node `flock` + bounded `2.5 s` pgroup drain (`SUPER_PGROUP_DRAIN_TIMEOUT`), tracks Raft leaders/runs/terms with retired-run and 5 s cleared-leader hearsay protection (and immediate leader clearing on node exit/hang/closed gate/Pi silence), triggers automated cluster recovery (`XT_BOOT_BLACKOUT` / `XT_BLACKOUT` -> staggered `XT_RECOVERY_RESTART`, `FT_BLACKOUT` -> staggered `FT_RECOVERY_RESTART` -> 3-node `FT_RECOVERY_WIPE` with deferred `ft_wipe_pending` delivery for restarting Ft nodes), records anomalies to `error.txt`, rotates `error.txt`/`--log-file` in place at `100 MiB`, runs the simulated RF bus, Ft airshow scheduler, 24-fault Chaos Director, `OutVoterDisplay` (`200 ms` display-only `3 -> 2` grace for HUD/log `OUT` over Wi-Fi with 0 ms drop on confirmed outliers/bad CRCs/blackouts and zero effect on 2-of-3 actuation) plus rate-limited (`5 s`) `udpSendTo` error logging with a macOS Local Network Privacy hint on `EHOSTUNREACH`, console telemetry line, and embedded OBS Browser Source HTTP/SSE HUD server (`hud.zig` + `hud.html` on port `49400`).

---

## Transport Map

| Hop | Transport | Framing / Protocol |
| --- | --- | --- |
| `xt-node` / `ft-node` internal workers (`gate`, `proc*`, `apply`) | Shared memory (`iceoryx2` / `shmem-ipc`) | Native MonsterXt / MonsterFt local RPC (zero proxy overhead) |
| Rust node <-> local Zig `super-node` | Unix socketpair (`--super-fd`) + `LifelinePipe` (`--parent-fd`) | `[u32 BE len][u8 tag][payload]` (`PEER_SEND`, `PEER_RECV`, `POLL_REQ`, `POLL_RES`, `OUT_SEND`, `FAULT_INJECT`, `PING`, `PONG`) |
| `super-node` <-> `super-node` (local `mac2`) | TCP | `[u32 BE len][from_len][from_id][cluster_frame]` |
| `super-node` <-> `super-node` (3x Pi Zero 2 W) | UART via FT2232H USB (`/dev/ttyUSB0`, `/dev/ttyUSB1`) | **COBS** + `0x00` delimiter (raw 8N1, `6,000,000` baud via `termios2`, `ftdi_sio` `latency_timer=1` & `event_char=256`, `256 KiB` max frame) |
| `flight-bridge` <-> `super-node`s (Xt) | UDP (`127.0.0.1:49100` locally, `0.0.0.0:49100` in `--external-xt` mode) | JSON (3x IMU fan-out, 3x `Control` streams voted 2-of-3 before moving flight surfaces) |
| `demo` <-> `super-node`s / `flight-bridge` | UDP (`49300` bound to `127.0.0.1` locally or `0.0.0.0` in `--external-xt` mode, plus `49200`, `49301`) | JSON (`command`, Ft SQLite commands, `actuator_voted`, `sim_state`, `super_hb`, `fault`, Chaos switchboard) |
| `flight-bridge` <-> X-Plane 12 | Localhost UDP (`127.0.0.1:49000`, local `--xp-bind 0.0.0.0:49302`) | X-Plane native `RREF` (datarefs), `DREF` (yoke/throttle/override), `PREL` (teleport/reset), `CMND` |
| `demo` <-> OBS Studio / browser | HTTP + SSE (`127.0.0.1:49400`) | Embedded `hud.html` + 10 Hz / event-driven JSON telemetry & log-ring snapshots |

---

## 24/7 Supervision, Self-Healing & Log Policy

- **Process-tree fencing:** `demo` holds a shared `LifelinePipe` to direct Zig children; each `super-node` and Rust parent holds a per-child `LifelinePipe` to its own children/workers, places children in dedicated process groups (`pgid=0`), delivers `SIGKILL` to `-pid` before reaping to eliminate PID-reuse hazards, and serializes node respawn with exclusive `flock` locks plus Linux `PR_SET_PDEATHSIG` backup.
- **Crash-safe in-place rotation:** `sys.rotateFileInPlace` clones/copies to `.1.tmp`, `fsync`s file + directory, atomically renames to `.1`, and truncates the original inode (`O_TRUNC`) while all inheriting processes write with `O_APPEND`.
- **Uniform fast-exit log policy:** Both `demo` (for `error.txt` and `--log-file`) and `super-node` (for `--log-file`) verify open fd inode identity via `sys.fdMatchesPath`. If a tracked log or error file is moved or deleted (or `error.txt` write fails), the process logs the fault/notice and exits cleanly instead of writing unboundedly to an unlinked inode or rotating a bystander file.
- **Detached launchers ([run-mac.sh](bin/run-mac.sh), [run-pi.sh](bin/run-pi.sh), shared [lib-mac.sh](bin/lib-mac.sh), [lib-pi.sh](bin/lib-pi.sh)):** Validate CLI options (`--check-args`) before stopping a live run, use a tagged SSH marker for remote PID launch confirmation, re-verify PIDs before `SIGKILL` escalation, run `remote_stop_previous` / `stop_all_pis` cleanup if remote launch fails, keep `caffeinate -dimsu -w` tied to `demo`, and pull logs via direct `rsync` on `--stop`. `run-pi.sh` launches `demo` on `mac2` via `Terminal.app` (`open -g -j -a Terminal`, `launch_mac_demo_terminal` in [lib-mac.sh](bin/lib-mac.sh)) so `demo`/`flight-bridge` keep macOS Local Network Privacy (TN3179) LAN UDP access after SSH exits (while `run-mac.sh` stays `nohup` on loopback), and `sync_pi_node` retries `rsync` up to 3 times over Wi-Fi.

---

## Directory Layout

```text
demo/
  README.md               # Demo overview and 24-fault Chaos Director catalog
  ARCH.md                 # Architecture, transports, supervision, and build/run reference
  REVIEW.md               # 5-area unattended 24/7 review guide
  bin/                    # Detached launchers (run-mac.sh, run-pi.sh) and shared helpers (lib-mac.sh, lib-pi.sh)
  wasi/                   # WASI SDK fetch script (toolchain gitignored)
  pi/                     # ARM64 cross-compile scripts and Pi image tooling
  autopilot/              # Pure C11 WASM autopilot (step.c -> target/step.wasm)
  cluster/                # Rust cluster engines (xt-node, ft-node, node_runtime, superlink) + tests
  super/                  # Zig orchestration (src/: demo, super-node, flight-bridge, voter, xplane, hud; test/: unit tests)
```

---

## Build & Run

```sh
# 1. Build WASM autopilot (once, or after editing step.c)
./demo/autopilot/build.sh

# 2. Test & build Rust cluster nodes (xt-node, ft-node)
(cd demo/cluster && cargo test && cargo build --release --bins)

# 3. Test & build Zig orchestration (demo, super-node, flight-bridge)
(cd demo/super && zig build test --summary all && zig build -Doptimize=ReleaseSafe)

# Optional: cross-compile ARM64 Pi artifacts (step.wasm, super-node, xt-node)
./demo/pi/build-arm64.sh

# 4. Build, sync, and launch live detached 24/7 F-14 airshow + chaos on mac2 (under caffeinate)
./demo/bin/run-mac.sh
./demo/bin/run-mac.sh --stop   # Stop detached demo cleanly and fetch log.txt* / error.txt*
./demo/bin/run-pi.sh           # Cross-compile/deploy Xt onto pi1/pi2/pi3 and launch Ft + demo on mac2
./demo/bin/run-pi.sh --stop    # Stop demo on mac2 + Pis cleanly and fetch log.txt*, error.txt*, pi*.log*

# Headless cluster smoke test (no X-Plane needed)
./demo/super/zig-out/bin/demo --no-xplane --chaos --seconds 25

# Running directly against 3 Raspberry Pi Xt super-nodes (IPv4:PORT)
./demo/super/zig-out/bin/demo --external-xt 1=<pi1-ip>:49101,2=<pi2-ip>:49101,3=<pi3-ip>:49101 --chaos
```

---

## Known Flight-Envelope & Scheduling Notes

1. **Flight-envelope guards in `step.c`:** `PHASE_ENTRY` aborts to `ORBIT` if stalling (`< 185 kt`) or inverted (`>= 60°`) and times out after `6 s` if `min_ias` (`260 kt` rolls, `280 kt` high-G turns, `310 kt` loops) or wings-level stabilization is not met; hard guards also abort outside `[4,500, 24,000] ft`, `> 520 kt`, or low-speed departure thresholds.
2. **Host-level simultaneous quorum loss:** Shared-laptop CPU stalls on an 8 GB macOS host running X-Plane + OBS + 6 local clusters can pause multiple local Xt nodes past `800 ms` `local_timeout`, restarting quorum into a fresh run (`ORBIT/IDLE`); moving Xt to dedicated Raspberry Pi hardware eliminates host CPU contention.
