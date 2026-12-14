# MonsterFt/Xt Demo

MonsterFt and MonsterXt working together to 24/7 fly an F-14 using [X-Plane 12](https://www.x-plane.com/)
flight simulator. The simulation drives a number of F-14 stunts while also simulating
a large number of hardware faults ("chaos") and showing that control of the plane is
not lost. The Ft 3-node cluster runs Ground Control while the Xt 3-node cluster is
Autopilot. IMU sensor readings, actuator controls, and an RF link are all simulated
too. [![24/7 Live Demo](https://img.shields.io/badge/YouTube-24%2F7%20Live%20Demo-red?logo=youtube)](https://www.youtube.com/@rhodeyorbits8103/live)

### Stunts

(`ORBIT`, `ROLL`, `BARREL`, `LOOP`, `TURN`, `DIVE`)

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

### MacBook Neo

X-Plane 12 + OBS Studio + Ft and Xt clusters are running on 1 MacBook Neo with
only 8GB RAM. The demo was written for the Xt cluster to run on 3x Raspi Zero
2w connected by UART/serial but the dual-channel UART boards I got in the mail
are maxed at 115200 baud. While waiting for new dual-channel UART boards all
remains on the Mac and the situation is the Mac is seeing some CPU stalls under
pressure.

### Copyright
LOCK HOST, INC. 2026.
