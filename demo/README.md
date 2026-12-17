# MonsterFt/Xt Demo

MonsterFt and MonsterXt working together to 24/7 fly an F-14 using [X-Plane 12](https://www.x-plane.com/)
flight simulator. The simulation drives a number of F-14 stunts while also simulating
a large number of hardware faults ("chaos") and showing that control of the plane is
not lost. The Ft 3-node cluster runs Ground Control while the Xt 3-node cluster is
Autopilot. IMU sensor readings, actuator controls, and an RF link are all simulated
too. [![24/7 Live Demo](https://img.shields.io/badge/YouTube-24%2F7%20Live%20Demo-red?logo=youtube)](https://www.youtube.com/@americansmeagol/live)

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

## Hardware

3x [Raspi Zero 2W](https://www.raspberrypi.com/products/raspberry-pi-zero-2-w/) + 3x [FT2232H UART](https://www.digikey.com/en/products/detail/ftdi-future-technology-devices-international-ltd/FT2232H-MINI-MODULE/2027252) give 750 KB/s full duplex between every Xt cluster node. The Ft cluster nodes run on a Macbook Neo alongside the X-Plane 12 simulator.

![three raspberry pi zero 2w connected by uart](https://rhodey.org/assets/md-img/raspi3.jpg)

## Arch/System

3 `ft-node` and 3 `xt-node` are wrapped by 6 total `super-node`. The ft node leader commits airshow stunts and logs `record_black_box` snapshots every 1.5s. All ft nodes listen for `sync` events (cluster agreement) and forward stunts onto the RF uplink so that only 1 of 3 ft needs RF to succeed.

All xt nodes forward RF commands and IMU samples onto the leader and leader uses a TDMA-like schedule to collect RF and IMU buffers and append them to the cluster. All xt nodes run their C/WASM state machine over input buffers. Again the `sync` event is listened to for agreement, then control outputs go to `flight-bridge` which emulates 2 of 3 voting over actuator controls.

6 `super-node` basically wrap ft/xt nodes as child processes and middle-man all their cluster-wide comms and serve all RF and IMU reads so that the many different fault simulations can be stepped through. `flight-bridge` deals with X-Plane UDP API and `demo` is the parent/root that spawns everything and orchestrates the chaos schedule.

### Copyright
LOCK HOST, INC. 2026.
