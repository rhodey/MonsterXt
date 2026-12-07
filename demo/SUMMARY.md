# MonsterXt + MonsterFt Flight Control Demo

A live, fault-tolerant avionics demo pairing **MonsterXt** (onboard flight control computer) and **MonsterFt** (ground control station) to fly an aircraft through aerobatic maneuvers in **X-Plane 12** while surviving live injected faults.

## Architecture

```text
+-----------------------------------------------------------------------+
| Laptop                                                                |
|                                                                       |
|  X-Plane 12 (UDP) <---> Sim Bridge <---> Radio Sim <---> MonsterFt    |
|                            |  ^              |          (3-node GCS,  |
|                            |  |              |           SQLite)      |
|                     3x IMU |  | 3x Actuator  | 1x RF (multi-drop)     |
|                            |  |              |                        |
|  Chaos Director -----------+--+--------------+                        |
|  OBS + Transparent HTML HUD (WebSocket) ---> YouTube Live ---> Web    |
+----------------------------+--+--------------+------------------------+
                             |  |              |  LAN / Wi-Fi
                             v  |              v  (sim sensors, actuators, RF)
                 +-----------+--+--------------+-----------+
                 |           |                 |           |
                 v           v                 v           |
            +--------+  +--------+        +--------+       |
            |  Pi 1  |  |  Pi 2  |        |  Pi 3  |       |
            | (Xt +  |==| (Xt +  |========| (Xt +  |       |
            |  WASM) |  |  WASM) |  UART  |  WASM) |       |
            +--------+  +--------+        +--------+       |
                 \_________________________________/       |
                            UART (full mesh)               |
```

### Split of Responsibilities

- **MonsterXt (3× Raspberry Pi Zero 2 W)** — *Onboard Flight Control Computer*
  - Runs the deterministic C99 WASM flight control loop in RAM at high frequency (50–100 Hz).
  - Votes on every step's WASM memory and control outputs; detects bit-flips and repairs nodes online in milliseconds.
- **MonsterFt (3 nodes on the laptop)** — *Ground Control Station (GCS)*
  - Holds durable SQLite state: aerobatic mission queue, active maneuver/waypoint, black-box telemetry ledger, and fault audit log.
  - Provides mission continuity across Xt leader failovers (when a fresh Xt run starts at `seq == 1`, the new Xt leader re-syncs the active maneuver from Ft).

## Hardware & Communications

- **Inter-Pi Consensus (`send`):** Full-mesh point-to-point framed UART between all 3 Pis (`Pi 1 ↔ Pi 2`, `Pi 2 ↔ Pi 3`, `Pi 3 ↔ Pi 1`), so any 2 surviving Pis stay directly connected if the 3rd fails.
  - Hardware: 3× Raspberry Pi Zero 2 W (Bluetooth disabled) + 1× **SC16IS752 dual-UART SPI breakout** per Pi (`dtoverlay=sc16is752-spi1`, giving `/dev/ttySC0` and `/dev/ttySC1`), plus a 4th Pi/SC16IS752 kept as a spare.
- **Simulated Sensors (X-Plane → 3 Pis, over LAN/Wi-Fi):**
  - The Sim Bridge reads aircraft state from X-Plane 12 UDP (attitude, angular rates, airspeed, altitude, AoA, G-load) and sends an independent sensor stream to each Pi to model 3 separate onboard IMUs.
  - Each Pi timestamps incoming readings via `gate.sample()` (using Xt's synchronized run clock); the Xt leader drains `gate.samples()` and feeds all 3 readings into WASM, where a **triplex median voter** rejects any single corrupt IMU.
- **Simulated Actuators (3 Pis → X-Plane, over LAN/Wi-Fi):**
  - Each Pi sends its committed control output (`aileron`, `elevator`, `rudder`, `throttle`) back to the Sim Bridge.
  - The Sim Bridge applies the agreed control command to X-Plane 12 UDP and forwards any diverged Pi's rejected command to the HUD so viewers can see the bad deflection that was outvoted.
- **Simulated Radio Link (Ft ↔ Xt, over LAN/Wi-Fi):**
  - Modeled as a single onboard RF transceiver wired into a **multi-drop bus** fanning out to all 3 Pis (standard avionics bus pattern so radio wiring has no single-Pi bottleneck).
  - **Uplink (Ft → Xt):** Ft commits maneuver commands `(mission_seq, maneuver, params)` to SQLite; the Radio Sim applies realistic latency/loss (or RF blackout) and broadcasts to all 3 Pis. The Xt leader ingests commands via `gate.append()`, deduplicated in WASM by monotonic `mission_seq`.
  - **Downlink (Xt → Ft):** Periodic telemetry, maneuver completions, and fault recovery events travel back through the Radio Sim to Ft for durable SQLite logging.

## Aircraft & WASM Flight Control Law

- **Aircraft progression:**
  1. Start with the **Cessna 172** to prove the X-Plane UDP loop and PID stabilization end to end.
  2. Switch to X-Plane 12's **F-14 Tomcat** for the public showcase (aerobatics over scenic terrain/water).
- **WASM implementation:**
  - Start with a clean, self-contained **DIY C99** flight control law compiled with WASI SDK 34.0 — small, readable, deterministic IEEE-754 math, and tiny WASM linear memory (a few KiB) for fast online RAM repair.
  - Structure: triplex IMU median voter → inner-loop rate/attitude PIDs → aerobatic maneuver state machine (`ORBIT`, `AILERON_ROLL`, `BARREL_ROLL`, `LOOP`, `IMMELMANN`).
  - Later, optionally pull in a small well-known embedded C stabilization/filter block (e.g., Paparazzi UAV or bare-metal C PID/AHRS) to illustrate wrapping existing flight C code.

## Automated Fault Injection (Chaos Director)

Because the demo runs one live aircraft instance with read-only viewers, an automated **Chaos Director** cycles through aerobatic maneuvers and injects randomized faults every ~15–20 seconds:

1. **Cosmic Ray Bit-Flip (WASM RAM corruption):** Flip a bit in 1 Pi's WASM linear memory mid-maneuver; show the RAM hash mismatch, the rejected control command, quorum flight continuation, and millisecond online repair.
2. **Follower Pi Crash / Power Cycle:** Kill and restart a follower Pi mid-maneuver; show seamless 2/3 flight and automatic online repair on reboot.
3. **Xt Leader Kill:** Kill the active Xt leader; show fast leader election and active maneuver resync from Ft Ground Control.
4. **Corrupt / Stuck IMU Sensor:** Inject wild attitude/rate spikes into 1 Pi's sensor stream; show triplex median voting ignoring the bad sensor.
5. **Inter-Pi UART Fault:** Drop frames on one UART link and recover.
6. **Ft Ground Control Node Crash & RF Blackout:** Kill 1 of 3 Ft nodes (SQLite online repair without losing mission history) or jam the RF link for 10 seconds while Xt finishes its maneuver and holds orbit autonomously.

## Livestream & HUD Overlay

- **Compositing:** OBS captures full-screen X-Plane 12 and layers a transparent 1920×1080 HTML/CSS/SVG **Browser Source** HUD over it (fed by a local WebSocket from the Sim Bridge), plus an optional corner PiP webcam aimed at the 3 Pis and their status LEDs.
- **HUD elements:** Floating translucent corner cards (SpaceX/fighter-HUD style, leaving 80%+ of the viewport clear):
  - 3-Pi UART triangle status (leader crown, RAM hash, loop latency, node health).
  - MonsterFt 3-node GCS status, RF link indicator, and active/queued maneuvers.
  - Animated Chaos Director fault alert banner (fault type, detection time, repair time).
  - Control-surface visualizer comparing agreed stick command vs. any diverged Pi's rejected command.
- **Delivery:** OBS streams the frame-locked 1080p60 feed to YouTube Live, embedded directly on the website.

## Milestones

1. **Milestone 1 — Laptop POC (X-Plane 12 + WASM Autopilot):**
   - Build the X-Plane 12 UDP bridge and pure-C99 WASM autopilot.
   - Fly the Cessna 172 in stable cruise/orbit, then move to the F-14 Tomcat performing orbits, aileron rolls, barrel rolls, and loops.
2. **Milestone 2 — Local 3-Node Xt + 3-Node Ft:**
   - Wire the WASM autopilot into a local 3-node Rust MonsterXt cluster and 3-node MonsterFt Ground Control cluster with the Radio Sim.
   - Verify `gate.sample()`/`gate.samples()` triplex IMU voting, maneuver uplinks, leader-failover mission resync, and all Chaos Director fault modes.
3. **Milestone 3 — 3× Raspberry Pi Zero 2 W over UART:**
   - Deploy MonsterXt onto the 3 Pis using framed UART `send` over the SC16IS752 dual-UART boards and add physical status LEDs.
   - Verify live UART fault injection, bit-flip repair, and node power-cycle recovery on real hardware.
4. **Milestone 4 — OBS HUD, Chaos Loop & Livestream:**
   - Build the transparent HTML/CSS/SVG HUD overlay, automated aerobatic + fault showcase loop, and YouTube Live embed.
