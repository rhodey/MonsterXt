# MonsterXt Demo Review Guide

Use this guide for periodic, focused reviews of the unattended 24/7 demo (`demo/super/src/`, `demo/cluster/src/`, `demo/autopilot/`, `demo/run-mac2.sh`).

Review **one area at a time** from first principles against the current code rather than assuming prior fixes remain sufficient or complete.

## 1. Process Supervision, Zombies & Lifecycles
Focus on process spawning, parenting, signal handling, timeouts, watchdogs, reaping, shutdown ordering, restart loops, and IPC/link teardown across parent, supervisor, and worker processes.

## 2. Memory, Sockets & 24/7 Soak Leaks
Focus on resource growth over multi-week runs: heap/buffer retention, reference cycles, file descriptors, TCP/UDP/UART socket lifecycles, HTTP/SSE/HUD connections and browser DOM/EventSource behavior, IPC queues, and shared-memory or temp-directory hygiene.

## 3. Flight Control, Voter & Cluster Correctness
Focus on end-to-end control-loop soundness: telemetry ingestion and validation, numeric/angle edge cases, autopilot flight envelope and recovery behavior, voting/quorum/run-change semantics, pause/resume transitions, and Raft/cluster state tracking.

## 4. Self-Healing Auto-Recovery & `error.txt` Observability
Focus on how the system detects, survives, and recovers from hangs, blackouts, crashes, and external simulator faults without manual intervention, and whether anomalous events remain reliably visible in `error.txt` across restarts.

## 5. Detached 24/7 Launcher & Log Rotation
Focus on unattended remote launch, stop, and restart safety (`demo/run-mac2.sh`), PID/process targeting, signal/TTY detachment, argument handling, and bounded, crash-safe log rotation.
