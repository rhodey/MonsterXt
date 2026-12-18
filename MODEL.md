# MonsterXt Reliability & Fault-Tolerance Analysis

> **5-Node & 3-Node Rust Verdict (64 MiB WASM RAM, Library Defaults, Hardened User Contract with `1 s` Internal Pump, 2-Physical-Core CPU Pinning):**
> - **5-Node ECC Linux Cluster (Primary $10^{-11}$ Target):** Exceeds the **`1 in 100 Billion` ($10^{-11}$) target** across **both** per-server-year and per-cluster-year metrics for **Silent Data Corruption (Safety)** (`< 1e-15` / srv-yr) and **Unrecoverable Quorum Loss / Run Reset (Availability)** — reaching **`7.79e-20` (1 in 12.8Qi srv-yr)** active on 1 Gbps LAN, **`5.73e-17`–`1.23e-19` (1 in 17.4Q–8.2Qi srv-yr)** idle with `1 s` pump, and **`4.95e-13` (1 in 2.0T srv-yr / 1 in 404B cluster-yr)** even under persistent single-core CPU defects requiring a **24-hour** hardware replacement. On **non-ECC** 4 MiB Raspberry Pi Zero 2 W hardware (wired 100 Mbps Ethernet), 5-node still achieves **`1 in 8.6Q–526Q` srv-yr** at sea level and **`1 in 8.7T–553T` srv-yr** at 10,000 ft UAV altitude.
> - **3-Node ECC Linux Cluster (Compact / Edge Deployment):** Achieves the same **`< 1e-15` / srv-yr** Safety floor. For Availability against transient soft errors (DRAM / cosmic radiation), 3-node lands at **`1.48e-11` (1 in 67.4B srv-yr / 1 in 22.5B cluster-yr)** on 1 Gbps LAN, **`9.17e-12` (1 in 109B srv-yr / 1 in 36.4B cluster-yr)** on 10 Gbps LAN, and **`2.06e-11` (1 in 48.4B srv-yr)** during steady-state idle with `1 s` pump (`3.30e-10` / `1 in 3.0B` during the 4–10 min post-burst transient). Under persistent single-core CPU defects, 3-node stays online on the 2 surviving hosts and achieves **`4.32e-10` (1 in 2.3B srv-yr)** with 10-minute automated host replacement (`2.52e-09` / `1 in 396M` at 1-hour swap).
> - **Without 2-physical-core CPU pinning** (i.e., if `procA` and `procB` can be scheduled onto the same defective "mercurial" physical CPU core), silent deterministic single-core CPU faults limit a server to roughly $\sim 10^{-5}\text{–}10^{-6}$ / server-year under Full Hardware regardless of cluster size.

---

## 1. Headline Quantitative Summary (64 MiB WASM RAM, Library Defaults, Rust Runtime, Hardened User Contract, 2-Core Pinning)

Library defaults (`keep = 1_000 / 1_500`, `repair.pages = 256` = 1 MiB/chunk, `repair.timeout = 10_000` ms, `election_timeout = 200` ms, `append_timeout = 500` ms; 1 Gbps LAN $T_{\text{vuln}} \approx 1.75\text{ s}$ including restart, Cranelift compile, transfer, install, and catch-up; 10 Gbps LAN $T_{\text{vuln}} \approx 0.90\text{ s}$) with the **Hardened User Contract** (including the recommended **`1 s` internal pump** when no application traffic is flowing):

> **Unit convention (`server-year` vs. `cluster-year`):** A standalone server delivers 1 logical state machine (`1e-2` / server-year), whereas an $N$-node cluster consumes $N$ servers to deliver 1 logical state machine. Every table reports **per server-year (`srv-yr`)** — the fault rate normalized per physical machine — alongside **per cluster-year (`clus-yr` $= N \times \text{srv-yr}$)**, the actual event rate experienced by the cluster as a single system.

| Metric (64 MiB WASM RAM, defaults, Full HW) | **5-Node Cluster (Primary)** *(srv-yr / clus-yr)* | **3-Node Cluster** *(srv-yr / clus-yr)* | Reference Target |
| :--- | :--- | :--- | :--- |
| **Silent Data Corruption (SDC — Safety)** | **`< 1e-15`** / `< 5e-15` *(> 1 in 1Q srv-yr)* | **`< 1e-15`** / `< 3e-15` *(> 1 in 1Q srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Active 100 Hz, 1 Gbps LAN** *(transient HW)* | **`7.79e-20`** / `3.89e-19` *(1 in 12.8Qi srv-yr)* | **`1.48e-11`** / `4.45e-11` *(1 in 67.4B srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Active 100 Hz, 10 Gbps LAN** *(transient HW)* | **`3.04e-20`** / `1.52e-19` *(1 in 32.9Qi srv-yr)* | **`9.17e-12`** / `2.75e-11` *(1 in 109B srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Active 100 Hz + Persistent CPU Core (`10 min` swap)** | **`2.53e-17`** / `1.26e-16` *(1 in 39.5Q srv-yr)* | **`4.32e-10`** / `1.30e-09` *(1 in 2.3B srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Active 100 Hz + Persistent CPU Core (`24 hr` swap)** | **`4.95e-13`** / `2.47e-12` *(1 in 2.0T srv-yr)* | `6.02e-08` / `1.81e-07` *(1 in 16.6M srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Steady-State Idle + `1 s` Pump** *(shrunk DB1)* | **`1.23e-19`** / `6.13e-19` *(1 in 8.2Qi srv-yr)* | **`2.06e-11`** / `6.19e-11` *(1 in 48.4B srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Post-Burst Idle + `1 s` Pump** *(full `15.3 MiB` DB1)* | **`5.73e-17`** / `2.87e-16` *(1 in 17.4Q srv-yr)* | **`3.30e-10`** / `9.90e-10` *(1 in 3.0B srv-yr)* | `1.0e-11` *(1 in 100B)* |

*(See §3.3 for **256 MiB** server, persistent-CPU `MTTR_HW` sensitivity, and **4 MiB non-ECC Raspberry Pi Zero 2 W** over wired 100 Mbps Ethernet, and §3.4 for pump sensitivity across `1 s`, `2 s`, `10 s`, `60 s`, and no pump.)*

**Structural takeaway on 5-node vs. 3-node:**
- **Safety (SDC):** Both **5-node** and **3-node** clusters exceed $10^{-11}$ / server-year by $> 4$ orders of magnitude under independent hardware faults + 2-physical-core pinning (`XT_CHK_FRAME = 8` bytes yields a single-fault false-negative escape rate of $\sim 1.1\times 10^{-2} \times 2^{-64} \approx 6.0\times 10^{-22}$ / server-year; `XT_CHK_CMD = 16` bytes is 128-bit).
- **Availability / Run Reset (`REPAIR_NO_QUORUM` → fresh `run`):**
  - A **5-node cluster ($f = 2$)** scales as $12\lambda^3 T_{\text{repair}}^2$ per server-year ($60\lambda^3 T_{\text{repair}}^2$ per cluster-year) during serial single-donor repair and $6\lambda^3 T_{\text{dwell}}^2$ (or $8\lambda^3 (T_{\text{pump}}/2)^2$ under synchronized periodic pump ticks) during parallel latent dwell. Because 4 healthy nodes remain after any single failure, 5-node absorbs both transient soft errors and hours-long persistent hardware replacements while staying orders of magnitude better than $10^{-11}$.
  - A **3-node cluster ($f = 1$)** scales as $2\lambda^2 T_{\text{vuln}}$ per server-year ($6\lambda^2 T_{\text{vuln}}$ per cluster-year). Because MonsterXt has zero disk rot, hashes 100% of WASM RAM on every batch, keeps compact in-memory `DB1`, and finishes full online repairs in `~0.9–1.8 s`, 3-node transient-fault availability is **~10,000× stronger than disk-backed MonsterFt** — landing in the **tens of billions of server-years** on active 64 MiB loops and steady-state `1 s` idle. When a persistent single-core CPU defect takes 1 node offline, the 2 surviving nodes keep the cluster online, and availability during the replacement window is governed by host replacement `MTTR_HW` (`1 in 2.3B` srv-yr at 10-min automated swap).

---

## 2. Hardened User Contract & Fault Boundaries

Achieving these reliability numbers assumes high-assurance callers enforce simple application-level protections that the library intentionally leaves to the application:

1. **Authenticated Command Inputs, Idempotency, & Sensor Samples:** Every command payload carries an application-level checksum (e.g., CRC32C / XXH3 / BLAKE3) and, for high-assurance idempotency, a caller-generated `requestId`. Your WASM `step()` verifies the checksum and deduplicates retried `requestId`s (closing duplicate `fwd_cmd` or client-timeout retries; [doc/MONSTER.md](doc/MONSTER.md)) before mutating linear memory.
   - *Closes:* `Gate` ingress payload corruption (`Client → Gate → wire.encodeFrame`) — otherwise a Size-1 SDC cut-set where both Procs and all cluster nodes unanimously commit corrupted input bytes.
   - *Sensor pipeline (`sample()` / `samples()` / `now()`):* `GatePeer` messages run directly in `Gate` outside `procA`/`procB` DMR (protected on the wire by `XT_CHK_FRAME`, not dual-Proc; [doc/CLOCK.md](doc/CLOCK.md)). Checksum sensor payloads **including the originating sensor/node ID** at the source before calling `sample()`, and apply timestamp outlier/sanity bounds inside WASM `step()` after `append()` (closing single-process `Gate` payload, timestamp, and `from`-attribution corruption; `RunClock::now()` also fail-stops `Gate` on monotonic/upper-bit SEU corruption).
2. **Authenticated Command Outputs (`requestId` / `cmdSeq` Binding):** `step()` embeds an application-level checksum covering the output bytes **and `(requestId, cmdSeq)`**; callers of `append()` / `appendBatch()` verify it before trusting the result.
   - *Closes:* `Gate` egress payload corruption and `client_id` misrouting (`Gate → Client`) where no library verifier exists past `Gate`.
3. **Internal Cluster Integrity Pump (Recommended: `1 s` pump when idle):**
   - MonsterXt hashes 100% of WASM linear memory on every command batch (`Apply::execute_inner`) and has **no separate background scrubber**.
   - While a control loop or workload is active (e.g., 10–100+ Hz), every batch automatically verifies all WASM RAM and continuously rotates `DB1` across the quorum.
   - During quiet/idle intervals, run an internal **pump**: **any node in the cluster** — the leader locally, or any follower forwarding through `gate.append(...)` — appends a lightweight no-op command on a timer whenever no real commands have executed for **`1 s`**. Nodes decide to do this themselves without an external link needing to drive the pump.
   - See §3.4 for the full sensitivity comparison across `1 s`, `2 s`, `10 s`, `60 s`, and no pump.
4. **Deterministic WASM Reactor Hygiene:**
   - Keep all mutable state inside **exported linear memory**.
   - Size linear memory statically at compile/init time (post-init `memory.grow` is unsupported across repair swap).
   - Use import-free reactors and return encoded error bytes for business errors rather than trapping (traps have no rollback and restart the member).
   - Keep `quorum` configuration identical across all nodes.

### End-to-End Checksum & Fault-Boundary Map

```mermaid
flowchart LR
    Client["Client / Sensors / Internal Pump\n(Input & Output CRC + requestId + Sensor ID)"]
    Gate["Gate (Single Process)\nOrders inputs, verifies ProcA vs ProcB\n(XT_CHK_FRAME = 8 B XXH3),\nforwards raw Apply frames unmodified,\nGatePeer RunClock (SEU-checked) & sample buffer"]
    PA["ProcA (Core 0, :memory: DB1a)\nEmits Payload"]
    PB["ProcB (Core 1, :memory: DB1b)\nEmits XXH3[0..7]"]
    Apply["Apply (Single Process, WASM)\nChecks Input CRC, runs step(),\nhashes 100% WASM RAM (XXH3-128)\n+ moduleHash + outcomes (XT_CHK_CMD = 16 B)"]
    Peers["Remote Cluster Nodes\n8-byte checksummed TCP header,\nverify XXH3 frame checksum,\nquorum SYNC + syncAgrees self-check"]

    Client -- "App-checksummed CMD / sample / 1s pump\n(Closes Gate ingress)" --> Gate
    Gate -- "encodeFrame (per-child IPC)" --> PA & PB
    PA & PB -- "Payload + XXH3[0..7]" --> Gate
    Gate -- "framePayload(A, B)" --> Peers
    Gate -- "framePayload(A, B)" --> Apply
    Apply -- "Raw verified frame\n(Procs verify XXH3 + outcomes\nvs digest_cmd via ramHash)" --> Gate
    Gate -- "Verified by consumer\noutput CRC + requestId" --> Client
```

---

## 3. Quantitative Reliability Model

### 3.1 Fault Profiles & Parameters
We evaluate ECC Linux servers using the same explicit baseline rates and latent/immediate split as MonsterFt, with disk rot set to zero (RAM-only):
- **DRAM-Only Baseline (ECC Linux Server):** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, matching [DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)), explicitly split into **90% latent** (allocated proportionally across `WASM RAM` and `2× DB1` — no zero-dwell dilution from `Gate`'s sample buffer) and **10% immediate** (instant kernel/MCE/hot-metadata crash entering repair immediately).
- **Full-Hardware Profile (ECC Linux Server):** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ / server-year (1 in 1,000 server-years, mercurial-core field rate) as **100% immediate active execution faults** (never given idle `DB1` dwell), giving $\lambda_{\text{Full}} = 1.1 \times 10^{-2}$ / server-year. Because a real mercurial CPU core is a **persistent** physical defect on a pinned core, §3.3 evaluates **both** transient soft-error recovery ($T_{\text{vuln}}$) and persistent hardware-replacement `MTTR_HW` (`10 min` to `24 hr`).
- **Non-ECC Edge Profile (Raspberry Pi Zero 2 W):** Uses realistic **non-ECC** LPDDR2 soft-error rates (`0.05/yr` for 4 MiB WASM only to `0.20/yr` across 64 MiB active OS+runtime RSS at sea level; `0.50–2.0/yr` at 10,000 ft UAV altitude) over **wired 100 Mbps Ethernet** (not WiFi).

### 3.2 CPU Hashing Cost, Peak RAM (`4× DB1`), and End-to-End Vulnerability Window $T_{\text{vuln}}$
Every command batch computes `XXH3-128` over the full WASM linear memory (`~15 GiB/s` on modern server CPUs, `~1.2 GiB/s` on Raspberry Pi Zero 2 W). During online repair:
- **Donor peak RAM:** `Apply` pins a frozen WASM copy (`2×` WASM RAM) and each `Proc` directly serializes its `:memory:` DB1 into an immutable flat snapshot without retaining an intermediate backup SQLite handle (`2×` DB1 per `Proc` = **`4×` DB1** across `procA` + `procB`).
- **Cooperative donor hashing:** While a repair snapshot is pinned in `Apply`, `execute_inner` streams `XXH3-128` in `4 MiB` chunks and yields cooperatively so `RepairRamRead` requests complete with `< 0.3 ms` queueing delay (zero overhead when no repair is active).
- **Sequential chunk transfer & end-to-end $T_{\text{vuln}}$:** `Target` transfers `DB1` then WASM RAM one chunk of `repair.pages × 4 KiB` per round-trip (`8×` local IPC hops across `64 KiB` `shmem` rings per RAM chunk). $T_{\text{vuln}}$ below includes **all** real recovery phases: `Supervisor` kill/reap + `restart_delay = 25 ms` + 3 child spawns + Cranelift WASM compilation + initial `memory_hash()` + TCP reconnect + heartbeat wait + `repair_begin` commit/pin/vote + sequential `DB1` & RAM transfer + `ProtocolStore::install` (deserialize + re-serialize hash check) + `Apply` swap + post-install log catch-up.

| WASM RAM Tier & Config | Per-Batch Hash Time (Max Hz @ 50% 1c) | `1× DB1` Avg (`keep`) | Steady / Donor Peak RAM | Single Chunk RTT *(vs. `rpc_timeout`)* | Est. End-to-End $T_{\text{vuln}}$ |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **64 MiB — Library Defaults, 1 Gbps LAN** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 10 s`, 100 Hz @ 10 KiB/entry)* | `4.2 ms` (`~120 Hz` server) | `~15.3 MiB` *(`16` chunks avg)* | `~111 MiB` / **`~217 MiB`** | `~13.0 ms` *(vs. 60 ms)* | **`1.75 s`** *(transfer + restart `1.45 s` + catch-up)* |
| **64 MiB — Library Defaults, 10 Gbps LAN** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 10 s`, 100 Hz)* | `4.2 ms` (`~120 Hz` server) | `~15.3 MiB` *(`16` chunks avg)* | `~111 MiB` / **`~217 MiB`** | `~5.0 ms` *(vs. 60 ms)* | **`0.90 s`** |
| **256 MiB — Large Server, 1 Gbps / 10 Gbps LAN** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 15 s`, `election_timeout = 250 ms`, 30 Hz)* | `16.7 ms` (`~30 Hz` server) | `~15.3 MiB` *(`16` chunks avg)* | `~303 MiB` / **`~601 MiB`** | `~13.0 ms` / `~5.0 ms` *(vs. 75 ms)* | **`4.20 s`** *(1 Gbps)* / **`1.60 s`** *(10 Gbps)* |
| **4 MiB — Pi Zero 2 W, Wired 100 Mbps Ethernet** *(`keep = 500 / 1_000`, `pages = 64` = 256 KiB, `timeout = 10 s`, 100 Hz @ 250 B/entry)* | `3.3 ms` (`~150 Hz` Pi) | `~0.23 MiB` *(`1` chunk)* | `~8.5 MiB` / **`~13.2 MiB`** | `~28 ms` *(vs. 60 ms)* | **`1.00 s`** |

*Why `keep = 1_000 / 1_500` and `repair.pages = 256` are the 64 MiB defaults:* Because `prune()` continues running while a donor copies RAM (`DonorPhase::Copy`), `keep.target` must satisfy `keep.target >= entry_rate × T_repair` with headroom so the target can catch up without triggering `Code::ReplForgot` → `REPAIR_NO_REPL`. At `100` batches/s (`200` entries/s), `keep.target = 1_000` provides a **`5.0 s`** catch-up window (`~3.5×` typical repair time; `50 s` at `10 Hz`), while `repair.pages = 256` (`1 MiB`/chunk) halves sequential chunk count (`128 → 64` RAM chunks) at `~13 ms` per RPC on 1 Gbps LAN (`4.6×` below `rpc_timeout = 60 ms`). For workloads running above `200` entries/s or requiring catch-up across the full `10 s` `repair.timeout`, raise `keep.target` proportionally (e.g., `keep = 2_000 / 2_500` gives `10.0 s` at `200` entries/s).

### 3.3 Exact Two-Class CTMC Unrecoverable Quorum Loss (`REPAIR_NO_QUORUM` / Run Reset)

Solved with exact rational CTMCs separating **WASM RAM** (verified every batch or pump tick), **cold retained `DB1`** (rotated in $T_{\text{rotate}} = N_{\text{avg}} / \text{entry\_rate}$ with $N_{\text{avg}} = 1{,}250$ under `keep = 1_000 / 1_500`, modeled conservatively as `d → repair` on `PRAGMA auto_vacuum = FULL` / metadata detection with the exact 50% leader-donation impact factor on $N=3$ since only the leader runs `RepairDb1::pin()`), and **immediate active faults** (10% DRAM + 100% CPU-SDC):

#### A. ECC Linux Servers — Transient Hardware Faults (`T_vuln` Software Repair)

| Scenario (Rust Runtime, Hardened Contract, 2-Core Pinning) | $T_{\text{vuln}}$ | **5-Node Full HW** *(srv-yr / clus-yr)* | **3-Node DRAM-Only** *(srv-yr)* | **3-Node Full HW** *(srv-yr / clus-yr)* |
| :--- | ---: | :--- | :--- | :--- |
| **64 MiB Defaults — Active 100 Hz (1 Gbps LAN)** | `1.75 s` | **`7.79e-20`** / `3.89e-19` *(1 in 12.8Qi)* | `1.24e-11` *(1 in 80.8B)* | **`1.48e-11`** / `4.45e-11` *(1 in 67.4B)* |
| **64 MiB Defaults — Active 100 Hz (10 Gbps LAN)** | `0.90 s` | **`3.04e-20`** / `1.52e-19` *(1 in 32.9Qi)* | `7.77e-12` *(1 in 129B)* | **`9.17e-12`** / `2.75e-11` *(1 in 109B)* |
| **64 MiB Defaults — Steady-State Idle + `1 s` Pump** *(shrunk `0.25 MiB` DB1)* | `1.30 s` | **`1.23e-19`** / `6.13e-19` *(1 in 8.2Qi)* | `1.79e-11` *(1 in 55.7B)* | **`2.06e-11`** / `6.19e-11` *(1 in 48.4B)* |
| **64 MiB Defaults — Post-Burst Idle + `1 s` Pump** *(full `15.3 MiB` DB1)* | `1.75 s` | **`5.73e-17`** / `2.87e-16` *(1 in 17.4Q)* | `2.99e-10` *(1 in 3.3B)* | **`3.30e-10`** / `9.90e-10` *(1 in 3.0B)* |
| **256 MiB Server — Active 30 Hz (1 Gbps LAN)** | `4.20 s` | **`3.52e-19`** / `1.76e-18` *(1 in 2.8Qi)* | `2.86e-11` *(1 in 35.0B)* | **`3.44e-11`** / `1.03e-10` *(1 in 29.1B)* |
| **256 MiB Server — Active 30 Hz (10 Gbps LAN)** | `1.60 s` | **`7.14e-20`** / `3.57e-19` *(1 in 14.0Qi)* | `1.29e-11` *(1 in 77.5B)* | **`1.53e-11`** / `4.59e-11` *(1 in 65.3B)* |
| **256 MiB Server — Steady-State / Post-Burst Idle + `1 s` Pump** | `4.20 s` | **`2.93e-19`** / **`8.24e-18`** *(srv-yr)* | `2.86e-11` / `1.23e-10` | **`3.42e-11`** / **`1.38e-10`** *(srv-yr)* |

#### B. ECC Linux Servers — Persistent Mercurial CPU-Core Defects (`MTTR_HW` Host Replacement)
Because `procA` and `procB` are pinned to fixed physical cores (§5), a persistent single-core hardware defect (`1.0e-3` / srv-yr) keeps that node down until the host is replaced (`MTTR_HW`). The remaining `N - 1` healthy nodes keep the cluster online (`2` survivors on 3-node, `4` survivors on 5-node):

| Hardware Replacement `MTTR_HW` *(64 MiB Active 100 Hz, 1 Gbps)* | **5-Node Full HW** *(srv-yr / clus-yr)* | **3-Node Full HW** *(srv-yr / clus-yr)* |
| :--- | :--- | :--- |
| **`10 min`** *(automated cloud host replacement)* | **`2.53e-17`** / `1.26e-16` *(1 in 39.5Q srv-yr)* | **`4.32e-10`** / `1.30e-09` *(1 in 2.3B srv-yr)* |
| **`1 hour`** *(automated / operator swap)* | **`8.67e-16`** / `4.34e-15` *(1 in 1.2Q srv-yr)* | `2.52e-09` / `7.57e-09` *(1 in 396M srv-yr)* |
| **`4 hours`** *(datacenter replacement)* | **`1.38e-14`** / `6.89e-14` *(1 in 72.6T srv-yr)* | `1.01e-08` / `3.02e-08` *(1 in 100M srv-yr)* |
| **`24 hours`** *(next-day replacement)* | **`4.95e-13`** / `2.47e-12` *(1 in 2.0T srv-yr / 1 in 404B clus-yr)* | `6.02e-08` / `1.81e-07` *(1 in 16.6M srv-yr)* |

#### C. 4 MiB Raspberry Pi Zero 2 W — Non-ECC DRAM Over Wired 100 Mbps Ethernet (`pages = 64`, `keep = 500 / 1_000`, $T_{\text{vuln}} = 1.00\text{ s}$)
Raspberry Pi Zero 2 W uses **non-ECC** 512 MiB LPDDR2 DRAM (so datacenter ECC DIMM rates do not apply). Over wired 100 Mbps Ethernet (`~0.5 ms` RTT, `256 KiB` chunks at `~28 ms` RTT — cleanly below `60 ms` `rpc_timeout`):

| Pi Zero 2 W Non-ECC Profile *(Active 100 Hz, Wired 100 Mbps)* | **5-Node Full HW** *(srv-yr / clus-yr)* | **3-Node Full HW** *(srv-yr / clus-yr)* |
| :--- | :--- | :--- |
| **Sea-Level, 4 MiB WASM Only** *($\lambda_{\text{DRAM}} = 0.05/\text{yr}$)* | **`1.90e-18`** / `9.51e-18` *(1 in 526Q srv-yr)* | `1.72e-10` / `5.16e-10` *(1 in 5.8B srv-yr)* |
| **Sea-Level, 64 MiB Active OS + Runtime RSS** *($\lambda_{\text{DRAM}} = 0.20/\text{yr}$)* | **`1.17e-16`** / `5.84e-16` *(1 in 8.6Q srv-yr)* | `2.67e-09` / `8.02e-09` *(1 in 374M srv-yr)* |
| **10,000 ft UAV, 4 MiB WASM Only** *($\lambda_{\text{DRAM}} = 0.50/\text{yr}$)* | **`1.81e-15`** / `9.04e-15` *(1 in 553T srv-yr)* | `1.66e-08` / `4.98e-08` *(1 in 60.2M srv-yr)* |
| **10,000 ft UAV, 64 MiB Active RSS** *($\lambda_{\text{DRAM}} = 2.0/\text{yr}$)* | **`1.15e-13`** / `5.76e-13` *(1 in 8.7T srv-yr)* | `2.65e-07` / `7.95e-07` *(1 in 3.8M srv-yr)* |

*(Legend: `M` = million $10^6$, `B` = billion $10^9$, `T` = trillion $10^{12}$, `Q` = quadrillion $10^{15}$, `Qi` = quintillion $10^{18}$.)*

### 3.4 Idle Pump Sensitivity (64 MiB Defaults, `keep = 1_000 / 1_500`, 1 Gbps LAN, Full HW Transient)

Each pump tick appends 2 lightweight entries (`CMD` + `SYNC`), verifying 100% of WASM RAM every $T_{\text{pump}}$ and rotating the `1,250`-entry average `DB1` every $T_{\text{rotate}} = 625 \cdot T_{\text{pump}}$. Because `DB1` enables `PRAGMA auto_vacuum = FULL`, once old 10 KiB active entries rotate out (~8–16 min at `1 s` pump), `1× DB1` shrinks from `15.3 MiB` (**Post-Burst**) to `~0.25 MiB` (**Steady-State**), dramatically reducing cold-`DB1` exposure:

| Internal Pump Policy (64 MiB Defaults, `keep = 1_000 / 1_500`) | WASM Dwell / DB1 Rotate | Hash CPU (1c) | **5-Node Full HW** *(Steady / Post-Burst, srv-yr)* | **3-Node Full HW** *(Steady / Post-Burst, srv-yr)* |
| :--- | :--- | ---: | :--- | :--- |
| **`1 s` Pump** *(recommended Hardened Contract)* | `0.5 s` / `625 s` | `0.42%` | **`1.23e-19`** / **`5.73e-17`** *(1 in 8.2Qi / 17.4Q)* | **`2.06e-11`** / **`3.30e-10`** *(1 in 48.4B / 3.0B)* |
| **`2 s` Pump** | `1.0 s` / `1,250 s` | `0.21%` | **`3.10e-19`** / **`2.25e-16`** *(1 in 3.2Qi / 4.5Q)* | **`3.13e-11`** / **`6.48e-10`** *(1 in 31.9B / 1.5B)* |
| **`10 s` Pump** | `5.0 s` / `104 min` | `0.04%` | **`5.10e-18`** / **`5.52e-15`** *(1 in 196Q / 181T)* | `1.17e-10` / `3.19e-09` *(1 in 8.5B / 313M)* |
| **`60 s` Pump** *(lightweight 5-node option)* | `30 s` / `10.4 hr` | `0.01%` | **`1.68e-16`** / **`1.98e-13`** *(1 in 6.0Q / 5.0T)* | `6.52e-10` / `1.91e-08` *(1 in 1.5B / 52.3M)* |
| **No Pump** *(24 hr completely quiescent)* | `12 hr` / `∞` | `0%` | `1.00e-11` *(1 in 99.8B)* | `2.03e-07` *(1 in 4.9M)* |

*(Note: Synchronized periodic pump ticks across all 5 nodes increase the 3-node simultaneous-dwell rate by $4/3\times$ [+33%] over independent exponential checks — negligible relative to 5-node's 6–8 orders of magnitude margin.)*

---

## 4. Run Isolation & Online Repair Safety (`run` Nonce + `repair_begin`)

MonsterXt nodes restart with empty `:memory:` `DB1`s **by design** and remain immune to 5+ node Raft split-brain:

1. **Same-Run Vote Isolation (`run === null`):** A freshly restarted node boots with `run = null, term = 0, seq = -1`. `voteRequest` enforces strict same-run matching (`run_ok` checked before advancing terms): a node with `run = null` (or `repair_needed = true`) cannot grant votes to any candidate belonging to an active run `R`, no member of run `R` will grant votes to an unattached (`run = null`) candidate, and a partitioned unattached node with a runaway term cannot bump the active run's term via `vote_request`.
2. **`repair_begin` Quorum Barrier on Rejoin:** The only way a restarted node `D` joins an active run `R` is via `RepairTarget`. Before leader `A` donates `DB1` + WASM RAM in term `T`, `A` commits a brand-new `repair_begin` entry at `(T, S)` on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$ strictly *after* `D` dropped out of `R`. Any higher-term candidate `E` that previously received `D`'s vote in term $T' > T$ cannot contain `(T, S)`, so every node in quorum $M$ rejects `E`'s `vote_request` via Raft's log-completeness check. Two leaders can never be elected in $T'$ on run `R`. Target installation is verified 3-way across `Apply`, `Gate`, and both `Procs` (`on_installed` checks both `module_hash` and `digest_checkpoint`).
3. **Clean Fresh Run on Quorum Loss:** If a majority of nodes simultaneously lose RAM (e.g., power loss or unrecoverable quorum loss), they elect a leader with `run = null` and mint a fresh 64-bit random `run` nonce at `seq = 0` with a fresh WASM instance. Entries and outputs from different runs are never mixed.

---

## 5. 2-Physical-Core CPU Pinning (Linux)

### Why It Is Required for Full-Hardware $10^{-11}$
- Under a deterministic single-core CPU defect ("mercurial core" — defective ALU/SIMD/branch-predictor/L1 on one physical core), if `procA` and `procB` can be scheduled onto the same defective physical core, *every* deterministic protocol path loses 2-Proc DMR independence (Raft elections, `matchIndex` commitment, log matching, `XXH3-128`, `MonsterEngine`, and `DB1` writes).
- Pinning `procA` and `procB` onto **2 distinct physical cores** (2 physical cores only — never 1 shared core, and never SMT/Hyper-Threading siblings sharing a physical core) guarantees:
  - At most **1** `Proc` runs on any defective core — preserving **100%** runtime fail-stop detection at `Gate` (`procA` payload vs. `procB` `XT_CHK_FRAME`).
  - Any single defective core also overlaps at most 1 `Proc` with `Gate` or `Apply`, keeping `Apply`/`Proc`/`Gate` cross-checks independent.

### Operator Configuration (Outside the Library)
- Because MonsterXt runs `Gate`, `procA`/`procB`, and `Apply` as separate OS processes launched by the operator or supervisor, Linux scheduler controls handle CPU affinity cleanly outside the library (avoiding platform-specific topology code and container cgroup conflicts, while fitting cleanly on 4-core edge boards such as the Raspberry Pi Zero 2 W as well as cloud servers; macOS and non-Linux dev setups simply skip pinning).
- **1. Pick 2 distinct physical cores (`(SOCKET, CORE)` pairs):**
  ```sh
  lscpu -e=CPU,SOCKET,CORE,ONLINE
  # Or inspect sysfs directly:
  grep -H . /sys/devices/system/cpu/cpu*/topology/{physical_package_id,core_id}
  ```
  - On non-SMT ARM64 hosts (e.g., AWS Graviton / `c8g`, Raspberry Pi Zero 2 W), each logical CPU is a distinct physical core (e.g., `0`, `1`).
  - On x86_64 hosts with SMT/Hyper-Threading enabled, two logical CPUs share one `(SOCKET, CORE)` — pick one CPU from each of 2 **different** physical `CORE`s (never sibling threads of the same core).
- **2. Pin each `Proc` process at launch (or via `sched_setaffinity`):**
  - Wrap `procA` and `procB` with `taskset -c <cpu>` in your `Supervisor` `ChildSpec` or service launcher:
    ```sh
    taskset -c 0 /path/to/procA ...
    taskset -c 1 /path/to/procB ...
    ```
  - Alternatively, call `sched_setaffinity(0, ...)` (e.g., via `libc` or the `core_affinity` crate) early in `procA` / `procB` `main()`, or combine container/cgroup `cpuset.cpus` (or systemd `CPUAffinity=`) with per-child `taskset`.
- **3. Verify live affinity:**
  ```sh
  taskset -pc <proc_pid>
  ps -eo pid,psr,comm
  ```

---

## 6. Rust vs. JS Production Runtime Summary

| Area | JS Reference (`Node.js` / V8) | Rust Crate (`monsterxt`) | Preferred for $10^{-11}$ |
| :--- | :--- | :--- | :--- |
| **Dual-Proc DMR & Determinism** | Full parity (`procA` payload + `procB` 8 B XXH3) | Full parity; zero `HashMap`/`HashSet` (`BTreeMap`/`BTreeSet` everywhere) | Tie |
| **WASM Runtime** | V8 WebAssembly (`WebAssembly.Instance`, moving GC, tiering JIT) | Native `wasmtime` reactor (single-pass Cranelift compilation, NaN canonicalization, fixed memory, no GC) | **Rust** |
| **Local IPC Isolation** | Per-child Unix Domain Sockets (`UdxRouter`) | Independent per-child SPSC rings (`shmem-ipc` anonymous `memfd` on Linux, `iceoryx2` on macOS) with copy-in/copy-out | **Rust** (smaller volatile window, sub-ms latency) |
| **Volatile DRAM Surface (`Gate` & `Apply`)** | 4 V8 isolates (tens of MBs each, JIT code cache, moving GC heap) | 4 lean native binaries, immutable read-only `.text`, no GC (single-pass Cranelift codegen in `Apply`) | **Rust** (strongly preferred) |
| **Wire Decoding** | `msgpackr` lacks `MAX_DEPTH` & pre-allocates `array32` ([doc/WIRE.md](doc/WIRE.md)) | `rmp_serde` enforces `MAX_DEPTH = 128`, caps pre-alloc, incremental encode bound | **Rust** |
| **Fatal Error Ordering** | Clean (`close` → best-effort `ERR` → `on_error`) | Full parity (`close` → best-effort `ERR` → `on_error`) | Tie |
| **Repair Deadlines & Clock** | Monotonic `Gate` clock (`hrtime.bigint()`) + `RunClock` SEU guard | Monotonic `tokio::time::Instant` + `RunClock` SEU guard + checked integer math | **Rust** |
