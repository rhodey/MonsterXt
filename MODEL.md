# MonsterXt Reliability & Fault-Tolerance Analysis

> **5-Node & 3-Node ECC Linux Rust Verdict (64 MiB WASM RAM, Library Defaults, Hardened User Contract with `1s` Internal Pump, 3-Physical-Core CPU Pinning):**
> MonsterXt separates **Integrity (Safety)** and **State Durability (Run Continuity)** from **Operational Availability** (analogous to AWS S3's 11-nines durability vs. 4–5-nines uptime):
> - **Integrity (No Silent Data Corruption):** **`< 5e-15` / cluster-year** (`> 14 nines`, `> 1 in 200T` cluster-years; `< 1e-15` / server-year) for both **5-node** and **3-node** clusters.
> - **State Durability (Run Continuity — No Unrecoverable Quorum Loss):**
>   - **5-Node ECC Cluster (Primary):** Exceeds **`1 in 100 Billion` ($10^{-11}$) cluster-years** by wide margins across every workload — **`3.11e-19` (`1 in 3.2Qi` clus-yr)** active on 1 Gbps LAN, **`6.97e-19` (`1 in 1.4Qi`)** idle with `1 s` pump, and **`3.10e-13`–`4.95e-12` (`1 in 3.2T`–`202B` clus-yr)** even under persistent single-core CPU defects requiring a **6–24 hr** serial hardware replacement.
>   - **3-Node ECC Cluster:** Reaches **`4.48e-11` (`1 in 22.3B` clus-yr; `1 in 67B` srv-yr)** active on 1 Gbps LAN and **`2.69e-11` (`1 in 37.2B` clus-yr; `1 in 112B` srv-yr)** on 10 Gbps LAN against transient hardware faults (`1 in 15.0B` idle with `1 s` pump). Under persistent single-core CPU defects requiring a **6–24 hr** swap, the 2 surviving hosts stay online at `1 in 22M`–`5.5M` clus-yr (clean fresh `run` on a second fault, never silent corruption).
> - **Operational Availability (Uptime):** Follower faults and restarts are masked online with no write pause, and leader faults recover via a brief leader election (`~100 ms` default, tunable to `~50 ms` on dedicated low-jitter LANs) without resetting the run; end-to-end uptime is governed by network redundancy and operations (typically 4–5 nines) rather than the State Durability floor.

---

## 1. Headline Quantitative Summary (64 MiB WASM RAM, Library Defaults, ECC Linux Rust, Hardened User Contract, 3-Core Pinning)

Library defaults (`keep = 1_000 / 1_500`, `repair.pages = 256` = 1 MiB/chunk, `repair.timeout = 10_000` ms, `election_timeout = 100` ms, `append_timeout = 300` ms; `10,000 CMD/s` = `100` batches/s × `100` CMDs/batch at `128 B/CMD` → `6.4 KiB/entry` avg, `~9.54 MiB` `1× DB1`; 1 Gbps LAN $T_{\text{vuln}} \approx 1.65\text{ s}$, 10 Gbps LAN $T_{\text{vuln}} \approx 0.87\text{ s}$) with the **Hardened User Contract** (including the recommended **`1 s` internal pump** when no application traffic is flowing).

All headline rates are reported **per cluster-year** (the actual annual failure probability of one deployed $N$-node cluster, with per-server-year $\lambda_{\text{server}} = \lambda_{\text{cluster}} / N$ shown in parentheses where helpful for comparison against the $10^{-2}$ / server-year ECC baseline):

| Metric (64 MiB WASM RAM, ECC defaults, Full HW) | **5-Node Cluster (Primary)** | **3-Node Cluster** | Target |
| :--- | :--- | :--- | :--- |
| **Integrity: Silent Data Corruption (SDC)** | **`< 5e-15`** *(> 14 nines; `< 1e-15`/srv-yr)* | **`< 3e-15`** *(> 14 nines; `< 1e-15`/srv-yr)* | `1.0e-11` *(11 nines)* |
| **State Durability — Active 100 Hz, 1 Gbps LAN** *(transient HW)* | **`3.11e-19`** *(1 in 3.2Qi clus-yr)* | **`4.48e-11`** *(1 in 22.3B clus-yr; `1.49e-11`/srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **State Durability — Active 100 Hz, 10 Gbps LAN** *(transient HW)* | **`1.16e-19`** *(1 in 8.6Qi clus-yr)* | **`2.69e-11`** *(1 in 37.2B clus-yr; `8.95e-12`/srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **State Durability — Idle + `1 s` Pump** *(1 Gbps LAN, transient HW)* | **`6.97e-19`** *(1 in 1.4Qi clus-yr)* | **`6.67e-11`** *(1 in 15.0B clus-yr)* | `1.0e-11` *(1 in 100B)* |
| **State Durability — Persistent CPU Core (`6 hr` serial swap)** | **`3.10e-13`** *(1 in 3.2T clus-yr — 32× better)* | `4.52e-08` *(1 in 22.1M clus-yr)* | `1.0e-11` *(1 in 100B)* |
| **State Durability — Persistent CPU Core (`12 hr` serial swap)** | **`1.24e-12`** *(1 in 807B clus-yr — 8× better)* | `9.04e-08` *(1 in 11.1M clus-yr)* | `1.0e-11` *(1 in 100B)* |
| **State Durability — Persistent CPU Core (`24 hr` serial swap)** | **`4.95e-12`** *(1 in 202B clus-yr — 2× better)* | `1.81e-07` *(1 in 5.5M clus-yr)* | `1.0e-11` *(1 in 100B)* |
| **Operational Availability** *(Leader elections, network/ops)* | Ops-bound *(typically 4–5 nines)* | Ops-bound *(typically 3–4 nines)* | Separate from durability |

*(See §3.3 for **8 MiB** and **256 MiB** ECC tiers, and §3.4 for idle pump sensitivity across `1 s`, `2 s`, `10 s`, `60 s`, and no pump.)*

**Why State Durability ≠ Operational Availability (and how 5-node vs. 3-node compare):**
- **Integrity (Safety — SDC):** Both **5-node** and **3-node** clusters exceed $10^{-11}$ / cluster-year by $> 3$ orders of magnitude under the independent-component fault model (excluding common-mode kernel, uncore, and shared-`.text` faults) with 3-physical-core pinning (`XT_CHK_FRAME = 8` B collision $\sim 6.0\times 10^{-22}$ / srv-yr, `XT_CHK_CMD = 16` B collision $< 10^{-38}$, `≥ 64`-bit app checksum on Gate ingress/egress $\sim 10^{-26}$, and independent simultaneous multi-node identical corruption $< 10^{-20}$).
- **State Durability (Run Continuity — `REPAIR_NO_QUORUM` → fresh `run`):**
  - A **5-node cluster ($f = 2$)** scales as $60\lambda^3 T_{\text{repair}}^2$ per cluster-year during serial single-donor repair and $30\lambda^3 T_{\text{dwell}}^2$ (or $40\lambda^3 (T_{\text{pump}}/2)^2$ under synchronized periodic pump ticks) during parallel latent dwell. Because 4 healthy nodes remain after any single failure, 5-node absorbs both transient soft errors and `6–24 hr` persistent hardware replacements while staying **2× to 100M× better than $10^{-11}$ / cluster-year**.
  - A **3-node cluster ($f = 1$)** scales as $6\lambda^2 T_{\text{vuln}}$ per cluster-year. Because MonsterXt has zero disk rot, hashes 100% of WASM RAM on every batch, keeps compact in-memory `DB1` (`~9.54 MiB`), and finishes full online repairs in `~0.87–1.65 s`, 3-node transient-fault durability is **~10,000× stronger than disk-backed MonsterFt** — landing in the **tens of billions of cluster-years** (`1 in 22.3B`–`37.2B` active, `1 in 15.0B` steady idle). When a persistent single-core CPU defect takes 1 node offline, the 2 surviving hosts keep the cluster online, and State Durability during the swap window is governed by host replacement `MTTR_HW` (`1 in 22M`–`5.5M` clus-yr at `6–24 hr`).
- **Operational Availability:** Follower faults and restarts incur no write pause; brief write pauses during leader elections (`~100 ms` under defaults; tunable to `~50 ms` on dedicated low-jitter LANs via `election_timeout = 50`, `append_timeout = 150`, and `tick_interval = 2 ms`) or network blips affect *uptime* (4–5 nines) without endangering *run continuity* or *integrity*. The `1 s` idle pump is strictly a **state durability** control — it bounds how long a latent bit flip can sit undetected in WASM RAM or cold `DB1` during quiet intervals.

---

## 2. Hardened User Contract & Fault Boundaries

Achieving `< 5e-15` / cluster-year integrity assumes high-assurance callers enforce simple application-level protections that the library intentionally leaves to the application:

1. **Authenticated Command Inputs, Idempotency, & Sensor Samples:** Every command payload carries an application-level checksum (≥ 64-bit recommended, e.g., XXH3-64 / BLAKE3) and, for high-assurance idempotency, a caller-generated `requestId`. Your WASM `step()` verifies the checksum and deduplicates retried `requestId`s (closing duplicate `fwd_cmd` or client-timeout retries; [doc/MONSTER.md](doc/MONSTER.md)) before mutating linear memory.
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
We evaluate independent **ECC Linux servers** using the same baseline rates and latent/immediate split as MonsterFt, with disk rot set to zero (RAM-only):
- **DRAM-Only Baseline (ECC Linux Server):** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, matching [DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)), explicitly split into **90% latent** (allocated proportionally across `WASM RAM` and `2× DB1` — no zero-dwell dilution from `Gate`'s sample buffer) and **10% immediate** (instant kernel/MCE/hot-metadata crash entering repair immediately).
- **Full-Hardware Profile (ECC Linux Server):** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ / server-year (1 in 1,000 server-years, mercurial-core field rate) as **100% immediate active execution faults** (never given idle `DB1` dwell), giving $\lambda_{\text{Full}} = 1.1 \times 10^{-2}$ / server-year. Because a real mercurial CPU core is a **persistent** physical defect on a pinned core, §3.3 evaluates **both** transient soft-error recovery ($T_{\text{vuln}}$) and realistic persistent hardware-replacement windows (`MTTR_HW` = `6 / 12 / 24 hr`).

### 3.2 CPU Hashing Cost, Peak RAM (`4× DB1`), and End-to-End Vulnerability Window $T_{\text{vuln}}$
Every command batch computes `XXH3-128` over the full WASM linear memory (`~15 GiB/s` on modern server CPUs). We model `10,000 CMD/s` (`100` batches/s × `100` CMDs/batch at `128 B/CMD` → `12.8 KiB` per `CMD` batch, `6.4 KiB/entry` average with `SYNC`s; `keep = 1_000 / 1_500`, avg `1,250` entries, max `1,500` entries → `~9.54 MiB` avg / `~11.4 MiB` max per `DB1`, i.e., `10` chunks avg at `repair.pages = 256` = `1 MiB`/chunk). During online repair:
- **Donor peak RAM:** `Apply` pins a frozen WASM copy (`2×` WASM RAM) and each `Proc` directly serializes its `:memory:` DB1 into an immutable flat snapshot without retaining an intermediate backup SQLite handle (`2×` DB1 per `Proc` = **`4×` DB1** across `procA` + `procB`, `~45.8 MiB` peak).
- **Cooperative donor hashing:** While a repair snapshot is pinned in `Apply`, `execute_inner` streams `XXH3-128` in `4 MiB` chunks and yields cooperatively so `RepairRamRead` requests complete with `< 0.3 ms` queueing delay (zero overhead when no repair is active).
- **Sequential chunk transfer & end-to-end vulnerability window ($T_{\text{vuln}}$):** `Target` transfers `DB1` then WASM RAM one chunk of `repair.pages × 4 KiB` per round-trip (`8×` local IPC hops across `64 KiB` `shmem` rings per RAM chunk). $T_{\text{vuln}}$ below includes **all** real recovery phases: `Supervisor` kill/reap + `restart_delay = 25 ms` + 3 child spawns + Cranelift WASM compilation + initial `memory_hash()` + TCP reconnect + heartbeat wait + `repair_begin` commit/pin/vote + sequential `DB1` & RAM transfer + `ProtocolStore::install` (deserialize + re-serialize hash check) + `Apply` swap + post-install log catch-up.

| WASM RAM Tier & Config (ECC Linux, `100` CMDs/batch @ `128 B/CMD`) | Per-Batch Hash Time (Max Hz @ 50% 1c) | `1× DB1` Avg (`keep`) | Steady / Donor Peak RAM *(incl. `16 MiB` sample buf)* | Single Chunk RTT *(vs. `append_timeout`)* | Est. End-to-End $T_{\text{vuln}}$ *(1 Gbps / 10 Gbps)* |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **8 MiB — Compact Control Loop** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 10 s`, 100 Hz)* | `0.53 ms` (`~900 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~43 MiB` / **`~78 MiB`** | `~13 ms` / `~5 ms` *(vs. 300 ms)* | **`0.75 s`** / **`0.60 s`** |
| **64 MiB — Library Defaults** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 10 s`, 100 Hz)* | `4.2 ms` (`~120 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~99 MiB` / **`~190 MiB`** | `~13 ms` / `~5 ms` *(vs. 300 ms)* | **`1.65 s`** / **`0.87 s`** |
| **256 MiB — Large Server** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 15 s`, 30 Hz)* | `16.7 ms` (`~30 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~291 MiB` / **`~574 MiB`** | `~13 ms` / `~5 ms` *(vs. 300 ms)* | **`4.10 s`** / **`1.58 s`** |

*Why `keep = 1_000 / 1_500` and `repair.pages = 256` are the defaults:* Because `prune()` continues running while a donor copies RAM (`DonorPhase::Copy`), `keep.target` must satisfy `keep.target >= entry_rate × T_repair` with headroom so the target can catch up without triggering `Code::ReplForgot` → `REPAIR_NO_REPL`. At `10,000 CMD/s` (`100` batches/s = `200` entries/s), `keep.target = 1_000` provides a **`5.0 s`** catch-up window (`~3×` typical 64 MiB repair time on 1 Gbps LAN; `50 s` at `10 Hz`), while `repair.pages = 256` (`1 MiB`/chunk) keeps chunk RTT at `~13 ms` on 1 Gbps LAN (over `20×` below the `300 ms` repair chunk RPC timeout `max(append_timeout, rpc_timeout)`). For workloads running above `200` entries/s or requiring catch-up across the full `10 s` `repair.timeout`, raise `keep.target` proportionally (e.g., `keep = 2_000 / 2_500` gives `10.0 s` at `200` entries/s).

### 3.3 Exact Two-Class CTMC State Durability (`REPAIR_NO_QUORUM` / Run Reset)

Solved with exact rational CTMCs separating **WASM RAM** (verified every batch or pump tick), **cold retained `DB1`** (rotated in $T_{\text{rotate}} = N_{\text{avg}} / \lambda_{\text{entry}}$ with $N_{\text{avg}} = 1250$ under `keep = 1_000 / 1_500`, with the exact 50% leader-donation impact factor on $N=3$ since only the leader runs `RepairDb1::pin()`), and **immediate active faults** (10% DRAM + 100% CPU-SDC). All values are **per cluster-year** (divide by $N$ for per-server-year):

#### A. ECC Linux Servers — Transient Hardware Faults (`T_vuln` Software Repair)

| Scenario (Rust Runtime, `100` CMDs/batch @ `128 B/CMD`, Hardened Contract, 3-Core Pinning) | $T_{\text{vuln}}$ | **5-Node Full HW** *(clus-yr)* | **3-Node DRAM-Only** *(clus-yr)* | **3-Node Full HW** *(clus-yr)* |
| :--- | ---: | :--- | :--- | :--- |
| **8 MiB — Active 100 Hz (1 Gbps LAN)** | `0.75 s` | **`2.84e-19`** *(1 in 3.5Qi)* | `3.31e-11` *(1 in 30.2B)* | **`3.80e-11`** *(1 in 26.3B)* |
| **8 MiB — Active 100 Hz (10 Gbps LAN)** | `0.60 s` | **`2.46e-19`** *(1 in 4.1Qi)* | `3.03e-11` *(1 in 33.0B)* | **`3.46e-11`** *(1 in 28.9B)* |
| **8 MiB — Steady / Post-Burst Idle + `1 s` Pump (1 Gbps)** | `0.65 s` / `0.75 s` | **`1.04e-17`** / **`1.32e-15`** *(1 in 96Q / 760T)* | `1.78e-10` / `1.90e-09` | `1.97e-10` / `2.09e-09` *(1 in 5.1B / 478M)* |
| **64 MiB Defaults — Active 100 Hz (1 Gbps LAN)** | `1.65 s` | **`3.11e-19`** *(1 in 3.2Qi)* | `3.76e-11` *(1 in 26.6B)* | **`4.48e-11`** *(1 in 22.3B)* |
| **64 MiB Defaults — Active 100 Hz (10 Gbps LAN)** | `0.87 s` | **`1.16e-19`** *(1 in 8.6Qi)* | `2.28e-11` *(1 in 43.9B)* | **`2.69e-11`** *(1 in 37.2B)* |
| **64 MiB Defaults — Steady-State Idle + `1 s` Pump** *(shrunk `0.25 MiB` DB1)* | `1.50 s` | **`6.97e-19`** *(1 in 1.4Qi)* | `5.78e-11` *(1 in 17.3B)* | **`6.67e-11`** *(1 in 15.0B)* |
| **64 MiB Defaults — Post-Burst Idle + `1 s` Pump** *(`9.54 MiB` DB1)* | `1.65 s` | **`1.48e-16`** *(1 in 6.8Q)* | `6.52e-10` *(1 in 1.5B)* | **`7.21e-10`** *(1 in 1.4B)* |
| **256 MiB Server — Active 30 Hz (1 Gbps LAN)** | `4.10 s` | **`1.56e-18`** *(1 in 640Q)* | `8.45e-11` *(1 in 11.8B)* | **`1.01e-10`** *(1 in 9.9B)* |
| **256 MiB Server — Active 30 Hz (10 Gbps LAN)** | `1.58 s` | **`2.92e-19`** *(1 in 3.4Qi)* | `3.65e-11` *(1 in 27.4B)* | **`4.35e-11`** *(1 in 23.0B)* |
| **256 MiB Server — Steady / Post-Burst Idle + `1 s` Pump (1 Gbps)** | `4.00 s` / `4.10 s` | **`1.61e-18`** / **`2.05e-17`** *(1 in 621Q / 48.8Q)* | `8.99e-11` / `2.72e-10` | `1.07e-10` / `3.07e-10` *(1 in 9.3B / 3.3B)* |

#### B. ECC Linux Servers — Persistent Mercurial CPU-Core Defects (`MTTR_HW` Serial Host Replacement)
Because `procA`, `procB`, and `Gate` are pinned to fixed physical cores (§5), a persistent single-core hardware defect (`1.0e-3` / srv-yr) keeps that node down until the host is replaced (`MTTR_HW`, modeled conservatively as **serial** replacement — one host swapped at a time). The remaining `N - 1` healthy nodes keep the cluster online (`4` survivors on 5-node, `2` survivors on 3-node):

| Hardware Replacement `MTTR_HW` *(64 MiB Active 100 Hz, 1 Gbps, Full HW, serial swap)* | **5-Node Cluster** *(clus-yr)* | 5-Node *(srv-yr)* | **3-Node Cluster** *(clus-yr)* | 3-Node *(srv-yr)* |
| :--- | :--- | ---: | :--- | ---: |
| **`6 hours`** *(same-day replacement)* | **`3.10e-13`** *(1 in 3.2T clus-yr — 32× better)* | `6.20e-14` | `4.52e-08` *(1 in 22.1M clus-yr)* | `1.51e-08` |
| **`12 hours`** *(half-day replacement)* | **`1.24e-12`** *(1 in 807B clus-yr — 8× better)* | `2.48e-13` | `9.04e-08` *(1 in 11.1M clus-yr)* | `3.01e-08` |
| **`24 hours`** *(next-day replacement)* | **`4.95e-12`** *(1 in 202B clus-yr — 2× better)* | `9.91e-13` | `1.81e-07` *(1 in 5.5M clus-yr)* | `6.03e-08` |

**Persistent DIMM & Whole-Server Hardware AFR Sensitivity (RAM-Only Hosts):**
- Because MonsterXt is RAM-only, a persistent bad DIMM (`30%–50%` of ECC DRAM errors = `0.4%–0.6% / yr` combined with CPU) or an outright whole-server failure (`2%–3% / yr` PSU/NIC/motherboard AFR) also removes a replica for `MTTR_HW`. Under serial swaps, `0.4%–0.6% / yr` persistent CPU+DIMM puts 5-node durability at `1 in 202B`–`90B` (`6 hr`) and `1 in 12.6B`–`5.6B` (`24 hr`). Including `2%–3% / yr` whole-server hardware AFR under `6–24 hr` serial manual swaps places 5-node in `1 in 3.0B`–`987M` (`6 hr`) to `1 in 185M`–`62M` (`24 hr`); deployments needing 11-nines continuity across manual whole-server swaps can use a **7-node cluster** (`1 in 14.9T`–`3.3T` at `6 hr`, `1 in 233B`–`52B` at `24 hr` serial).

*(Legend: `M` = million / `1e6`, `B` = billion / `1e9`, `T` = trillion / `1e12`, `Q` = quadrillion / `1e15`, `Qi` = quintillion / `1e18`.)*

### 3.4 Idle Pump Sensitivity (64 MiB Defaults, `10,000 CMD/s` @ `128 B/CMD`, `keep = 1_000 / 1_500`, 1 Gbps LAN, Full HW Transient)

Each pump tick appends 2 lightweight entries (`CMD` + `SYNC`), verifying 100% of WASM RAM every $T_{\text{pump}}$ and rotating the `1,250`-entry average `DB1` every $T_{\text{rotate}} = 625 \cdot T_{\text{pump}}$. Because `DB1` enables `PRAGMA auto_vacuum = FULL`, once active `12.8 KiB` batch entries rotate out (~10 min at `1 s` pump), `1× DB1` shrinks from `9.54 MiB` (**Post-Burst**) to `~0.25 MiB` (**Steady-State**), further reducing cold-`DB1` exposure. All rates are **per cluster-year**:

| Internal Pump Policy (64 MiB Defaults, `keep = 1_000 / 1_500`) | WASM Dwell / DB1 Rotate | Hash CPU (1c) | **5-Node Full HW** *(Steady / Post-Burst, clus-yr)* | **3-Node Full HW** *(Steady / Post-Burst, clus-yr)* |
| :--- | :--- | ---: | :--- | :--- |
| **`1 s` Pump** *(recommended Hardened Contract)* | `0.5 s` / `625 s` | `0.42%` | **`6.97e-19`** / **`1.48e-16`** *(1 in 1.4Qi / 6.8Q)* | **`6.67e-11`** / **`7.21e-10`** *(1 in 15.0B / 1.4B)* |
| **`2 s` Pump** | `1.0 s` / `1,250 s` | `0.21%` | **`1.67e-18`** / **`5.76e-16`** *(1 in 598Q / 1.7Q)* | **`9.89e-11`** / **`1.40e-09`** *(1 in 10.1B / 712M)* |
| **`10 s` Pump** | `5.0 s` / `104 min` | `0.04%` | **`2.60e-17`** / **`1.41e-14`** *(1 in 38.5Q / 71.1T)* | `3.56e-10` / `6.87e-09` *(1 in 2.8B / 146M)* |
| **`60 s` Pump** *(lightweight 5-node option)* | `30 s` / `10.4 hr` | `0.01%` | **`8.42e-16`** / **`5.04e-13`** *(1 in 1.2Q / 2.0T)* | `1.96e-09` / `4.10e-08` *(1 in 509M / 24.4M)* |
| **No Pump** *(24 hr completely quiescent)* | `12 hr` / `∞` | `0%` | `6.70e-11` *(1 in 14.9B)* | `8.14e-07` *(1 in 1.2M)* |

*(Note: Synchronized periodic pump ticks across all 5 nodes increase the 3-node simultaneous-dwell rate by `4/3×` [+33%] over independent exponential checks — negligible relative to 5-node's 6–8 orders of magnitude margin.)*

---

## 4. Run Isolation & Online Repair Safety (`run` Nonce + `repair_begin`)

MonsterXt nodes restart with empty `:memory:` `DB1`s **by design** and remain immune to 5+ node Raft split-brain:

1. **Same-Run Vote Isolation (`run === null`):** A freshly restarted node boots with `run = null, term = 0, seq = -1`. `voteRequest` enforces strict same-run matching (`run_ok` checked before advancing terms): a node with `run = null` (or `repair_needed = true`) cannot grant votes to any candidate belonging to an active run `R`, no member of run `R` will grant votes to an unattached (`run = null`) candidate, and a partitioned unattached node with a runaway term cannot bump the active run's term via `vote_request`.
2. **`repair_begin` Quorum Barrier on Rejoin:** The only way a restarted node `D` joins an active run `R` is via `RepairTarget`. Before leader `A` donates `DB1` + WASM RAM in term `T`, `A` commits a brand-new `repair_begin` entry at `(T, S)` on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$ strictly *after* `D` dropped out of `R`. Any higher-term candidate `E` that previously received `D`'s vote in term $T' > T$ cannot contain `(T, S)`, so every node in quorum $M$ rejects `E`'s `vote_request` via Raft's log-completeness check. Two leaders can never be elected in $T'$ on run `R`. Target installation is verified 3-way across `Apply`, `Gate`, and both `Procs` (`on_installed` checks both `module_hash` and `digest_checkpoint`).
3. **Clean Fresh Run on Quorum Loss:** If a majority of nodes simultaneously lose RAM (e.g., power loss or unrecoverable quorum loss), they elect a leader with `run = null` and mint a fresh 64-bit random `run` nonce at `seq = 0` with a fresh WASM instance. Entries and outputs from different runs are never mixed.

---

## 5. 3-Physical-Core CPU Pinning (Linux)

### Why It Is Required for Full-Hardware $10^{-11}$
- Under a deterministic single-core CPU defect ("mercurial core" — defective ALU/SIMD/branch-predictor/L1 on one physical core), if `procA` and `procB` can be scheduled onto the same defective physical core, *every* deterministic protocol path loses 2-Proc DMR independence (Raft elections, `matchIndex` commitment, log matching, `XXH3-128`, `MonsterEngine`, and `DB1` writes). Similarly, if `Gate` can share a defective core with `procA` and `Apply`, the single core covers the leader's local `ClientReply` comparison (`procA` vs. `procB` at `Gate`). Without physical-core pinning, silent deterministic single-core CPU faults limit a cluster to roughly $\sim 10^{-5}$ / cluster-year under Full Hardware regardless of cluster size.
- Pinning `procA`, `procB`, and `Gate` onto **3 distinct physical cores** (never SMT/Hyper-Threading siblings sharing a physical core; `Apply` may share Core 0/1 or take a 4th core because remote quorum `SYNC` always cross-checks `Apply`) guarantees:
  - At most **1** `Proc` runs on any defective core — preserving **100%** runtime fail-stop detection at `Gate` (`procA` payload vs. `procB` `XT_CHK_FRAME`).
  - `Gate` never shares a defective core with either `Proc`, keeping the local `ClientReply` DMR check independent even if `Apply` and one `Proc` share a core.
- **Eliminating shared userspace `.text` DRAM frames:** On Linux, running `procA` and `procB` from the same binary inode maps their read-only `.text`/`.rodata` pages to the same physical DRAM frames. For high-assurance deployments, deploy `procA` and `procB` as **2 separate binary copies on disk (distinct inodes)** — ideally statically linked (e.g., `musl`) — so a single userspace code-page DRAM flip cannot affect both Procs identically. (Common-mode Linux kernel and CPU uncore/L3/memory-controller faults remain outside the independent-component fault model.)

### Operator Configuration (Outside the Library)
- Because MonsterXt runs `Gate`, `procA`/`procB`, and `Apply` as separate OS processes launched by the operator or supervisor, Linux scheduler controls handle CPU affinity cleanly outside the library (avoiding platform-specific topology code and container cgroup conflicts; macOS and non-Linux dev setups simply skip pinning).
- **1. Pick 3 distinct physical cores (`(SOCKET, CORE)` pairs):**
  ```sh
  lscpu -e=CPU,SOCKET,CORE,ONLINE
  # Or inspect sysfs directly:
  grep -H . /sys/devices/system/cpu/cpu*/topology/{physical_package_id,core_id}
  ```
  - On non-SMT ARM64 hosts (e.g., AWS Graviton / `c8g`), each logical CPU is a distinct physical core (e.g., `0`, `1`, `2`).
  - On x86_64 hosts with SMT/Hyper-Threading enabled, two logical CPUs share one `(SOCKET, CORE)` — pick one CPU from each of 3 **different** physical `CORE`s (never sibling threads of the same core).
- **2. Pin `procA`, `procB`, and `Gate` at launch (or via `sched_setaffinity`):**
  - Wrap `procA`, `procB`, and `Gate` with `taskset -c <cpu>` in your `Supervisor` `ChildSpec` or service launcher:
    ```sh
    taskset -c 0 /path/to/procA ...
    taskset -c 1 /path/to/procB ...
    taskset -c 2 /path/to/gate ...
    ```
  - Alternatively, call `sched_setaffinity(0, ...)` (e.g., via `libc` or the `core_affinity` crate) early in `procA` / `procB` / `Gate` `main()`, or combine container/cgroup `cpuset.cpus` (or systemd `CPUAffinity=`) with per-child `taskset`.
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
