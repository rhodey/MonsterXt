# MonsterXt Reliability & Fault-Tolerance Analysis

> **Integrity vs. Run Continuity (Read This First):**
> Because MonsterXt is **RAM-only** (no disk persistence), its reliability guarantees cleanly separate three properties:
> - **Integrity / Safety (Within an Active Run):** **`< 5e-15` / cluster-year** (`> 14 nines`, `> 1 in 200T` cluster-years; `< 1e-15` / server-year) on **both 5-node and 3-node** clusters — exceeding the `1 in 100 Billion` (`1e-11`, 11-nines) target by over 3 orders of magnitude. Every command, WASM state transition, and verified output in an active `run` is protected against Silent Data Corruption (SDC).
> - **State Durability / Run Continuity (Keeping One Unbroken `run` Alive):** Measures how likely a long-running `run` is to continue with an **unbroken sequence** without losing majority quorum. If enough hosts fail simultaneously to lose quorum (e.g., 3 of 5 hosts down at once during hardware replacement), MonsterXt does **not** risk silent data corruption or mix state across epochs — it fail-stops cleanly (`REPAIR_NO_QUORUM`) and the surviving/replacement majority begins a brand-new, isolated `run` (fresh 64-bit random `run` nonce, fresh WASM instance at `seq = 0`) where the same `> 14 nines` safety guarantee immediately resumes.
> - **Operational Availability (Uptime):** Follower faults and restarts are masked online with zero write pause, and leader faults recover via a brief leader election (`~100 ms` default, tunable to `~50 ms` on dedicated low-jitter LANs) *within the same unbroken run*; end-to-end uptime is governed by network redundancy and operations (typically 4–5 nines) rather than the State Durability floor.
>
> **5-Node & 3-Node ECC Linux Rust Verdict (64 MiB WASM RAM, Library Defaults, Hardened User Contract with `1s` Internal Pump, 3-Physical-Core CPU Pinning):**
> - **5-Node ECC Cluster (Primary):** Exceeds **`1 in 100 Billion` (`1e-11`) cluster-years** for **Integrity (`> 14 nines`)**, **Transient Soft Errors / Cosmic Radiation** (**`3.11e-19` / `1 in 3.2Qi`** active 1 Gbps, **`6.97e-19` / `1 in 1.4Qi`** idle with `1 s` pump), and **Persistent CPU + Persistent DIMM Faults** (`0.4%–0.6% / yr`, matching Google's *DRAM Errors in the Wild*) with same-day **`6 hr` serial swaps** (**`1 in 202B`–`90B`**; `1 in 50.5B`–`5.6B` at `12–24 hr`). Under full **Whole-Server Hardware AFR (`2%–3% / yr` PSU/NIC/mobo + DIMM + CPU)** with `6–24 hr` manual swaps, 5-node sits at **`1 in 3.6B`–`70.5M`** (pure quorum math for any 5-node RAM-only system); deployments requiring `1 in 100B+` unbroken run continuity across `6–24 hr` manual whole-server swaps use a **7-node cluster** (**`1 in 18.5T`–`3.9T`** at `6 hr`, **`1 in 2.3T`–`490B`** at `12 hr`, **`1 in 289B`–`61B`** at `24 hr`).
> - **3-Node ECC Cluster:** Achieves **`> 14 nines` Integrity (`< 3e-15`)** and reaches **`4.48e-11` (`1 in 22.3B` clus-yr; `1 in 67B` srv-yr)** active on 1 Gbps LAN and **`2.69e-11` (`1 in 37.2B` clus-yr; `1 in 112B` srv-yr)** on 10 Gbps LAN against transient soft errors (`1 in 15.0B` idle with `1 s` pump). Under persistent host faults requiring a `6–24 hr` swap, the 2 surviving hosts stay online (`1 in 5.5M`–`922K` for persistent CPU+DIMM; `1 in 487K`–`122K` for `2% / yr` whole-server AFR), transitioning cleanly to a fresh `run` on a second simultaneous failure with zero SDC risk.

---

## 1. Headline Quantitative Summary (64 MiB WASM RAM, Library Defaults, ECC Linux Rust, Hardened User Contract, 3-Core Pinning)

Library defaults (`keep = 1_000 / 1_500`, `repair.pages = 256` = 1 MiB/chunk, `repair.timeout = 10_000` ms, `election_timeout = 100` ms, `append_timeout = 300` ms; `10,000 CMD/s` = `100` batches/s × `100` CMDs/batch at `128 B/CMD` → `6.4 KiB/entry` avg, `~9.54 MiB` `1× DB1`; 1 Gbps LAN $T_{\text{vuln}} \approx 1.65\text{ s}$, 10 Gbps LAN $T_{\text{vuln}} \approx 0.87\text{ s}$) with the **Hardened User Contract** (including the recommended **`1 s` internal pump** when no application traffic is flowing).

All headline rates are reported **per cluster-year** (the actual annual failure probability of one deployed $N$-node cluster, with per-server-year $\lambda_{\text{server}} = \lambda_{\text{cluster}} / N$ shown in parentheses where helpful for comparison against the $10^{-2}$ / server-year ECC baseline):

| Metric (64 MiB WASM RAM, ECC defaults, Full HW) | **5-Node Cluster (Primary)** | **3-Node Cluster** | Target |
| :--- | :--- | :--- | :--- |
| **Integrity: Silent Data Corruption (SDC)** *(within any `run`)* | **`< 5e-15`** *(> 14 nines; `< 1e-15`/srv-yr)* | **`< 3e-15`** *(> 14 nines; `< 1e-15`/srv-yr)* | `1.0e-11` *(11 nines)* |
| **Run Continuity — Active 100 Hz, 1 Gbps LAN** *(transient HW)* | **`3.11e-19`** *(1 in 3.2Qi clus-yr)* | **`4.48e-11`** *(1 in 22.3B clus-yr; `1.49e-11`/srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Continuity — Active 100 Hz, 10 Gbps LAN** *(transient HW)* | **`1.16e-19`** *(1 in 8.6Qi clus-yr)* | **`2.69e-11`** *(1 in 37.2B clus-yr; `8.95e-12`/srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Continuity — Idle + `1 s` Pump** *(1 Gbps LAN, transient HW)* | **`6.97e-19`** *(1 in 1.4Qi clus-yr)* | **`6.67e-11`** *(1 in 15.0B clus-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Continuity — Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, `6 hr` serial swap)* | **`4.95e-12`–`1.11e-11`** *(1 in 202B–90B clus-yr)* | `1.81e-07`–`2.71e-07` *(1 in 5.5M–3.7M)* | `1.0e-11` *(1 in 100B)* |
| **Run Continuity — Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, `12 hr` serial swap)* | `1.98e-11`–`4.46e-11` *(1 in 50.5B–22.4B clus-yr)* | `3.62e-07`–`5.42e-07` *(1 in 2.8M–1.8M)* | `1.0e-11` *(1 in 100B)* |
| **Run Continuity — Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, `24 hr` serial swap)* | `7.93e-11`–`1.78e-10` *(1 in 12.6B–5.6B clus-yr)* | `7.23e-07`–`1.08e-06` *(1 in 1.4M–922K)* | `1.0e-11` *(1 in 100B)* |
| **Run Continuity — Whole-Server AFR** *(`2%–3%/yr`, `6 hr` / `24 hr` serial swap)* | `1 in 3.6B–1.1B` (`6 hr`) / `222M–70.5M` (`24 hr`) | `1 in 487K–232K` (`6 hr`) / `122K–58K` (`24 hr`) | See **7-Node** note below |
| **Operational Availability** *(Leader elections, network/ops)* | Ops-bound *(typically 4–5 nines)* | Ops-bound *(typically 3–4 nines)* | Separate from durability |

- **7-Node Option for `1 in 100B+` Across Manual Whole-Server Swaps:** Deployments needing 11-nines unbroken run continuity even under full **`2%–3% / yr` whole-server hardware AFR** (PSU/NIC/motherboard + DIMM + CPU) with manual `6–24 hr` serial host swaps can run a **7-node cluster ($f = 3$)**: **`1 in 18.5T`–`3.9T`** (`6 hr`), **`1 in 2.3T`–`490B`** (`12 hr`), and **`1 in 289B`–`61B`** (`24 hr` conservative exp-serial; **`1 in 1.7T`–`368B`** under bounded swap times), and **`1 in 1.6Q`–`24.4T`** for persistent CPU + DIMM (`6–24 hr`). *(See §3.3B for the full 3/5/7-node persistent-hardware breakdown, §3.3A for **8 MiB** and **256 MiB** ECC tiers, and §3.4 for idle pump sensitivity.)*

**Why Integrity ≠ Run Continuity ≠ Operational Availability:**
- **Integrity (Safety — SDC):** Both **5-node** and **3-node** clusters exceed $10^{-11}$ / cluster-year by $> 3$ orders of magnitude under the independent-component fault model (excluding common-mode kernel, uncore, and shared-`.text` faults) with physical core pinning (`XT_CHK_FRAME = 8` B collision $\sim 6.0\times 10^{-22}$ / srv-yr, `XT_CHK_CMD = 16` B collision $< 10^{-38}$, `≥ 64`-bit app checksum on Gate ingress/egress $\sim 10^{-26}$, and independent simultaneous multi-node identical corruption $< 10^{-20}$).
- **State Durability (Run Continuity — `REPAIR_NO_QUORUM` → fresh `run`):**
  - A **5-node cluster ($f = 2$)** scales as $60\lambda_p^2\lambda_{\text{tot}} T^2$ per cluster-year under conservative exponential serial repair ($30\lambda_p^2\lambda_{\text{tot}} T^2$ under bounded/deterministic swaps, `2×` tighter). Because 4 healthy nodes remain after any single failure, 5-node absorbs transient soft errors by 7–8 orders of magnitude past target, hits `1 in 202B`–`90B` under persistent CPU + DIMM faults with `6 hr` swaps (and `1 in 3.2T`–`202B` for persistent CPU cores alone across `6–24 hr`), and reaches 9 nines (`1 in 3.6B`–`1.1B` at `6 hr`) under full `2%–3% / yr` whole-server AFR with manual swaps (`1 in 128B+` if hot-spare replacement takes `≤ 1 hr`).
  - A **3-node cluster ($f = 1$)** scales as $6\lambda_p\lambda_{\text{tot}} T$ per cluster-year. Because MonsterXt has zero disk rot, hashes 100% of WASM RAM on every batch, keeps compact in-memory `DB1` (`~9.54 MiB`), and finishes full online repairs in `~0.87–1.65 s`, 3-node transient-fault continuity lands in the **tens of billions of cluster-years** (`1 in 22.3B`–`37.2B` active, `1 in 15.0B` steady idle). When a persistent hardware fault takes 1 node offline, the 2 surviving hosts keep the run alive, and a second failure during the swap window cleanly starts a new isolated `run` with zero risk of silent corruption.
- **Operational Availability:** Follower faults and restarts incur no write pause; brief write pauses during leader elections (`~100 ms` under defaults; tunable to `~50 ms` on dedicated low-jitter LANs via `election_timeout = 50`, `append_timeout = 150`, and `tick_interval = 2 ms`) or network blips affect *uptime* (4–5 nines) without endangering *run continuity* or *integrity*. The `1 s` idle pump is strictly a **state durability** control — it bounds how long a latent bit flip can sit undetected in WASM RAM or cold `DB1` during quiet intervals.

---

## 2. Hardened User Contract & Fault Boundaries

Achieving `< 5e-15` / cluster-year integrity assumes high-assurance callers enforce simple application-level protections that the library intentionally leaves to the application:

1. **Authenticated Command Inputs, Idempotency, & Sensor Samples:** Every command payload carries an application-level checksum (≥ 64-bit recommended, e.g., XXH3-64 / BLAKE3) and, for high-assurance idempotency, a caller-generated `requestId`. Your WASM `step()` verifies the checksum and deduplicates retried `requestId`s (closing duplicate `fwd_cmd` or client-timeout retries; [doc/MONSTER.md](doc/MONSTER.md)) before mutating linear memory.
   - *Closes:* `Gate` ingress payload corruption (`Client → Gate → wire.encodeFrame`) — otherwise a Size-1 SDC cut-set where both Procs and all cluster nodes unanimously commit corrupted input bytes.
   - *Sensor pipeline (`sample()` / `samples()` / `now()`):* `GatePeer` messages run directly in `Gate` outside `procA`/`procB` DMR (protected on the wire by `XT_CHK_FRAME`, not dual-Proc; [doc/CLOCK.md](doc/CLOCK.md)). Checksum sensor payloads **including the originating sensor/node ID** at the source before calling `sample()`, and apply timestamp outlier/sanity bounds inside WASM `step()` after `append()` (closing single-process `Gate` payload, timestamp, and `from`-attribution corruption; `RunClock::now()` also fail-stops `Gate` on monotonic/upper-bit SEU corruption).
2. **Authenticated Command Outputs (`requestId` / `cmdSeq` Binding):** `step()` embeds an application-level checksum covering the output bytes **and `(requestId, cmdSeq)`**; callers of `append()` / `appendBatch()` verify it before trusting the result.
   - *Closes:* `Gate` egress payload corruption and `client_id` misrouting (`Gate → Client`) where no library verifier exists past `Gate`. For strict single-core isolation on egress, keep the output-CRC verifier **off Core 2** (e.g., on a remote client, sharing Core 0/1 with `procA`/`procB`, or on a separate core; §5).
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
- **DRAM-Only Baseline (ECC Linux Server):** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, matching [DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)), explicitly split into **90% latent** (allocated proportionally across `WASM RAM` and `2× DB1` — no zero-dwell dilution from `Gate`'s sample buffer) and **10% immediate** (instant kernel/MCE/hot-metadata crash entering repair immediately). Because *DRAM Errors in the Wild* found that a large fraction of ECC DRAM UCEs are hard/persistent DIMM defects (beyond single-page faults retired by Linux `HWPOISON`), §3.3B explicitly models `30%–50%` persistent DIMMs alongside persistent CPU cores and full whole-server hardware AFR.
- **Full-Hardware Profile (ECC Linux Server):** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ / server-year (1 in 1,000 server-years, mercurial-core field rate) as **100% immediate active execution faults** (never given idle `DB1` dwell), giving $\lambda_{\text{Full}} = 1.1 \times 10^{-2}$ / server-year. §3.3 evaluates **both** transient soft-error recovery ($T_{\text{vuln}}$) and realistic persistent hardware-replacement windows (`MTTR_HW` = `6 / 12 / 24 hr`) across persistent CPU cores, persistent CPU + DIMMs (`0.4%–0.6% / yr`), and whole-server hardware AFR (`2%–3% / yr`).

### 3.2 CPU Hashing Cost, Peak RAM (`4× DB1`), and End-to-End Vulnerability Window $T_{\text{vuln}}$
Every command batch computes `XXH3-128` over the full WASM linear memory (`~15 GiB/s` on modern server CPUs). We model `10,000 CMD/s` (`100` batches/s × `100` CMDs/batch at `128 B/CMD` → `12.8 KiB` per `CMD` batch, `6.4 KiB/entry` average with `SYNC`s; `keep = 1_000 / 1_500`, avg `1,250` entries, max `1,500` entries → `~9.54 MiB` avg / `~11.4 MiB` max per `DB1`, i.e., `10` chunks avg at `repair.pages = 256` = `1 MiB`/chunk). During online repair:
- **Donor peak RAM:** `Apply` pins a frozen WASM copy (`2×` WASM RAM) and each `Proc` directly serializes its `:memory:` DB1 into an immutable flat snapshot without retaining an intermediate backup SQLite handle (`2×` DB1 per `Proc` = **`4×` DB1** across `procA` + `procB`, `~45.8 MiB` peak). Measured 4-process tree `VmHWM` on Linux (`Gate` + `procA` + `procB` + `apply`, `mimalloc` + `wasmtime`/Cranelift + IPC buffers) adds `~130–170 MiB` of fixed runtime overhead on top of that data footprint (`~190 / 334 / 726 MiB` total for `8 / 64 / 256 MiB`).
- **Cooperative donor hashing:** While a repair snapshot is pinned in `Apply`, `execute_inner` streams `XXH3-128` in `4 MiB` chunks and yields cooperatively so `RepairRamRead` requests complete with low queueing delay (measured `1 MiB` chunk RTT `1.60–1.75 ms` p50 and `5.56–7.91 ms` max under active `100 Hz` / `30 Hz` load on loopback, with `0` failed workload batches).
- **Sequential chunk transfer & end-to-end vulnerability window ($T_{\text{vuln}}$):** `Target` transfers `DB1` then WASM RAM one chunk of `repair.pages × 4 KiB` per round-trip (`8×` local IPC hops across `64 KiB` `shmem` rings per RAM chunk). $T_{\text{vuln}}$ below includes **all** real recovery phases: `Supervisor` kill/reap + `restart_delay = 25 ms` + 3 child spawns + Cranelift WASM compilation + initial `memory_hash()` + TCP reconnect + heartbeat wait + `repair_begin` commit/pin/vote + sequential `DB1` & RAM transfer + `ProtocolStore::install` (deserialize + re-serialize hash check) + `Apply` swap + post-install log catch-up. Loopback benchmarks ([rust/bench/repair/README.md](rust/bench/repair/README.md), AWS `c8g.4xlarge`, median of 3 runs, `~8.3–9.0 MiB` pre-filled `DB1`) measure **`0.12 s`** (`8 MiB` active `100 Hz`), **`0.43 s`** (`64 MiB` active `100 Hz`; `0.45 s` with `XT_IPC_POLL_US=0`), and **`1.42 s`** (`256 MiB` active `30 Hz`), extrapolating to **`0.28 / 1.09 / 3.82 s`** on 1 Gbps LAN (`112 MiB/s` usable + `0.15 ms`/chunk) and **`0.14 / 0.51 / 1.73 s`** on 10 Gbps LAN (`950 MiB/s` usable + `0.10 ms`/chunk). The modeled bounds in the table below keep conservative headroom above every measured/extrapolated value.

| WASM RAM Tier & Config (ECC Linux, `100` CMDs/batch @ `128 B/CMD`) | Per-Batch Hash Time (Max Hz @ 50% 1c) | `1× DB1` Avg (`keep`) | Data / Measured 4-Proc Donor Peak RSS | Measured Loopback / Extrap. `1G` & `10G` Active | Conservative Modeled $T_{\text{vuln}}$ *(1 Gbps / 10 Gbps)* |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **8 MiB — Compact Control Loop** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 10 s`, 100 Hz)* | `0.53 ms` (`~900 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~78 MiB` / **`~190 MiB`** | `0.12 s` / `0.28 s` & `0.14 s` | **`0.75 s`** / **`0.60 s`** |
| **64 MiB — Library Defaults** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 10 s`, 100 Hz)* | `4.2 ms` (`~120 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~190 MiB` / **`~334 MiB`** | `0.43 s` / `1.09 s` & `0.51 s` | **`1.65 s`** / **`0.87 s`** |
| **256 MiB — Large Server** *(`keep = 1_000 / 1_500`, `pages = 256` = 1 MiB, `timeout = 15 s`, 30 Hz)* | `16.7 ms` (`~30 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~574 MiB` / **`~726 MiB`** | `1.42 s` / `3.82 s` & `1.73 s` | **`4.10 s`** / **`2.00 s`** |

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
| **256 MiB Server — Active 30 Hz (10 Gbps LAN)** | `2.00 s` | **`4.30e-19`** *(1 in 2.3Qi)* | `4.45e-11` *(1 in 22.5B)* | **`5.31e-11`** *(1 in 18.8B)* |
| **256 MiB Server — Steady / Post-Burst Idle + `1 s` Pump (1 Gbps)** | `4.00 s` / `4.10 s` | **`1.61e-18`** / **`2.05e-17`** *(1 in 621Q / 48.8Q)* | `8.99e-11` / `2.72e-10` | `1.07e-10` / `3.07e-10` *(1 in 9.3B / 3.3B)* |

*Conservatism note (Table 3.3A):* The CTMC above conservatively models every rotated cold-`DB1` flip as triggering an active repair (covering SQLite B-tree/overflow pointer corruption during `prune()`) and treats any 3-node fault state on 5-node as absorbing. Under a tighter code-faithful `DB1` model (where `DELETE` reclaims untouched payload pages cleanly and only the leader runs `RepairDb1::pin()`), 3-node active improves ~1.4×–1.5× (`1 in 32.7B` at 1 Gbps, `1 in 53.2B` at 10 Gbps), 5-node active improves ~2.4× (`1 in 7.7Qi`), and 5-node post-burst idle improves ~85× (`1 in 578Q`).

#### B. ECC Linux Servers — Persistent Hardware Faults (`MTTR_HW` Serial Host Replacement)
Because MonsterXt is RAM-only and pins `procA`, `procB`, and `Gate` to fixed physical cores (§5), any persistent hardware fault that keeps a node offline — a defective CPU core (`0.1% / yr`), a persistent bad DIMM (`30%–50%` of ECC DRAM UCEs → `0.4%–0.6% / yr` combined with CPU), or a whole-server failure (`2%–3% / yr` PSU/NIC/motherboard + DIMM + CPU; `2.5%–3.5% / yr` total including `0.5% / yr` transient soft errors) — removes that replica for `MTTR_HW`. The remaining `N - 1` healthy nodes keep the active `run` online; quorum loss requires $f$ persistent faults plus any $(f+1)$-th fault (persistent or transient) during the swap window. All numbers below use the conservative **exponential serial** repair model ($60\lambda_p^2\lambda_{\text{tot}}T^2$ on 5-node, $840\lambda_p^3\lambda_{\text{tot}}T^3$ on 7-node); under bounded/deterministic swap durations, 5-node is **`2×`** tighter and 7-node is **`6×`** tighter:

| Persistent Fault Profile & `MTTR_HW` *(64 MiB ECC Linux, serial swap)* | **5-Node Cluster** *(clus-yr)* | **3-Node Cluster** *(clus-yr)* | **7-Node Cluster** *(clus-yr)* |
| :--- | :--- | :--- | :--- |
| **Persistent CPU Core Only** *(`0.1%/yr`, HWPOISON/transient DRAM) — `6 / 12 / 24 hr`* | **`1 in 3.2T`** / **`807B`** / **`202B`** | `1 in 22.1M` / `11.1M` / `5.5M` | **`1 in 337Q`** / **`42.1Q`** / **`5.3Q`** |
| **Persistent CPU + DIMM (`0.4%–0.6%/yr`) — `6 hr`** *(same-day swap)* | **`1 in 202B–90B`** *(`4.95e-12`–`1.11e-11`)* | `1 in 5.5M–3.7M` | **`1 in 5.3Q–1.6Q`** |
| **Persistent CPU + DIMM (`0.4%–0.6%/yr`) — `12 hr`** *(half-day swap)* | `1 in 50.5B–22.4B` *(`1.98e-11`–`4.46e-11`)* | `1 in 2.8M–1.8M` | **`1 in 658T–195T`** |
| **Persistent CPU + DIMM (`0.4%–0.6%/yr`) — `24 hr`** *(next-day swap)* | `1 in 12.6B–5.6B` *(`7.93e-11`–`1.78e-10`)* | `1 in 1.4M–922K` | **`1 in 82.2T–24.4T`** |
| **Whole-Server AFR (`2%–3%/yr`) — `6 hr`** *(same-day manual swap)* | `1 in 3.6B–1.1B` *(`2.81e-10`–`8.87e-10`)* | `1 in 487K–232K` | **`1 in 18.5T–3.9T`** |
| **Whole-Server AFR (`2%–3%/yr`) — `12 hr`** *(half-day manual swap)* | `1 in 888M–282M` *(`1.13e-09`–`3.55e-09`)* | `1 in 243K–116K` | **`1 in 2.3T–490B`** |
| **Whole-Server AFR (`2%–3%/yr`) — `24 hr`** *(next-day manual swap)* | `1 in 222M–70.5M` *(`4.50e-09`–`1.42e-08`)* | `1 in 122K–58K` | **`1 in 289B–61B`** *(bounded: `1.7T–368B`)* |

*(Note: Under `2% / yr` whole-server AFR, a 5-node cluster with fast `≤ 1 hr` automated/hot-spare host replacement also exceeds `1 in 100B` at **`1 in 128B`** exp-serial / **`1 in 256B`** bounded. On any quorum loss, MonsterXt never commits silent corruption — it fail-stops and begins a fresh isolated `run`.)*

*(Legend: `M` = million / `1e6`, `B` = billion / `1e9`, `T` = trillion / `1e12`, `Q` = quadrillion / `1e15`, `Qi` = quintillion / `1e18`.)*

### 3.4 Idle Pump Sensitivity (64 MiB Defaults, `10,000 CMD/s` @ `128 B/CMD`, `keep = 1_000 / 1_500`, 1 Gbps LAN, Full HW Transient)

Each pump tick appends 2 lightweight entries (`CMD` + `SYNC`), verifying 100% of WASM RAM every $T_{\text{pump}}$ and rotating the `1,250`-entry average `DB1` every $T_{\text{rotate}} = 625 \cdot T_{\text{pump}}$. Because `DB1` enables `PRAGMA auto_vacuum = FULL`, once active `12.8 KiB` batch entries rotate out (~10 min at `1 s` pump), `1× DB1` shrinks from `9.54 MiB` (**Post-Burst**) to `~0.25 MiB` (**Steady-State**), further reducing cold-`DB1` exposure. All rates are **per cluster-year**:

| Internal Pump Policy (64 MiB Defaults, `keep = 1_000 / 1_500`) | WASM Dwell / DB1 Rotate | Hash CPU (1c) | **5-Node Full HW** *(Steady / Post-Burst, clus-yr)* | **3-Node Full HW** *(Steady / Post-Burst, clus-yr)* |
| :--- | :--- | ---: | :--- | :--- |
| **`1 s` Pump** *(recommended Hardened Contract)* | `0.5 s` / `625 s` | `0.42%` | **`6.97e-19`** / **`1.48e-16`** *(1 in 1.4Qi / 6.8Q)* | **`6.67e-11`** / **`7.21e-10`** *(1 in 15.0B / 1.4B)* |
| **`2 s` Pump** | `1.0 s` / `1,250 s` | `0.21%` | **`1.67e-18`** / **`5.76e-16`** *(1 in 598Q / 1.7Q)* | **`9.89e-11`** / **`1.40e-09`** *(1 in 10.1B / 712M)* |
| **`10 s` Pump** | `5.0 s` / `104 min` | `0.04%` | **`2.60e-17`** / **`1.41e-14`** *(1 in 38.5Q / 71.1T)* | `3.56e-10` / `6.87e-09` *(1 in 2.8B / 146M)* |
| **`60 s` Pump** *(lightweight 5-node option)* | `30 s` / `10.4 hr` | `0.01%` | **`8.42e-16`** / **`5.04e-13`** *(1 in 1.2Q / 2.0T)* | `1.96e-09` / `4.10e-08` *(1 in 509M / 24.4M)* |
| **No Pump** *(24 hr completely quiescent, shrunk `0.25 MiB` DB1)* | `12 hr` / `∞` | `0%` | `6.70e-11` *(1 in 14.9B)* | `8.14e-07` *(1 in 1.2M)* |

*(Note: Synchronized periodic pump ticks across all 5 nodes increase the 3-node simultaneous-dwell rate by `4/3×` [+33%] over independent exponential checks — negligible relative to 5-node's 6–8 orders of magnitude margin. The `No Pump` row assumes `DB1` has already shrunk to `0.25 MiB`; an unrotated `9.54 MiB` post-burst `DB1` requires periodic pump ticks to rotate out.)*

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
- Pinning `procA`, `procB`, and `Gate` onto **3 distinct physical cores** (never SMT/Hyper-Threading siblings sharing a physical core; `Apply` may share Core 0/1 or take a separate core because remote quorum `SYNC` always cross-checks `Apply`) guarantees:
  - At most **1** `Proc` runs on any defective core — preserving **100%** runtime fail-stop detection at `Gate` (`procA` payload vs. `procB` `XT_CHK_FRAME`).
  - `Gate` never shares a defective core with either `Proc`, keeping the local `ClientReply` DMR check independent even if `Apply` and one `Proc` share a core.
- **Keeping the output-CRC verifier off Core 2:** For strict single-core isolation on egress, do not share `Gate`'s core (Core 2) with the caller's output-CRC verification — run the output-CRC consumer on a remote client, on a separate core, or sharing Core 0/1 with `procA`/`procB`.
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
| **Fatal Error Ordering** | Clean (`close` → best-effort `ERR` → `on_error`) | `Apply`: `close` → best-effort `ERR` → `on_error`; `Proc` (`:memory:`): best-effort `ERR` → `close` → `on_error` | Tie |
| **Repair Deadlines & Clock** | Monotonic `Gate` clock (`hrtime.bigint()`) + `RunClock` SEU guard | Monotonic `tokio::time::Instant` + `RunClock` SEU guard + checked integer math | **Rust** |
