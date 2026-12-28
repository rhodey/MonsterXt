# MonsterXt Reliability & Fault-Tolerance Analysis

> **Integrity vs. Run Continuity (Read This First):**
> Because MonsterXt is **RAM-only** (no disk persistence), its reliability guarantees cleanly separate three properties:
> - **Integrity / Safety (Within an Active Run):** **`<= 1e-8` / cluster-year (`1 in 100 Million`, est.)** across 3-, 5-, and 7-node clusters including single-host random hardware faults (uncore/L3/memory-controller `IMC` & kernel-RAM upsets; systematic OS/CPU-errata/SW bugs separated, see §3.1), and **`< 3e-15` / cluster-year** on 3-node (`< 5e-15` on 5-node; `> 14 nines`; `< 1e-15` / server-year) under independent-component faults only. Every command, WASM state transition, and verified output in an active `run` is protected against Silent Data Corruption (SDC).
> - **State Durability / Run Continuity (Keeping One Unbroken `run` Alive):** Measures how likely a long-running `run` is to continue with an **unbroken sequence** without losing majority quorum. If enough hosts fail simultaneously to lose quorum (e.g., 2 of 3 hosts down at once during hardware replacement), MonsterXt does **not** risk silent data corruption or mix state across epochs — it fail-stops cleanly (`REPAIR_NO_QUORUM`) and the surviving/replacement majority begins a brand-new, isolated `run` (fresh 64-bit random `run` nonce, fresh WASM instance at `seq = 0`) where the same integrity guarantee immediately resumes.
> - **Operational Availability (Uptime):** Follower faults and restarts are masked online with zero write pause, and leader faults recover via a brief leader election (`~100 ms` default, tunable to `~50 ms` on dedicated low-jitter LANs) *within the same unbroken run*; end-to-end uptime is governed by network redundancy and operations (typically 4–5 nines) rather than the State Durability floor.
>
> **3-Node, 5-Node & 7-Node ECC Linux Rust Verdict (64 MiB WASM RAM, Library Defaults, Hardened User Contract with `1 s` Pump, 3-Physical-Core CPU Pinning):**
> - **3-Node Cluster:** Clears **`1 in 100 Million` cluster-years** on Integrity (**`<= 1e-8`**, est.) and transient soft-error continuity (**`1 in 22.3B`** active 1 Gbps, **`1 in 37.2B`** active 10 Gbps, **`1 in 15.0B`** idle with `1 s` pump). Under persistent host faults (`6–24 hr` swap: `1 in 5.5M–922K` CPU+DIMM; `1 in 487K–58K` whole-server `AFR`), the 2 surviving hosts stay online and a second simultaneous fault transitions cleanly to a fresh isolated `run` with zero SDC risk.
> - **5-Node Cluster:** Adds $f = 2$ redundancy, clearing **`1 in 100 Million`** across transient soft errors (**`1 in 3.2Qi`** active 1 Gbps, **`1 in 1.4Qi`** idle with `1 s` pump), persistent CPU + DIMM (**`1 in 202B–5.6B`**, `6–24 hr`), whole-server **`AFR`** (**`1 in 3.6B–282M`** at `6–12 hr`; **`1 in 222M`** at `24 hr`, `2%` `AFR`), rolling maintenance, and relaxed idle pumps.
> - **7-Node Cluster:** Clears **`1 in 100 Billion`** across persistent CPU + DIMM (**`1 in 1.6Q–24.4T`**) and `2%` whole-server `AFR` (**`1 in 18.5T–289B`** at `6–24 hr` swaps; `1 in 368B+` at `3%` bounded).

---

## 1. Headline Summary (64 MiB WASM RAM, Library Defaults, Rust Runtime)

Library defaults: `keep = 1_000 / 1_500`, `repair.pages = 256` (`1 MiB`/chunk), `repair.timeout = 10_000 ms`, `election_timeout = 100 ms`, `append_timeout = 300 ms`; `10,000 CMD/s` (`100` batches/s × `100` CMDs/batch at `128 B/CMD` → `6.4 KiB/entry` avg, `~9.54 MiB` `1× DB1`; 1 Gbps LAN $T_{\text{vuln}} \approx 1.65\text{ s}$, 10 Gbps LAN $T_{\text{vuln}} \approx 0.87\text{ s}$) with the **Hardened User Contract** (incl. the recommended **`1 s` internal pump** when idle). All rates below are **per cluster-year**:

| Metric (64 MiB WASM RAM, Full HW) | **3-Node Cluster** | **5-Node Cluster** | **7-Node Cluster** |
| :--- | :--- | :--- | :--- |
| **Integrity: SDC** *(random HW incl. uncore/L3/IMC & kernel-RAM)* | **`<= 1e-8`** *(1 in 100M, est.)* | **`<= 1e-8`** *(1 in 100M, est.)* | **`<= 1e-8`** *(1 in 100M, est.)* |
| **Integrity: SDC** *(independent components only)* | **`< 3e-15`** *(> 14 nines)* | **`< 5e-15`** *(> 14 nines)* | **`< 7e-15`** *(> 14 nines)* |
| **Run Continuity — Active 100 Hz, 1 Gbps LAN** *(transient HW)* | **`1 in 22.3B`** *(`4.48e-11`)* | **`1 in 3.2Qi`** *(`3.11e-19`)* | — |
| **Run Continuity — Active 100 Hz, 10 Gbps LAN** *(transient HW)* | **`1 in 37.2B`** *(`2.69e-11`)* | **`1 in 8.6Qi`** *(`1.16e-19`)* | — |
| **Run Continuity — Idle + `1 s` Pump** *(1 Gbps, transient HW)* | **`1 in 15.0B`** *(`6.67e-11`)* | **`1 in 1.4Qi`** *(`6.97e-19`)* | — |
| **Run Continuity — Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, `6 / 12 / 24 hr`)* | `1 in 5.5M–3.7M` (`6h`) / `2.8M–1.8M` (`12h`) / `1.4M–922K` (`24h`) | **`1 in 202B–90B`** (`6h`) / **`50.5B–22.4B`** (`12h`) / **`12.6B–5.6B`** (`24h`) | **`1 in 5.3Q–1.6Q`** (`6h`) / **`658T–195T`** (`12h`) / **`82.2T–24.4T`** (`24h`) |
| **Run Continuity — Whole-Server AFR** *(`2%–3%/yr`, `6 / 12 / 24 hr` serial)* | `1 in 487K–232K` (`6h`) / `243K–116K` (`12h`) / `122K–58K` (`24h`) | **`1 in 3.6B–1.1B`** (`6h`) / **`888M–282M`** (`12h`) / **`222M–70.5M`** (`24h`) | **`1 in 18.5T–3.9T`** (`6h`) / **`2.3T–490B`** (`12h`) / **`289B–61B`** (`24h`) |

*See §3.3A for 8 MiB and 256 MiB tiers, §3.3B for full 3/5/7-node persistent-HW tables (incl. CPU-only and bounded swaps), and §3.4 for idle pump sensitivity.*

---

## 2. Hardened User Contract & Fault Boundaries

```mermaid
flowchart LR
    Client["Client / Sensors / Internal Pump\n(Input & Output CRC + requestId + Sensor ID)"]
    Gate["Gate (Core 2)\nOrders inputs, verifies ProcA vs ProcB\n(XT_CHK_FRAME = 8 B XXH3),\nforwards raw Apply frames unmodified,\nGatePeer RunClock (SEU-checked) & sample buffer"]
    PA["ProcA (Core 0, :memory: DB1a)\nEmits Payload"]
    PB["ProcB (Core 1, :memory: DB1b)\nEmits XXH3[0..7]"]
    Apply["Apply (WASM)\nChecks Input CRC, runs step(),\nhashes 100% WASM RAM (XXH3-128)\n+ moduleHash + outcomes (XT_CHK_CMD = 16 B)"]
    Peers["Remote Cluster Nodes\n8-byte checksummed TCP header,\nverify XXH3 frame checksum,\nquorum SYNC + syncAgrees self-check"]

    Client -- "App-checksummed CMD / sample / 1s pump" --> Gate
    Gate -- "encodeFrame (per-child IPC)" --> PA & PB
    PA & PB -- "Payload + XXH3[0..7]" --> Gate
    Gate -- "framePayload(A, B)" --> Peers & Apply
    Apply -- "Raw verified frame\n(Procs verify XXH3 + outcomes)" --> Gate
    Gate -- "Verified by consumer\noutput CRC + requestId" --> Client
```

High-assurance callers enforce these application-level checks:

1. **Authenticated command inputs, idempotency, & sensor samples:** Include a checksum (≥ 64-bit, e.g., XXH3-64 / BLAKE3) and caller-generated `requestId` in every command; WASM `step()` verifies the checksum and deduplicates retried `requestId`s before mutating linear memory (closing `Gate` ingress corruption and duplicate `fwd_cmd`/retry execution; [doc/MONSTER.md](doc/MONSTER.md)). `GatePeer` messages run in `Gate` outside `procA`/`procB` DMR ([doc/CLOCK.md](doc/CLOCK.md)); checksum sensor payloads **including originating sensor/node ID** at source before `sample()` and validate timestamps inside `step()`. For strict `1e-8` integrity on timestamped sensor inputs, stamp timestamps at the sensor source and cover them with the source CRC rather than relying solely on `Gate`'s `RunClock` (or disable clock sampling with `max_samples = 0, clock_sync_interval = 0`).
2. **Authenticated command outputs:** Embed a checksum bound to `(requestId, cmdSeq)` in `step()` return values; callers verify it before trusting `append()` / `appendBatch()` results. Keep the output-CRC verifier off `Gate`'s core (Core 2) for strict single-core isolation (§5).
3. **Internal cluster integrity pump (recommended: `1 s` when idle):** MonsterXt hashes 100% of WASM linear memory on every command batch with no separate background scrubber. During quiet intervals, have any cluster node append a lightweight no-op command whenever no real commands have executed for **`1 s`** so latent bit-flips are caught and cold `DB1` logs continue rotating (§3.4).
4. **Deterministic WASM reactor hygiene:** Keep all mutable state in statically sized, exported linear memory (no post-init `memory.grow`), use import-free reactors, return encoded error bytes instead of trapping, and keep `quorum` identical across all nodes.

- **`Gate` control-flow & `RepairTarget`:** Neither is duplicated, yet both remain Size-2 for silent corruption under independent component faults: skipping the `ProcA`/`ProcB` hash check still requires a faulty `ProcA`, and `RepairTarget` verifies `module_hash` plus `digest_checkpoint` across `Apply`, `Gate`, and both `Procs` before post-repair execution resumes.

---

## 3. Quantitative Reliability Model

### 3.1 Fault Profiles & Common-Mode Scope
Rates are per physical server-year (Linux Rust runtime, assuming independent host failures), with zero disk rot (RAM-only):
- **DRAM-Only:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$/yr ([DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)), modeled as **90% latent** (allocated proportionally across `WASM RAM` and `2× DB1`) and **10% immediate** (instant kernel/MCE/hot-metadata crash entering repair immediately). Persistent bad DIMMs (`30%–50%` of ECC UCEs) are modeled explicitly in §3.3B.
- **Full-Hardware:** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$/yr as **100% immediate** active execution faults under 3-core pinning, giving $\lambda_{\text{Full}} = 1.1 \times 10^{-2}$/yr.
- **Common-Mode Single-Host Random Hardware Faults (uncore/L3/IMC & kernel-RAM upsets):**
  - *Durability:* Equivalent to a single-host outage and already absorbed by §3.3B `Whole-Server AFR` (`2%–3%/yr`).
  - *Integrity:* With 3-core pinning, separate binary inodes, static `musl`, and separate heaps/`:memory:` `DB1`s, `ProcA` and `ProcB` share zero user-space DRAM or L3 lines; both independently verify raw end-to-end `XT_CHK_FRAME` (`8` B `XXH3`, collision `~6.0e-22`/srv-yr) frames on `ClusterMessage` and `ApplyResult` (catching kernel `skb`, IPC, and `Gate` buffer flips). Input/output CRCs, honest followers executing WASM `step()` independently, and quorum `SYNC` voting on `XT_CHK_CMD` (`16` B `XXH3-128` over `ramHash`, `moduleHash`, and outcomes, collision `< 1e-38`) reject any compromised follower or corrupted leader data/wire payload.
  - *Residual Size-1 cut-set:* Detected ECC UCEs in kernel RAM trigger MCE kernel panics (fail-stop, absorbed by `Whole-Server AFR`); only a **silent/undetected** uncore/L3/IMC or Chipkill-escaping DRAM SDC (`~1e-5–1e-4`/yr machine-wide across all RAM/cache) on the **leader** can escape if it strikes shared Linux kernel `.text` or kernel control structures (not `skb`/IPC buffers, which are protected by end-to-end `XXH3` and CRCs) without crashing, passes `XXH3`/msgpack/SQLite/Raft checks ($p_{\text{escape}} \ll 10^{-4}$, an architectural estimate rather than a formal kernel bound), and causes both `ProcA` and `ProcB` identically to fabricate an invalid quorum decision (e.g., forging `Entry::Sync` or advancing `commit_seq` prematurely) — yielding **`<= 1e-8` / cluster-year (`1 in 100M`, est.)**. Systematic design bugs (Linux kernel software bugs, deterministic CPU microcode errata, WASM runtime/SQLite/application/MonsterXt bugs) and Byzantine compromise are separated from random hardware failure rates (standard DO-178C / IEC 61508 practice; closing arbitrary leader compromise structurally requires BFT quorum proofs).

### 3.2 CPU Hashing Cost, Peak RAM (`4× DB1`), and Vulnerability Window $T_{\text{vuln}}$
Every command batch computes `XXH3-128` over full WASM linear memory (`~15 GiB/s` on modern server CPUs). We model `10,000 CMD/s` (`100` batches/s × `100` CMDs/batch at `128 B/CMD` → `12.8 KiB` per `CMD` batch, `6.4 KiB/entry` avg with `SYNC`s; `keep = 1_000 / 1_500`, avg `1,250` entries, max `1,500` → `~9.54 MiB` avg / `~11.4 MiB` max per `DB1`, `10` chunks avg at `repair.pages = 256` = `1 MiB`/chunk). During online repair:
- **Donor peak RAM:** `Apply` pins a frozen WASM copy (`2×` WASM RAM) and each `Proc` directly serializes its `:memory:` `DB1` into an immutable flat snapshot (`2×` `DB1` per `Proc` = **`4×` `DB1`** across `procA` + `procB`, `~45.8 MiB` peak). Measured 4-process tree `VmHWM` on Linux adds `~130–170 MiB` fixed runtime overhead (`mimalloc` + `wasmtime`/Cranelift + IPC buffers).
- **Cooperative donor hashing & sequential transfer:** While pinned, `execute_inner` streams `XXH3-128` in `4 MiB` chunks and yields cooperatively (`1 MiB` chunk RTT `1.60–1.75 ms` p50, `5.56–7.91 ms` max under active load on loopback, `0` failed batches). $T_{\text{vuln}}$ includes kill/reap + `restart_delay = 25 ms` + child spawns + Cranelift compile + initial `memory_hash()` + reconnect + heartbeat + `repair_begin` commit/pin/vote + sequential `DB1` & RAM transfer + `ProtocolStore::install` + `Apply` swap + catch-up ([rust/bench/repair/README.md](rust/bench/repair/README.md), AWS `c8g.4xlarge`, median of 3 runs; measured for fail-stop crashes, while silent process hangs add up to `local_timeout` / `apply_timeout` before restart).

| WASM RAM Tier & Config (ECC Linux, `100` CMDs/batch @ `128 B/CMD`) | Per-Batch Hash Time (Max Hz @ 50% 1c) | `1× DB1` Avg (`keep`) | Data / Measured 4-Proc Donor Peak RSS | Measured Loopback / Extrap. `1G` & `10G` Active | Conservative Modeled $T_{\text{vuln}}$ *(1 Gbps / 10 Gbps)* |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **8 MiB — Compact Control Loop** *(`keep = 1_000 / 1_500`, `pages = 256`, `timeout = 10 s`, 100 Hz)* | `0.53 ms` (`~900 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~78 MiB` / **`~190 MiB`** | `0.12 s` / `0.28 s` & `0.14 s` | **`0.75 s`** / **`0.60 s`** |
| **64 MiB — Library Defaults** *(`keep = 1_000 / 1_500`, `pages = 256`, `timeout = 10 s`, 100 Hz)* | `4.2 ms` (`~120 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~190 MiB` / **`~334 MiB`** | `0.43 s` / `1.09 s` & `0.51 s` | **`1.65 s`** / **`0.87 s`** |
| **256 MiB — Large Server** *(`keep = 1_000 / 1_500`, `pages = 256`, `timeout = 15 s`, 30 Hz)* | `16.7 ms` (`~30 Hz`) | `~9.54 MiB` *(`10` chunks)* | `~574 MiB` / **`~726 MiB`** | `1.42 s` / `3.82 s` & `1.73 s` | **`4.10 s`** / **`2.00 s`** |

*Sizing `keep` and `repair.pages`:* Because `prune()` continues during `DonorPhase::Copy`, keep `keep.target >= entry_rate × T_repair` with headroom to avoid `Code::ReplForgot` → `REPAIR_NO_REPL`. At `200` entries/s (`100` batches/s), `keep.target = 1_000` provides a `5.0 s` catch-up window (`~3×` typical 64 MiB repair on 1 Gbps LAN; `50 s` at `10 Hz`), and `repair.pages = 256` (`1 MiB`/chunk) keeps 1 Gbps chunk RTT at `~13 ms` (`> 20×` below the `300 ms` chunk RPC timeout). Raise `keep.target` proportionally for higher entry rates or to span the full `10 s` `repair.timeout` (`2_000 / 2_500`).

### 3.3 Exact Two-Class `CTMC` State Durability (`REPAIR_NO_QUORUM` / Run Reset)

Solved with exact rational `CTMC`s separating **WASM RAM** (verified every batch or pump tick), **cold retained `DB1`** (rotated in $T_{\text{rotate}} = N_{\text{avg}} / \lambda_{\text{entry}}$ with $N_{\text{avg}} = 1250$ under `keep = 1_000 / 1_500`, with exact 50% leader-donation impact on $N=3$), and **immediate active faults** (10% DRAM + 100% CPU-SDC). All values are **per cluster-year**:

#### A. Transient Hardware Faults (`T_vuln` Software Repair)

| Scenario (Rust Runtime, `100` CMDs/batch @ `128 B/CMD`, Hardened Contract, 3-Core Pinning) | $T_{\text{vuln}}$ | **3-Node Full HW** *(clus-yr)* | **3-Node DRAM-Only** *(clus-yr)* | **5-Node Full HW** *(clus-yr)* |
| :--- | ---: | :--- | :--- | :--- |
| **8 MiB — Active 100 Hz (1 Gbps LAN)** | `0.75 s` | **`3.80e-11`** *(1 in 26.3B)* | `3.31e-11` *(1 in 30.2B)* | **`2.84e-19`** *(1 in 3.5Qi)* |
| **64 MiB Defaults — Active 100 Hz (1 Gbps LAN)** | `1.65 s` | **`4.48e-11`** *(1 in 22.3B)* | `3.76e-11` *(1 in 26.6B)* | **`3.11e-19`** *(1 in 3.2Qi)* |
| **64 MiB Defaults — Active 100 Hz (10 Gbps LAN)** | `0.87 s` | **`2.69e-11`** *(1 in 37.2B)* | `2.28e-11` *(1 in 43.9B)* | **`1.16e-19`** *(1 in 8.6Qi)* |
| **64 MiB Defaults — Steady-State Idle + `1 s` Pump** *(shrunk `0.25 MiB` DB1)* | `1.50 s` | **`6.67e-11`** *(1 in 15.0B)* | `5.78e-11` *(1 in 17.3B)* | **`6.97e-19`** *(1 in 1.4Qi)* |
| **64 MiB Defaults — Post-Burst Idle + `1 s` Pump** *(`9.54 MiB` DB1)* | `1.65 s` | **`7.21e-10`** *(1 in 1.4B)* | `6.52e-10` *(1 in 1.5B)* | **`1.48e-16`** *(1 in 6.8Q)* |
| **256 MiB Server — Active 30 Hz (1 Gbps LAN)** | `4.10 s` | **`1.01e-10`** *(1 in 9.9B)* | `8.45e-11` *(1 in 11.8B)* | **`1.56e-18`** *(1 in 640Q)* |

*Other `8 / 256 MiB` points (Full HW):* `8 MiB` 10 Gbps (`0.60 s`) is `1 in 28.9B` (3-node) / `1 in 4.1Qi` (5-node), and steady/post-burst idle + `1 s` pump (`0.65 / 0.75 s`) is `1 in 5.1B / 478M` (3-node) and `1 in 96Q / 760T` (5-node); `256 MiB` 10 Gbps (`2.00 s`) is `1 in 18.8B` (3-node) / `1 in 2.3Qi` (5-node), and steady/post-burst idle + `1 s` pump (`4.00 / 4.10 s`) is `1 in 9.3B / 3.3B` (3-node) and `1 in 621Q / 48.8Q` (5-node).

*Conservatism note:* The `CTMC` treats every rotated cold-`DB1` flip as triggering an active repair and any 3-node fault state on 5-node as absorbing. A tighter code-faithful `DB1` model improves 3-node active ~1.4×–1.5× (`1 in 32.7B` at 1 Gbps, `1 in 53.2B` at 10 Gbps), 5-node active ~2.4× (`1 in 7.7Qi`), and 5-node post-burst idle ~85× (`1 in 578Q`).

#### B. Persistent Hardware Faults (Total Recovery Time `MTTR_HW` = Swap + Rejoin, Serial Replacement)
A persistent hardware fault — defective CPU core (`0.1%/yr`), persistent bad DIMM (`30%–50%` of ECC DRAM UCEs → `0.4%–0.6%/yr` combined with CPU), or whole-server failure (`2%–3%/yr` PSU/NIC/motherboard + DIMM + CPU; `2.5%–3.5%/yr` total including `0.5%/yr` transient soft errors) — removes that replica for `MTTR_HW`. Remaining `N - 1` healthy nodes keep the active `run` online; quorum loss requires $f$ persistent faults plus any $(f+1)$-th fault during the swap window. Numbers use the conservative **exponential serial** model ($60\lambda_p^2\lambda_{\text{tot}}T^2$ on 5-node, $840\lambda_p^3\lambda_{\text{tot}}T^3$ on 7-node; under bounded/deterministic swaps, 5-node tightens **`2×`** and 7-node **`6×`**):

| Persistent Fault Profile & `MTTR_HW` *(64 MiB ECC Linux, serial swap)* | **3-Node Cluster** *(clus-yr)* | **5-Node Cluster** *(clus-yr)* | **7-Node Cluster** *(clus-yr)* |
| :--- | :--- | :--- | :--- |
| **Persistent CPU Core Only** *(`0.1%/yr`, HWPOISON/transient DRAM) — `6 / 12 / 24 hr`* | `1 in 22.1M` / `11.1M` / `5.5M` | **`1 in 3.2T`** / **`807B`** / **`202B`** | **`1 in 337Q`** / **`42.1Q`** / **`5.3Q`** |
| **Persistent CPU + DIMM (`0.4%–0.6%/yr`) — `6 hr`** *(same-day swap)* | `1 in 5.5M–3.7M` | **`1 in 202B–90B`** *(`4.95e-12`–`1.11e-11`)* | **`1 in 5.3Q–1.6Q`** |
| **Persistent CPU + DIMM (`0.4%–0.6%/yr`) — `12 hr`** *(half-day swap)* | `1 in 2.8M–1.8M` | `1 in 50.5B–22.4B` *(`1.98e-11`–`4.46e-11`)* | **`1 in 658T–195T`** |
| **Persistent CPU + DIMM (`0.4%–0.6%/yr`) — `24 hr`** *(next-day swap)* | `1 in 1.4M–922K` | `1 in 12.6B–5.6B` *(`7.93e-11`–`1.78e-10`)* | **`1 in 82.2T–24.4T`** |
| **Whole-Server AFR (`2%–3%/yr`) — `6 hr`** *(same-day manual swap)* | `1 in 487K–232K` | `1 in 3.6B–1.1B` *(`2.81e-10`–`8.87e-10`)* | **`1 in 18.5T–3.9T`** |
| **Whole-Server AFR (`2%–3%/yr`) — `12 hr`** *(half-day manual swap)* | `1 in 243K–116K` | `1 in 888M–282M` *(`1.13e-09`–`3.55e-09`)* | **`1 in 2.3T–490B`** |
| **Whole-Server AFR (`2%–3%/yr`) — `24 hr`** *(next-day manual swap)* | `1 in 122K–58K` | `1 in 222M–70.5M` *(`4.50e-09`–`1.42e-08`)* | **`1 in 289B–61B`** *(bounded: `1.7T–368B`)* |

*(Under `2%/yr` whole-server AFR, a 5-node cluster with `≤ 1 hr` automated/hot-spare replacement also clears `1 in 100B` at **`1 in 128B`** exp-serial / **`1 in 256B`** bounded. Legend: `M` = `1e6`, `B` = `1e9`, `T` = `1e12`, `Q` = `1e15`, `Qi` = `1e18`.)*

### 3.4 Idle Pump Sensitivity (64 MiB Defaults, `keep = 1_000 / 1_500`, 1 Gbps LAN, Full HW Transient)

Each pump tick appends 2 lightweight entries (`CMD` + `SYNC`), verifying 100% of WASM RAM every $T_{\text{pump}}$ and rotating the `1,250`-entry average `DB1` every $T_{\text{rotate}} = 625 \cdot T_{\text{pump}}$. With `PRAGMA auto_vacuum = FULL`, once active `12.8 KiB` entries rotate out (~10 min at `1 s` pump), `1× DB1` shrinks from `9.54 MiB` (**Post-Burst**) to `~0.25 MiB` (**Steady-State**). All rates are **per cluster-year**:

| Internal Pump Policy (64 MiB Defaults, `keep = 1_000 / 1_500`) | WASM Dwell / DB1 Rotate | Hash CPU (1c) | **3-Node Full HW** *(Steady / Post-Burst, clus-yr)* | **5-Node Full HW** *(Steady / Post-Burst, clus-yr)* |
| :--- | :--- | ---: | :--- | :--- |
| **`1 s` Pump** *(recommended Hardened Contract)* | `0.5 s` / `625 s` | `0.42%` | **`6.67e-11`** / **`7.21e-10`** *(1 in 15.0B / 1.4B)* | **`6.97e-19`** / **`1.48e-16`** *(1 in 1.4Qi / 6.8Q)* |
| **`2 s` Pump** | `1.0 s` / `1,250 s` | `0.21%` | **`9.89e-11`** / **`1.40e-09`** *(1 in 10.1B / 712M)* | **`1.67e-18`** / **`5.76e-16`** *(1 in 598Q / 1.7Q)* |
| **`10 s` Pump** | `5.0 s` / `104 min` | `0.04%` | `3.56e-10` / `6.87e-09` *(1 in 2.8B / 146M)* | **`2.60e-17`** / **`1.41e-14`** *(1 in 38.5Q / 71.1T)* |
| **`60 s` Pump** *(lightweight 5-node option)* | `30 s` / `10.4 hr` | `0.01%` | `1.96e-09` / `4.10e-08` *(1 in 509M / 24.4M)* | **`8.42e-16`** / **`5.04e-13`** *(1 in 1.2Q / 2.0T)* |
| **No Pump** *(24 hr completely quiescent, shrunk `0.25 MiB` DB1)* | `12 hr` / `∞` | `0%` | `8.14e-07` *(1 in 1.2M)* | `6.70e-11` *(1 in 14.9B)* |

*(Synchronized periodic pump ticks across all 5 nodes raise the 3-node simultaneous-dwell rate by `4/3×` [+33%] over independent exponential checks. The `No Pump` row assumes `DB1` has already shrunk to `0.25 MiB`; an unrotated `9.54 MiB` post-burst `DB1` requires periodic pump ticks to rotate out.)*

---

## 4. Run Isolation & Online Repair Safety (`run` Nonce + `repair_begin`)

MonsterXt nodes restart with empty `:memory:` `DB1`s **by design** and remain immune to 5+ node Raft split-brain:

1. **Same-run vote isolation (`run === null`):** Freshly restarted nodes boot with `run = null, term = 0, seq = -1`. `voteRequest` enforces strict same-run matching (`run_ok` before advancing terms): unattached (`run = null` or `repair_needed = true`) nodes cannot vote for active-run candidates, active-run members cannot vote for unattached candidates, and a partitioned unattached node cannot bump an active run's term via `vote_request`.
2. **`repair_begin` quorum barrier on rejoin:** Before leader `A` donates `DB1` + WASM RAM in term `T` to restarted node `D`, `A` commits a new `repair_begin` entry at `(T, S)` on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$ strictly *after* `D` dropped out of `R`. Any higher-term candidate `E` that received `D`'s vote in $T' > T$ cannot contain `(T, S)`, so every node in $M$ rejects `E`'s `vote_request`. Target installation is verified 3-way across `Apply`, `Gate`, and both `Procs` (`module_hash` + `digest_checkpoint`).
3. **Clean fresh run on quorum loss:** On simultaneous majority RAM loss, surviving nodes elect a leader with `run = null` and mint a fresh 64-bit random `run` nonce at `seq = 0` with a fresh WASM instance. Entries and outputs from different runs are never mixed.

---

## 5. 3-Physical-Core CPU Pinning (Linux)

Pin `procA`, `procB`, and `Gate` onto **3 distinct physical cores** (never SMT/Hyper-Threading siblings; `Apply` may share a `Proc` core or use a 4th core):

- Prevents a deterministic single-core defect ("mercurial core") from compromising both `ProcA` and `ProcB` (or `Gate` + a `Proc`) simultaneously.
- Keep the caller's output-CRC check off `Gate`'s core (Core 2).
- Deploy `procA` and `procB` as **2 separate binary copies (distinct inodes)** so read-only `.text` pages do not share physical DRAM frames. Build statically with `musl` on Linux to also avoid sharing `libc.so`/`ld-linux` DRAM frames. (Kernel and uncore/L3/IMC faults are accounted for in §3.1.)

```sh
# Inspect distinct (SOCKET, CORE) pairs:
lscpu -e=CPU,SOCKET,CORE,ONLINE

# Launch pinned (non-SMT example: cores 0, 1, 2):
taskset -c 0 /path/to/procA ...
taskset -c 1 /path/to/procB ...
taskset -c 2 /path/to/gate ...

# Verify:
taskset -pc <pid>
```
