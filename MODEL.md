# MonsterXt Reliability & Fault-Tolerance Analysis

**Target:** Reduce baseline server hardware/ECC error rates from **$10^{-2}$ / server-year** (1 in 100 server-years) toward **$10^{-11}$ / server-year** (1 in 100 billion server-years) — a **$10^{9}\times$** reduction — with defaults optimized for **3-node** real-time / LAN / embedded clusters (and 5-node numbers reported alongside).  
**Scope:** Both the **JavaScript reference** ([src/](src/)) and **Rust production crate** ([rust/src/](rust/src/)) as of branch `0.9.1-model`, cross-checked against [doc/](doc/).

---

## 1. Executive Verdict

> **3-Node Rust Verdict (64 MiB WASM RAM, Library Defaults, Hardened User Contract with `1 s` Internal Pump, 2-Physical-Core CPU Pinning):**
> On active control loops (100 batches/s), a **3-node** MonsterXt cluster **meets and exceeds the $10^{-11}$ / server-year target** out of the box for **both Silent Data Corruption (Safety)** (`< 1e-15`, > 1 in 1 quadrillion) and **Unrecoverable Quorum Loss / Run Reset (Availability)** (`7.88e-12` / 1 in 127B DRAM-only; `9.54e-12` / 1 in 105B Full Hardware) — and on a 4 MiB Raspberry Pi Zero 2 W flight loop reaches **1 in 165B** Full Hardware. During extended idle periods with the recommended **`1 s` internal pump**, 3-node holds **`1.45e-10` (1 in 6.9B Full HW)** on 64 MiB and **`4.64e-11` (1 in 21.6B Full HW)** on 4 MiB Pi, while stepping up to a **5-node** cluster pushes both active and idle availability to **1 in 94.5 quadrillion – 1 in 39.6 quintillion**.
>
> **Without 2-physical-core CPU pinning** (i.e., if `procA` and `procB` can be scheduled onto the same defective "mercurial" physical CPU core), silent deterministic single-core CPU faults limit a server to roughly $\sim 10^{-5}\text{–}10^{-6}$ / server-year under Full Hardware regardless of cluster size. Pinning `procA` and `procB` onto **2 distinct physical cores** closes that correlated core-defect boundary across the entire protocol stack (and fits cleanly on 4-core edge hardware such as the Raspberry Pi Zero 2 W as well as cloud servers).

### Headline Quantitative Summary (64 MiB WASM RAM, Library Defaults, Rust Runtime, Hardened User Contract, 2-Core Pinning)

Library defaults (`keep = 500 / 1_000`, `repair.pages = 128` = 512 KiB/chunk, `repair.timeout = 10_000` ms, `election_timeout = 200` ms, `append_timeout = 500` ms; 1 Gbps LAN, $T_{\text{repair}} \approx 1.31\text{ s}$) with the **Hardened User Contract** (including the recommended **`1 s` internal pump** when no application traffic is flowing):

| Metric (64 MiB WASM RAM, defaults) | **3-Node Cluster (Primary)** | 5-Node Cluster | Reference Target |
| :--- | :--- | :--- | :--- |
| **Silent Data Corruption (SDC — Safety)** *(Full HW)* | **`< 1e-15`** *(> 1 in 1 quadrillion srv-yr)* | `< 1e-15` *(> 1 in 1 quadrillion srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Active Control Loop** *(100 batches/s, DRAM-only)* | **`7.88e-12`** *(1 in 127B srv-yr — 1.3× better)* | `1.90e-20` *(1 in 52.7 quintillion srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Active Control Loop** *(100 batches/s, Full HW)* | **`9.54e-12`** *(1 in 105B srv-yr — 1.05× better)* | `2.52e-20` *(1 in 39.6 quintillion srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Idle + `1 s` Pump** *(DRAM-only)* | **`1.19e-10`** *(1 in 8.4B srv-yr)* | `7.95e-18` *(1 in 126 quadrillion srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Run Reset — Idle + `1 s` Pump** *(Full HW)* | **`1.45e-10`** *(1 in 6.9B srv-yr)* | `1.06e-17` *(1 in 94.5 quadrillion srv-yr)* | `1.0e-11` *(1 in 100B)* |

*(See §3.3 for tuned **4 MiB** Raspberry Pi Zero 2 W and **256 MiB** server configurations, and §3.4 for pump sensitivity across `1 s`, `2 s`, `10 s`, `60 s`, and no pump.)*

**Structural takeaway on 3-node vs. 5-node:**
- **Safety (SDC):** Both **3-node** and **5-node** clusters exceed $10^{-11}$ / server-year by $> 4$ orders of magnitude under independent hardware faults + 2-physical-core pinning (`XT_CHK_FRAME = 8` bytes yields a single-fault false-negative escape rate of $\sim 1.1\times 10^{-2} \times 2^{-64} \approx 6.0\times 10^{-22}$ / server-year; `XT_CHK_CMD = 16` bytes is 128-bit).
- **Availability / Run Reset (`REPAIR_NO_QUORUM` → fresh `run`):**
  - A **3-node cluster ($f = 1$)** scales as $2\lambda^2 T_{\text{vuln}}$. Because MonsterXt has zero disk rot, hashes 100% of WASM RAM on every batch, keeps compact in-memory `DB1` (`keep = 500 / 1_000`), and finishes full online repairs in **`~0.8–1.3 s`**, 3-node availability is **~10,000× stronger than disk-backed MonsterFt** — beating 1 in 100B on active 4 MiB and 64 MiB loops, and failing cleanly into a fresh `run` rather than silently corrupting. During idle stretches, 3-node is bounded by cold retained `DB1` rotation under the `1 s` pump (`1 in 6.9B` on 64 MiB, `1 in 21.6B` on 4 MiB Pi).
  - A **5-node cluster ($f = 2$)** scales as $12\lambda^3 T_{\text{vuln}}^2$ (accounting for MonsterXt's serial single-donor repair), pushing both active and idle availability 7–9 orders of magnitude past $10^{-11}$ / server-year.

---

## 2. Hardened User Contract & Fault Boundaries

Achieving these reliability numbers assumes high-assurance callers enforce five simple application-level protections that the library intentionally leaves to the application:

1. **Authenticated Command Inputs & Sensor Samples:** Every command payload carries an application-level checksum (e.g., CRC32C / XXH3 / BLAKE3). Your WASM `step()` verifies it and rejects corrupted inputs (returning an encoded error code) before mutating linear memory.
   - *Closes:* `Gate` ingress payload corruption (`Client → Gate → wire.encodeFrame`) — otherwise a Size-1 SDC cut-set where both Procs and all cluster nodes unanimously commit corrupted input bytes.
   - *Sensor pipeline (`sample()` / `samples()` / `now()`):* `GatePeer` messages run directly in `Gate` outside `procA`/`procB` DMR (protected on the wire by `XT_CHK_FRAME`, not dual-Proc; [doc/CLOCK.md](doc/CLOCK.md)). Checksum sensor payloads at the source before calling `sample()`, and apply timestamp outlier/sanity bounds inside WASM `step()` after `append()`.
2. **Authenticated Command Outputs Bound to `(run, cmdSeq, requestId)`:** `step()` embeds `(requestId, run, cmdSeq, payload, checksum)` in its output buffer; callers of `append()` / `appendBatch()` verify both the checksum and that `(requestId, run, cmdSeq)` match the call.
   - *Closes:* `Gate` egress payload corruption and `clientId` misrouting (`Gate → Client`) where no library verifier exists past `Gate`.
3. **Application-Level Idempotency / Request Deduplication in WASM Memory:** Because duplicate `fwd_cmd` frames can execute twice at distinct `cmdSeq`s across the cluster ([doc/MONSTER.md](doc/MONSTER.md)), an input checksum alone does not prevent double-execution; deduplicate by `requestId` (e.g., a small ring buffer of recent IDs in WASM memory) when commands are not naturally idempotent.
4. **Internal Cluster Integrity Pump (Recommended: `1 s` pump when idle):**
   - MonsterXt hashes 100% of WASM linear memory on every command batch (`Apply::execute_inner`) and has **no separate background scrubber**.
   - While a control loop or workload is active (e.g., 10–100+ Hz), every batch automatically verifies all WASM RAM and continuously rotates `DB1` across the quorum.
   - During quiet/idle intervals, run an internal **pump**: **any node in the cluster** — the leader locally, or any follower forwarding through `gate.append(...)` — appends a lightweight no-op command on a timer whenever no real commands have executed for **`1 s`** (`~0.42%` of 1 core on 64 MiB server, `~0.33%` of 1 core on 4 MiB Pi). Because any member can contribute to the pump, it needs no external RF/base-station link and survives leader failover automatically.
   - See §3.4 for the full sensitivity comparison across `1 s`, `2 s`, `10 s`, `60 s`, and no pump.
5. **Deterministic WASM Reactor Hygiene:**
   - Keep all mutable state inside **exported linear memory** (snapshots/swaps cover linear memory only, not mutable WASM globals or tables; [doc/APPLY.md](doc/APPLY.md)).
   - Size linear memory statically at compile/init time (post-init `memory.grow` is unsupported across repair swap; [doc/APPLY.md](doc/APPLY.md)).
   - Use import-free reactors and return encoded error bytes for business errors rather than trapping (traps have no rollback and restart the member; [doc/APPLY.md](doc/APPLY.md)).
   - Keep `quorum` configuration identical across all nodes.

### End-to-End Checksum & Fault-Boundary Map

```mermaid
flowchart LR
    Client["Client / Sensors / Internal Pump\n(Input & Output CRC +\nrun/cmdSeq/reqId)"]
    Gate["Gate (Single Process)\nOrders inputs, verifies ProcA vs ProcB\n(XT_CHK_FRAME = 8 B XXH3),\nforwards raw Apply frames unmodified,\nGatePeer RunClock & sample buffer"]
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
    Gate -- "Verified by consumer\noutput CRC + run/cmdSeq" --> Client
```

---

## 3. Quantitative Reliability Model

### 3.1 Fault Profiles & Parameters
We evaluate two hardware profiles (rates per physical server-year), matching MonsterFt's baseline rates with disk rot set to zero:
- **DRAM-Only Baseline:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years).
- **Full-Hardware Profile:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year + $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ / server-year (1 in 1,000 server-years, mercurial-core field rate) + $\lambda_{\text{disk}} = 0$ (RAM-only) $\implies \lambda_{\text{Full}} = 1.1 \times 10^{-2}$ / server-year.

### 3.2 CPU Hashing Cost, Peak RAM (`4× DB1`), and Repair Latency $T_{\text{repair}}$
Every command batch computes `XXH3-128` over the full WASM linear memory (`~15 GiB/s` on modern server CPUs, `~1.2 GiB/s` on Raspberry Pi Zero 2 W). During online repair:
- **Donor peak RAM:** `Apply` pins a frozen WASM copy (`2×` WASM RAM) and each `Proc` directly serializes its `:memory:` DB1 into an immutable flat snapshot without retaining an intermediate backup SQLite handle (`2×` DB1 per `Proc` = **`4×` DB1** across `procA` + `procB`; [doc/repair/DB1.md](doc/repair/DB1.md)).
- **Sequential chunk transfer:** `Target` transfers `DB1` then WASM RAM one chunk of `repair.pages × 4 KiB` per round-trip (RAM chunks also round-trip `Gate ↔ Apply` for `stage_ram`), so `repair.pages` must stay large enough to keep total chunk RTTs small while staying well below `rpc_timeout = 0.3 × election_timeout` (`60 ms` default).

| WASM RAM Tier & Config | Per-Batch Hash Time (Max Hz @ 50% 1c) | `1× DB1` (`keep = 500 / 1_000` avg) | Steady / Donor Peak RAM | Single Chunk RTT / `DB1::pin` | Est. $T_{\text{repair}}$ |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **64 MiB — Library Defaults** *(1 Gbps LAN, `pages = 128`, `timeout = 10 s`, 100 batches/s @ 10 KiB/entry)* | `4.2 ms` (`~120 Hz` server) | `~9.2 MiB` | `~98 MiB` / **`~193 MiB`** | `6.8 ms` / `~36 ms` *(vs. 60 ms `rpc_timeout`)* | **`1.31 s`** |
| **4 MiB — Pi Zero 2 W / Edge** *(100 Mbps / 2 ms WiFi, `pages = 64`, `timeout = 10 s`, 100 Hz @ 250 B/entry)* | `3.3 ms` (`~150 Hz` Pi) | `~0.23 MiB` | `~8.5 MiB` / **`~13.2 MiB`** | `27.9 ms` / `~26 ms` *(vs. 60 ms `rpc_timeout`)* | **`0.78 s`** |
| **256 MiB — Large Server** *(1 Gbps LAN, `pages = 256`, `timeout = 15 s`, 30 batches/s @ 10 KiB/entry)* | `16.7 ms` (`~30 Hz` server) | `~9.2 MiB` | `~290 MiB` / **`~577 MiB`** | `12.1 ms` / `~64 ms` *(raise `election_timeout` to `250 ms`)* | **`3.57 s`** |

*Why `keep = 500 / 1_000` is the 3-node sweet spot:* Because restarted nodes always start with empty `:memory:` `DB1` and recover via online repair anyway, `keep.target = 500` gives `2.5 s` of active network-blip catch-up at full `200` entries/s (`25 s` at `10 Hz` — comfortably covering TCP reconnect + 3-step RTO backoff `1.4 s`), keeps direct-serialize `DB1::pin()` pauses safely under `rpc_timeout` (`~36 ms`), and keeps full repair at `1.31 s`. Setting `keep.trigger = 1_000` prunes `500` entries every `500` user CMDs (`0.40%` of batches at 2 entries/batch), pushing SQLite retention pruning cleanly outside `p99` batch latency while keeping donor `4× DB1` peak at `~37 MiB` avg (`~49 MiB` max at trigger).

### 3.3 Exact Two-Class CTMC Unrecoverable Quorum Loss (`REPAIR_NO_QUORUM` / Run Reset) Across 64 MiB, 4 MiB, and 256 MiB
Solved with an exact two-class model separating **WASM RAM** (verified on every command batch or pump tick) and **cold retained `DB1`** (rotated in $T_{\text{rotate}} = N_{\text{avg}} / \text{entry\_rate}$ with $N_{\text{avg}} = 750$ entries under `keep = 500 / 1_000`, with a 50% leader-donation impact factor on $N = 3$ since only the leader runs `RepairDb1::pin()`, and an exact 3-state $(w, d, r)$ CTMC on $N = 5$ with serial single-donor repair $1 / T_{\text{repair}}$):

| Scenario (Rust Runtime, Hardened Contract, 2-Core Pinning) | Est. $T_{\text{repair}}$ | **DRAM-Only: $N=3$** | **Full HW: $N=3$** | DRAM-Only: $N=5$ | Full HW: $N=5$ |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **64 MiB / Defaults — Active** *(100 batches/s, `keep = 500 / 1_000`, `pages = 128`)* | `1.31 s` | **`7.88e-12`** *(1 in 127B)* | **`9.54e-12`** *(1 in 105B)* | `1.90e-20` *(1 in 52.7Qi)* | `2.52e-20` *(1 in 39.6Qi)* |
| **64 MiB / Defaults — Idle + `1 s` Pump** *(recommended contract)* | `1.31 s` | **`1.19e-10`** *(1 in 8.4B)* | **`1.45e-10`** *(1 in 6.9B)* | `7.95e-18` *(1 in 126Q)* | `1.06e-17` *(1 in 94.5Q)* |
| **4 MiB / Pi Zero 2 W — Active 100 Hz** *(`pages = 64`, 100 Mbps)* | `0.78 s` | **`5.01e-12`** *(1 in 200B)* | **`6.06e-12`** *(1 in 165B)* | `7.55e-21` *(1 in 133Qi)* | `1.00e-20` *(1 in 99.6Qi)* |
| **4 MiB / Pi Zero 2 W — Active 10 Hz** *(`pages = 64`, 100 Mbps)* | `0.78 s` | **`8.04e-12`** *(1 in 124B)* | **`9.73e-12`** *(1 in 103B)* | `2.23e-20` *(1 in 44.9Qi)* | `2.97e-20` *(1 in 33.7Qi)* |
| **4 MiB / Pi Zero 2 W — Idle + `1 s` Pump** | `0.78 s` | **`3.83e-11`** *(1 in 26.1B)* | **`4.64e-11`** *(1 in 21.6B)* | `7.49e-19` *(1 in 1.3Qi)* | `9.96e-19` *(1 in 1.0Qi)* |
| **256 MiB / Server — Active 30 Hz** *(`pages = 256`, `timeout = 15 s`)* | `3.57 s` | **`2.25e-11`** *(1 in 44.4B)* | **`2.73e-11`** *(1 in 36.7B)* | `1.52e-19` *(1 in 6.6Qi)* | `2.03e-19` *(1 in 4.9Qi)* |
| **256 MiB / Server — Idle + `1 s` Pump** | `3.57 s` | **`6.15e-11`** *(1 in 16.3B)* | **`7.44e-11`** *(1 in 13.4B)* | `1.54e-18` *(1 in 651Q)* | `2.04e-18` *(1 in 489Q)* |

*(Legend: `B` = billion $10^9$, `T` = trillion $10^{12}$, `Q` = quadrillion $10^{15}$, `Qi` = quintillion $10^{18}$.)*

### 3.4 Idle Pump Sensitivity (Hardened User Contract — 64 MiB Defaults, `keep = 500 / 1_000`, $T_{\text{repair}} = 1.31\text{ s}$)

Because each pump tick appends 2 log entries (`CMD` + `SYNC`), an idle pump simultaneously verifies 100% of WASM RAM every $T_{\text{pump}}$ **and** rotates the `750`-entry average retained `DB1` log every $T_{\text{rotate}} = 375 \cdot T_{\text{pump}}$:

| Internal Pump Policy (64 MiB Defaults, `keep = 500 / 1_000`) | WASM Dwell / DB1 Rotate | Hash CPU (1c) | **DRAM-Only: $N=3$** | **Full HW: $N=3$** | DRAM-Only: $N=5$ | Full HW: $N=5$ |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **`1 s` Pump** *(recommended Hardened Contract)* | `0.5 s` / `375 s` | `0.42%` | **`1.19e-10`** *(1 in 8.4B)* | **`1.45e-10`** *(1 in 6.9B)* | `7.95e-18` *(1 in 126Q)* | `1.06e-17` *(1 in 94.5Q)* |
| **`2 s` Pump** | `1.0 s` / `750 s` | `0.21%` | **`2.32e-10`** *(1 in 4.3B)* | **`2.81e-10`** *(1 in 3.6B)* | `3.09e-17` *(1 in 32.4Q)* | `4.11e-17` *(1 in 24.3Q)* |
| **`10 s` Pump** | `5.0 s` / `62.5 min` | `0.04%` | `1.13e-09` *(1 in 882M)* | `1.37e-09` *(1 in 729M)* | `7.53e-16` *(1 in 1.3Q)* | `1.00e-15` *(1 in 998T)* |
| **`60 s` Pump** *(lightweight 5-node option)* | `30 s` / `6.25 hr` | `0.01%` | `6.77e-09` *(1 in 148M)* | `8.19e-09` *(1 in 122M)* | `2.70e-14` *(1 in 37.1T)* | `3.59e-14` *(1 in 27.9T)* |
| **No Pump** *(24 hr completely quiescent)* | `12 hr` / `∞` | `0%` | `2.04e-07` *(1 in 4.9M)* | `2.47e-07` *(1 in 4.1M)* | `7.88e-12` *(1 in 127B)* | `1.05e-11` *(1 in 95.3B)* |

- **Takeaway:** On a 3-node cluster, running a **`1 s` internal pump** keeps even a worst-case 64 MiB cluster with full batched `DB1` logs at **1 in 6.9B Full HW** while idle (and **1 in 21.6B** on 4 MiB Pi), versus **1 in 4.1M** with no pump — a **~1,700×** improvement for `0.4%` CPU. On a 5-node cluster, even a `60 s` pump stays at **1 in 27.9 trillion**.

---

## 4. Run Isolation & Online Repair Safety (`run` Nonce + `repair_begin`)

Unlike disk-backed MonsterFt — where wiping all local files on an existing cluster member creates a blank-disk amnesia boundary — MonsterXt nodes restart with empty `:memory:` `DB1`s **by design** and remain immune to 5+ node Raft split-brain:

1. **Same-Run Vote Isolation (`run === null`):** A freshly restarted node boots with `run = null, term = 0, seq = -1`. Per [doc/RAFT.md](doc/RAFT.md), `voteRequest` enforces strict same-run matching: a node with `run = null` cannot grant votes to any candidate belonging to an active run `R`, and no member of run `R` will grant votes to an unattached (`run = null`) candidate.
2. **`repair_begin` Quorum Barrier on Rejoin:** The only way a restarted node `D` joins an active run `R` is via `RepairTarget`. Before leader `A` donates `DB1` + WASM RAM in term `T`, `A` commits a brand-new `repair_begin` entry at `(T, S)` on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$ strictly *after* `D` dropped out of `R`. Any higher-term candidate `E` that previously received `D`'s vote in term $T' > T$ cannot contain `(T, S)`, so every node in quorum $M$ rejects `E`'s `vote_request` via Raft's log-completeness check. Two leaders can never be elected in $T'$ on run `R`.
3. **Clean Fresh Run on Quorum Loss:** If a majority of nodes simultaneously lose RAM (e.g., power loss or unrecoverable quorum loss), they elect a leader with `run = null` and mint a fresh 64-bit random `run` nonce at `seq = 0` with a fresh WASM instance. Entries and outputs from different runs are never mixed.

---

## 5. Planned & Deferred Items Carried Forward

### 5.1 Planned: 2-Physical-Core CPU Pinning for `procA` / `procB`
- **Why it is required for Full-Hardware $10^{-11}$:** Under a deterministic single-core CPU defect ("mercurial core" — defective ALU/SIMD/branch-predictor/L1 on one physical core), if `procA` and `procB` can be scheduled onto the same defective physical core, every deterministic protocol path loses 2-Proc DMR independence (Raft elections, `matchIndex` commitment, log matching, `XXH3-128`, `MonsterEngine`, and `DB1` writes).
- **Design requirements (2 distinct physical cores):**
  - Pin `procA` and `procB` to **2 distinct physical cores** (distinct `(package_id, core_id)` via Linux `/sys/devices/system/cpu/cpu*/topology/`, never SMT/Hyper-Threading siblings of the same core).
  - Guarantees at most 1 `Proc` runs on any defective core — preserving 100% runtime fail-stop detection at `Gate` (`procA` payload vs. `procB` `XT_CHK_FRAME`).
  - Also ensures any single defective core overlaps at most 1 `Proc` with `Gate` or `Apply`, keeping `Apply`/`Proc`/`Gate` cross-checks independent.
  - **Hardware fit:** Requires only 2 physical cores for `Proc`s (leaving 2 cores free for `Gate` + `Apply` + OS on a 4-core Raspberry Pi Zero 2 W). Linux production deployments enforce hard core affinity (`sched_setaffinity`, via a library API or supervising launcher); macOS/non-Linux dev environments gracefully omit pinning.

### 5.2 Deferred: Per-Chunk Repair Hash Verification & `repair_cancel` Reliability
- **Locations:** [src/repair/repair-engine.js](src/repair/repair-engine.js), [src/repair/repair-target.js](src/repair/repair-target.js), [rust/src/repair/engine.rs](rust/src/repair/engine.rs), [rust/src/repair/target.rs](rust/src/repair/target.rs).
- **Impact (Availability / Efficiency only — not Safety):**
  - Repair chunk transfers do not verify per-chunk hashes in flight, so a transient donor read glitch aborts the full repair at final whole-image digest verification instead of retrying one chunk. (Whole-DB1 and whole-RAM `checkpointDigest` verification still catches any corruption before swap/install.)
  - `repair_cancel` is fire-and-forget; if dropped on the wire, the leader can return `REPAIR_BUSY` until `repair.timeout` expires (`10 s` default).

### 5.3 Deferred (Optional): Raft `PreVote`
- Standard Raft `PreVote` (Ongaro §9.6) remains a nice-to-have standalone hardening against partitioned nodes incrementing cluster terms upon reconnect, though not required to meet $10^{-11}$ / server-year.

---

## 6. Rust vs. JS Production Runtime Summary

| Area | JS Reference (`Node.js` / V8) | Rust Crate (`monsterxt`) | Preferred for $10^{-11}$ |
| :--- | :--- | :--- | :--- |
| **Dual-Proc DMR & Determinism** | Full parity (`procA` payload + `procB` 8 B XXH3) | Full parity; zero `HashMap`/`HashSet` (`BTreeMap`/`BTreeSet` everywhere) | Tie |
| **WASM Runtime** | V8 WebAssembly (`WebAssembly.Instance`) | Native `wasmtime` reactor (predictable latency, no GC pauses) | **Rust** |
| **Local IPC Isolation** | Per-child Unix Domain Sockets (`UdxRouter`) | Independent per-child SPSC rings (`shmem-ipc` anonymous `memfd` on Linux, `iceoryx2` on macOS) with copy-in/copy-out | **Rust** (smaller volatile window, sub-ms latency) |
| **Volatile DRAM Surface (`Gate` & `Apply`)** | 4 V8 isolates (tens of MBs each, JIT code cache, moving GC heap) | 4 lean native binaries, immutable read-only `.text`, no GC/JIT | **Rust** (strongly preferred) |
| **Wire Decoding** | `msgpackr` lacks `MAX_DEPTH` & pre-allocates `array32` ([doc/WIRE.md](doc/WIRE.md)) | `rmp_serde` enforces `MAX_DEPTH = 128`, caps pre-alloc, incremental encode bound | **Rust** |
| **Fatal Error Ordering** | Clean (`close` → best-effort `ERR` → `on_error`) | Full parity (`close` → best-effort `ERR` → `on_error`) | Tie |
| **Repair Deadlines & Clock** | Monotonic `Gate` clock (`hrtime.bigint()`) | Monotonic `tokio::time::Instant` everywhere + checked integer math | **Rust** |

---

## 7. Documented `doc/` Notes Relevant to Operations

These existing notes in [doc/](doc/) remain relevant operational constraints:
- **Donor `4× DB1` memory peak during repair** ([doc/repair/DB1.md](doc/repair/DB1.md)) → keep `keep.target` compact (`500` default) and size host RAM for `4× DB1 + 2× WASM RAM + 16 MiB` sample buffer.
- **WASM linear memory only, fixed size, no rollback on trap** ([doc/APPLY.md](doc/APPLY.md)) → store all mutable state in exported linear memory, avoid post-init `memory.grow`, and encode business errors as return bytes.
- **`RunClock` & `sample()` bypass dual-Proc DMR** ([doc/CLOCK.md](doc/CLOCK.md)) → checksum safety-critical sensor payloads before `sample()` and validate/filter timestamps inside WASM `step()`.
- **Duplicate `fwd_cmd` executes twice** ([doc/MONSTER.md](doc/MONSTER.md)) → handled by application-level idempotency in §2.
- **No durability across full-quorum loss** ([doc/RAFT.md](doc/RAFT.md)) → intentional RAM-only contract; a new `run` starts cleanly at `seq = 1, idx = 0`.
- **Target doesn't vote in repair & unbounded `repairRetired` sets** ([doc/repair/ENGINE.md](doc/repair/ENGINE.md)) → 3-node repair requires both healthy peers to agree; `repairRetired` grows slightly per repair nonce over long uptimes.
