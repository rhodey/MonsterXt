# Agents.md

The [doc/](doc/) dir has a section for each function of moderate complexity.

Each doc describes functions and references any accepted or open/deferred issues.

Review whats in doc/ before attempting to report anything new.

The doc/ function summaries must remain short to not influence review sessions too strongly.

The doc/ open/deferred and accepted findings sections may be of longer length and greater detail.

doc/ERROR.md is the only suggested first reading for agents.

## Modeling & 2-Proc Scope

2-Proc DMR (`ProcA` + `ProcB`) isolates protocol execution across separate OS processes, physical cores, binary inodes, heaps, and `:memory:` `DB1`s, with both Procs independently verifying raw end-to-end `XXH3` frames and followers independently stepping WASM and voting on `SYNC` (`ramHash` + `moduleHash` + outcomes).

Single-host random-HW common-mode faults (uncore/L3/IMC, kernel RAM) are in scope in [MODEL.md](MODEL.md) (`<= 1e-8`/cluster-year est.): detected kernel ECC UCEs panic (fail-stop) and end-to-end `XXH3`/CRCs cover kernel `skb` and IPC data paths, leaving only silent leader kernel control-flow upsets that pass all framing and protocol checks.

Systematic OS/CPU-errata/software bugs, multi-host common-cause outages, and BFT/Byzantine leader compromise (e.g., signed quorum `SYNC` receipts) are intentionally outside the random-HW model; review `MODEL.md` within this scope rather than proposing BFT rewrites.
