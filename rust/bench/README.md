# Benchmarks

The elected leader submits batches of consecutive 64-bit integers. Each Apply
worker runs the same WASM guest and returns the rolling sum of the last eight
inputs. [Guest source](../../wasm/step.c)

The `monsterxt` library crate stays allocator-agnostic, while on Linux the
benchmark binaries hardcode `mimalloc` (`override` feature, in
`[dev-dependencies]`). The benchmark defaults to 60 µs of IPC polling
(`XT_IPC_POLL_US=60`) and a 1,000 ms append timeout (`MONSTERXT_APPEND_TIMEOUT=1000`).

## Run locally

From `rust/`, build the guest with WASI SDK 34.0, then run the benchmark with
Rust 1.94+ and Python 3.9+.

```sh
mkdir -p target
WASI_SDK_PATH=/path/to/wasi-sdk ../wasm/build.sh target/step.wasm
python3 bench/local.py --batch-sizes 1 16 32 64 128 256 512 1024 2048 4096 8192 \
  --output target/bench-results.json
```

The runner builds the release binaries and starts a fresh three-member cluster
for each trial. Commands are always submitted at the elected leader; `local.py`
pins the first trial's elected leader (or `--leader`) across every trial in a
pass and automatically retries any trial that elects a different leader. See
`python3 bench/local.py --help` for options.

## Results

December 19, 2026. MonsterXt 0.9.1, Rust 1.94.0, Amazon Linux 2023. All three
members ran on one AWS `c8g.4xlarge` (16 Graviton4 vCPUs, 32 GiB), using
loopback TCP between members, shmem-ipc within each member, and `mimalloc` in
the benchmark binaries. All trials submitted commands to pinned leader member `1`.

Each reported trial used a 5-second warmup. The runner checked every
returned value. All three members applied the final SYNC of each phase, verified
outside the timed interval.

### Batch Latency

One outstanding batch for 30 seconds.

| Batch size | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 0.282 | 0.292 | 0.301 |
| 16 | 0.310 | 0.320 | 0.326 |
| 32 | 0.330 | 0.340 | 0.346 |
| 64 | 0.375 | 0.385 | 0.392 |
| 128 | 0.449 | 0.461 | 0.472 |
| 256 | 0.624 | 0.637 | 0.648 |
| 512 | 0.944 | 0.959 | 0.972 |
| 1024 | 1.599 | 1.622 | 1.667 |
| 2048 | 2.896 | 2.931 | 3.452 |
| 4096 | 5.580 | 5.648 | 6.945 |
| 8192 | 11.041 | 11.217 | 12.302 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 4,483 |
| 16 | 65,918 |
| 32 | 120,562 |
| 64 | 208,201 |
| 128 | 324,823 |
| 256 | 453,220 |
| 512 | 563,180 |
| 1024 | 650,981 |
| 2048 | 677,704 |
| 4096 | 694,433 |
| 8192 | 720,577 |
