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

December 12, 2026. MonsterXt 0.8.0, Rust 1.94.0, Amazon Linux 2023. All three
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
| 1 | 0.286 | 0.296 | 0.304 |
| 16 | 0.317 | 0.327 | 0.333 |
| 32 | 0.334 | 0.345 | 0.351 |
| 64 | 0.378 | 0.390 | 0.397 |
| 128 | 0.463 | 0.477 | 0.490 |
| 256 | 0.644 | 0.659 | 0.676 |
| 512 | 0.970 | 0.987 | 1.000 |
| 1024 | 1.658 | 1.681 | 1.708 |
| 2048 | 2.981 | 3.023 | 3.067 |
| 4096 | 5.702 | 5.798 | 5.977 |
| 8192 | 11.399 | 11.626 | 11.878 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 4,438 |
| 16 | 64,506 |
| 32 | 119,445 |
| 64 | 203,618 |
| 128 | 318,739 |
| 256 | 432,449 |
| 512 | 549,453 |
| 1024 | 626,338 |
| 2048 | 673,559 |
| 4096 | 693,365 |
| 8192 | 698,379 |
