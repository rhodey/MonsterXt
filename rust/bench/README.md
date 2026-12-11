# Benchmarks

The elected leader submits batches of consecutive 64-bit integers. Each Apply
worker runs the same WASM guest and returns the rolling sum of the last eight
inputs. [Guest source](../../wasm/step.c)

On Linux the runner sets `MALLOC_TRIM_THRESHOLD_` and `MALLOC_MMAP_THRESHOLD_`
to `8388608` (8 MiB). The benchmark defaults to 60 µs of IPC polling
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
for each trial. Commands are always submitted at the elected leader; keep the
same leader member across every trial in a pass (retry any trial that elects a
different leader). See `python3 bench/local.py --help` for options.

## Results

December 11, 2026. MonsterXt 0.7.0, Rust 1.94.0, Amazon Linux 2023. All three
members ran on one AWS `c8g.4xlarge` (16 Graviton4 vCPUs, 32 GiB), using
loopback TCP between members and shmem-ipc within each member.

Each reported trial used a 5-second warmup. The runner checked every
returned value. All three members applied the final SYNC of each phase, verified
outside the timed interval.

### Batch Latency

One outstanding batch for 30 seconds.

| Batch size | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 0.353 | 0.364 | 0.370 |
| 16 | 0.394 | 0.405 | 0.413 |
| 32 | 0.439 | 0.454 | 0.465 |
| 64 | 0.525 | 0.539 | 0.548 |
| 128 | 0.691 | 0.707 | 0.721 |
| 256 | 1.011 | 1.031 | 1.046 |
| 512 | 1.631 | 1.658 | 1.675 |
| 1024 | 2.887 | 2.930 | 2.955 |
| 2048 | 5.246 | 5.306 | 5.346 |
| 4096 | 10.467 | 10.709 | 10.790 |
| 8192 | 20.937 | 21.592 | 21.794 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 3,651 |
| 16 | 51,829 |
| 32 | 89,712 |
| 64 | 146,836 |
| 128 | 210,897 |
| 256 | 268,137 |
| 512 | 313,291 |
| 1024 | 342,420 |
| 2048 | 361,884 |
| 4096 | 365,690 |
| 8192 | 372,949 |
