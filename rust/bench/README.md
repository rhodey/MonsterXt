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
for each trial. See `python3 bench/local.py --help` for options.

## Results

December 6, 2026. MonsterXt 0.6.0, Rust 1.94.0, Amazon Linux 2023. All three
members ran on one AWS `c8g.4xlarge` (16 Graviton4 vCPUs, 32 GiB), using
loopback TCP between members and shmem-ipc within each member.

Each reported trial used a 5-second warmup. The runner checked every
returned value. All three members applied the final SYNC of each phase, verified
outside the timed interval.

### Batch Latency

One outstanding batch for 30 seconds.

| Batch size | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 0.346 | 0.356 | 0.363 |
| 16 | 0.378 | 0.389 | 0.396 |
| 32 | 0.420 | 0.432 | 0.440 |
| 64 | 0.492 | 0.506 | 0.516 |
| 128 | 0.638 | 0.655 | 0.665 |
| 256 | 0.899 | 0.918 | 0.932 |
| 512 | 1.441 | 1.467 | 1.483 |
| 1024 | 2.504 | 2.542 | 2.560 |
| 2048 | 4.639 | 4.700 | 4.740 |
| 4096 | 9.457 | 9.728 | 9.825 |
| 8192 | 19.083 | 19.650 | 19.840 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 3,784 |
| 16 | 54,844 |
| 32 | 95,136 |
| 64 | 156,437 |
| 128 | 229,154 |
| 256 | 303,143 |
| 512 | 347,394 |
| 1024 | 390,727 |
| 2048 | 422,162 |
| 4096 | 425,006 |
| 8192 | 424,662 |
