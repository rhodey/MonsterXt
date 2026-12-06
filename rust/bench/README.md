# Benchmarks

The elected leader submits batches of consecutive 64-bit integers. Each Apply
worker runs the same WASM guest and returns the rolling sum of the last eight
inputs. [Guest source](../../wasm/step.c)

On Linux the runner sets `MALLOC_TRIM_THRESHOLD_` and `MALLOC_MMAP_THRESHOLD_`
to `8388608` (8 MiB). The benchmark defaults to 60 µs of IPC polling (`XT_IPC_POLL_US=60`).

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
| 1 | 0.362 | 0.373 | 0.381 |
| 16 | 0.388 | 0.399 | 0.406 |
| 32 | 0.431 | 0.444 | 0.453 |
| 64 | 0.499 | 0.511 | 0.519 |
| 128 | 0.652 | 0.667 | 0.677 |
| 256 | 0.923 | 0.941 | 0.952 |
| 512 | 1.453 | 1.476 | 1.490 |
| 1024 | 2.538 | 2.572 | 2.593 |
| 2048 | 4.649 | 4.712 | 4.748 |
| 4096 | 9.491 | 9.701 | 9.781 |
| 8192 | 19.047 | 19.555 | 19.733 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 3,708 |
| 16 | 53,248 |
| 32 | 93,257 |
| 64 | 154,871 |
| 128 | 226,311 |
| 256 | 302,568 |
| 512 | 356,181 |
| 1024 | 393,901 |
| 2048 | 425,950 |
| 4096 | 421,893 |
| 8192 | 422,811 |
