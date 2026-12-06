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
python3 bench/local.py --clock off --batch-sizes 1 16 32 64 128 256 512 1024 2048 4096 8192 \
  --output target/bench-clock-off.json
python3 bench/local.py --clock on --batch-sizes 1 16 32 64 128 256 512 1024 2048 4096 8192 \
  --output target/bench-clock-on.json
```

The runner builds the release binaries and starts a fresh three-member cluster
for each trial. See `python3 bench/local.py --help` for options.

## Results

December 6, 2026. MonsterXt 0.6.0, Rust 1.94.0, Amazon Linux 2023. All three
members ran on one AWS `c8g.4xlarge` (16 Graviton4 vCPUs, 32 GiB), using
loopback TCP between members and shmem-ipc within each member. Trials were run
with the Gate run clock disabled (`--clock off`, `max_samples = 0` and
`clock_sync_interval = 0`) and enabled (`--clock on`, default settings).

Each reported trial used a 5-second warmup. The runner checked every
returned value. All three members applied the final SYNC of each phase, verified
outside the timed interval.

### Batch Latency

One outstanding batch for 30 seconds. Times are in milliseconds.

| Batch size | Clock off p50 | Clock off p95 | Clock off p99 | Clock on p50 | Clock on p95 | Clock on p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.360 | 0.371 | 0.378 | 0.362 | 0.373 | 0.381 |
| 16 | 0.387 | 0.397 | 0.404 | 0.388 | 0.399 | 0.406 |
| 32 | 0.422 | 0.435 | 0.443 | 0.431 | 0.444 | 0.453 |
| 64 | 0.504 | 0.516 | 0.525 | 0.499 | 0.511 | 0.519 |
| 128 | 0.642 | 0.657 | 0.667 | 0.652 | 0.667 | 0.677 |
| 256 | 0.921 | 0.939 | 0.950 | 0.923 | 0.941 | 0.952 |
| 512 | 1.463 | 1.487 | 1.501 | 1.453 | 1.476 | 1.490 |
| 1024 | 2.551 | 2.587 | 2.607 | 2.538 | 2.572 | 2.593 |
| 2048 | 4.655 | 4.721 | 4.759 | 4.649 | 4.712 | 4.748 |
| 4096 | 9.408 | 9.603 | 9.689 | 9.491 | 9.701 | 9.781 |
| 8192 | 19.121 | 19.787 | 19.923 | 19.047 | 19.555 | 19.733 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | Clock off CMD/s | Clock on CMD/s |
| ---: | ---: | ---: |
| 1 | 3,731 | 3,708 |
| 16 | 53,589 | 53,248 |
| 32 | 94,034 | 93,257 |
| 64 | 154,245 | 154,871 |
| 128 | 228,445 | 226,311 |
| 256 | 302,955 | 302,568 |
| 512 | 353,425 | 356,181 |
| 1024 | 390,449 | 393,901 |
| 2048 | 421,302 | 425,950 |
| 4096 | 422,459 | 421,893 |
| 8192 | 424,077 | 422,811 |
