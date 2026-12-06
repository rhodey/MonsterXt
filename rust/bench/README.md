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

December 6, 2026. MonsterXt 0.5.0 (`3eadc0b`), Rust 1.94.0, Amazon Linux 2023. All three
members ran on one AWS `c8g.4xlarge` (16 Graviton4 vCPUs, 32 GiB), using
loopback TCP between members and shmem-ipc within each member.

Each reported trial used a 5-second warmup. The runner checked every
returned value. All three members applied the final SYNC of each phase, verified
outside the timed interval.

### Batch Latency

One outstanding batch for 30 seconds.

| Batch size | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 0.355 | 0.365 | 0.371 |
| 16 | 0.382 | 0.392 | 0.398 |
| 32 | 0.428 | 0.441 | 0.448 |
| 64 | 0.494 | 0.507 | 0.515 |
| 128 | 0.641 | 0.654 | 0.664 |
| 256 | 0.913 | 0.928 | 0.940 |
| 512 | 1.431 | 1.455 | 1.467 |
| 1024 | 2.455 | 2.496 | 2.524 |
| 2048 | 4.522 | 4.597 | 4.628 |
| 4096 | 8.992 | 9.226 | 9.317 |
| 8192 | 18.171 | 18.599 | 18.746 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 3,800 |
| 16 | 54,130 |
| 32 | 94,536 |
| 64 | 157,298 |
| 128 | 230,557 |
| 256 | 305,864 |
| 512 | 360,188 |
| 1024 | 402,192 |
| 2048 | 441,148 |
| 4096 | 442,404 |
| 8192 | 441,591 |
