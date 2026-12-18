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

December 17, 2026. MonsterXt 0.9.1, Rust 1.94.0, Amazon Linux 2023. All three
members ran on one AWS `c8g.4xlarge` (16 Graviton4 vCPUs, 32 GiB), using
loopback TCP between members, shmem-ipc within each member, and `mimalloc` in
the benchmark binaries. All trials submitted commands to pinned leader member `1`.

Each reported trial used a 5-second warmup. The runner checked every
returned value. All three members applied the final SYNC of each phase, verified
outside the timed interval.

### Batch Latency

One outstanding batch for 30 seconds. Under the library retention defaults
(`keep.target = 500`, `keep.trigger = 600`), SQLite prunes 100 log entries
every 50 batches (2% of batches), which shows up directly in the `p99` column.

| Batch size | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 0.286 | 0.298 | 0.331 |
| 16 | 0.312 | 0.324 | 0.373 |
| 32 | 0.336 | 0.348 | 0.422 |
| 64 | 0.371 | 0.385 | 0.481 |
| 128 | 0.453 | 0.468 | 0.658 |
| 256 | 0.616 | 0.632 | 1.026 |
| 512 | 0.930 | 0.949 | 1.447 |
| 1024 | 1.583 | 1.614 | 2.764 |
| 2048 | 2.888 | 2.945 | 4.814 |
| 4096 | 5.519 | 5.631 | 9.311 |
| 8192 | 10.999 | 11.311 | 19.323 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 4,461 |
| 16 | 65,467 |
| 32 | 120,903 |
| 64 | 209,540 |
| 128 | 326,969 |
| 256 | 455,839 |
| 512 | 570,625 |
| 1024 | 647,787 |
| 2048 | 669,246 |
| 4096 | 686,032 |
| 8192 | 713,866 |
