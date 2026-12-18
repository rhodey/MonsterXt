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

December 18, 2026. MonsterXt 0.9.1, Rust 1.94.0, Amazon Linux 2023. All three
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
| 1 | 0.286 | 0.296 | 0.305 |
| 16 | 0.312 | 0.322 | 0.328 |
| 32 | 0.333 | 0.343 | 0.349 |
| 64 | 0.370 | 0.381 | 0.388 |
| 128 | 0.451 | 0.463 | 0.471 |
| 256 | 0.622 | 0.636 | 0.659 |
| 512 | 0.951 | 0.966 | 0.979 |
| 1024 | 1.601 | 1.628 | 1.675 |
| 2048 | 2.894 | 2.929 | 3.220 |
| 4096 | 5.490 | 5.571 | 6.979 |
| 8192 | 10.982 | 11.122 | 11.518 |

### Batch Throughput

16 outstanding batches for 20 seconds.

| Batch size | CMD/s |
| ---: | ---: |
| 1 | 4,482 |
| 16 | 65,688 |
| 32 | 122,257 |
| 64 | 210,430 |
| 128 | 328,912 |
| 256 | 453,597 |
| 512 | 565,658 |
| 1024 | 650,402 |
| 2048 | 688,926 |
| 4096 | 702,570 |
| 8192 | 719,595 |
