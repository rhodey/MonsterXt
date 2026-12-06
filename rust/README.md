# MonsterXt

[MonsterXt](https://github.com/rhodey/MonsterXt) for Rust lives here.

MonsterXt is architected around 4 processes: Gate, Proc A/B, Apply and `send` and `localSend` for IPC.

This design lends itself to a very literal JS-to-Rust port with one current-thread Tokio loop per process.

IPC on linux uses [shmem-ipc](https://github.com/diwic/shmem-ipc). IPC on macOS uses [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2).

## Tests

```sh
export WASI_SDK_PATH=/path/to/wasi-sdk-34.0
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
./example1/entry.sh
./example2/entry.sh
python3 test/supervised_fault_smoke.py --no-build
```

## Bench

[bench/README.md](/rust/bench/README.md) (complete)

#### Latency (p95)

| Batch size | Clock off | Clock on |
| ---: | ---: | ---: |
| 1 | 0.371ms | 0.373ms |
| 256 | 0.939ms | 0.941ms |
| 512 | 1.487ms | 1.476ms |
| 1024 | 2.587ms | 2.572ms |

#### Throughput

| Batch size | Clock off | Clock on |
| ---: | ---: | ---: |
| 1 | 3,731/s | 3,708/s |
| 256 | 302,955/s | 302,568/s |
| 512 | 353,425/s | 356,181/s |
| 1024 | 390,449/s | 393,901/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
