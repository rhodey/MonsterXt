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

| Batch size | Latency (p95 ms) | Throughput (CMD/s) |
| ---: | ---: | ---: |
| 1 | 0.373 | 3,708 |
| 256 | 0.941 | 302,568 |
| 512 | 1.476 | 356,181 |
| 1024 | 2.572 | 393,901 |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
