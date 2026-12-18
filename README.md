# MonsterXt

MonsterXt is [MonsterFt](https://github.com/rhodey/MonsterFt) with RAM instead
of SQLite. Your drone autopilot (example) compiles from C to WASM and at each
step MonsterXt checks that the WASM-owned memory is identical. Like MonsterFt
a cluster of 3 nodes needs 2 to agree and nodes that disagree are repaired online.

MonsterXt works with RAM meaning that it is a match for applications which can
tolerate starting from fresh after eg power-off. Your app AKA C function will be
called with `seq == 1 && idx == 0` at the right times. [MonsterFt Modeling](https://github.com/rhodey/MonsterFt/blob/main/MODEL.md) and [MonsterXt Modeling](MODEL.md)
report error rates of 1 in 100 Billion server-years 🚨!! Watch live!

<a href="https://www.youtube.com/@americansmeagol/live">
  <img src="https://lock.host/assets/demo-thumb.jpg" alt="Watch the 24/7 live demo" width="600">
</a>

## Minimal example

Create at least three nodes with the same membership IDs:

```js
import { Gate, MonsterProc, MonsterApply } from 'monsterxt'
import { readFileSync } from 'node:fs'

const wasm = readFileSync('target/step.wasm')
const nodeIds = ['1', '2', '3']
const nodesById = new Map()

function createNode(id) {
  const send = (to, frame) => nodesById.get(to).onReceive(frame)

  const local = new Map()
  const localSend = (from) => (to, frame) => local.get(to).onReceive(frame, from)

  const gate = new Gate(id, nodeIds, send, localSend('gate'))
  local.set('gate', gate)

  for (const role of ['procA', 'procB']) {
    local.set(role, new MonsterProc(role, id, nodeIds, localSend(role)))
  }
  local.set('apply', new MonsterApply(id, localSend('apply'), wasm))

  nodesById.set(id, gate)
  return gate
}

const nodes = nodeIds.map(createNode)
await Promise.all(nodes.map(node => node.open()))
await Promise.all(nodes.map(node => node.awaitLeader()))

for (const sample of [1n, 2n]) {
  const input = Buffer.alloc(8)
  input.writeBigUInt64LE(sample)
  const [run, seq, value] = await nodes[0].append(input)
  console.log(run, seq, value.readBigUInt64LE()) // 1n, then 3n
}
```

[wasm/step.c](wasm/step.c) implements a rolling sum with an `8` item window and
so append `1` then `2` gives `3`. `send(to, frame)` and `localSend(to, frame)`
allow MonsterXt to be transport agnostic. send must be ordered but is allowed to be
lossy. localSend must be ordered and reliable. frame is Buffer for both. See
[example2/](example2/) for a demo using TCP between nodes and Unix Domain Sockets
between local processes.

### C/WASM rules

Your C code supplies three functions:

```c
uint8_t *input_buffer(uint32_t len);
uint32_t step(const uint8_t *input, uint32_t len, uint64_t seq, uint32_t idx);
uint8_t *output_buffer(void);
```

- `input_buffer(len)` returns writable space for the input. Apply copies bytes there
  then calls `step`.
- `step` returns the output length in bytes. Apply copies that many bytes from
  `output_buffer()`.
- The application defines both encodings and can return an error code as encoded
  output.
- Put observations such as timestamps or sensor readings into inputs.

### Commands

```js
const [run, seq, value] = await gate.append(buffer)
const [batchRun, batchSeq, batchValues] = await gate.appendBatch(buffers)
```

Commands (buffers) may be appended through any node (gate). Run identifies a
unique sequence starting at 1. Seq increments for every append or appendBatch.
Batches share a Seq and idx is used for inner-batch identity. Value is the output
buffer and batchValues is an array of output buffers.

```js
const nowNs = gate.now() // run-relative nanoseconds
const tsNs = gate.sample(buffer) // auto stamp with now() and send to leader
const [run, entries] = gate.samples() ?? [] // leader: [run, [[from, tsNs, buffer], ...]]
```

now(), sample(), and samples() provide a pattern for forwarding sensor readings
as buffers onto the leader who can encode them and append or appendBatch as they
please. A clock sync protocol is running in the background to auto stamp the
samples/buffers.

Useful public state includes `.id`, `.state`, and `.isOpen`. Public events
include `change`, `warn`, and `error`.

### Retention, Repair

MonsterXt can be configured to limit growth of the Raft log to target limits
and this is called retention. MonsterXt also detects when nodes in a cluster
disagree and then queues repair.

```js
// library defaults
const opts = {
  keepTarget: 500,
  keepTrigger: 1_000,
  repairPages: 128,
  repairTimeout: 10_000,
}
const proc = new MonsterProc(
  'procA', id, nodeIds, localSend, opts
)
```

At `keepTrigger` applied log entries, retention prunes back to `keepTarget`.
`repairPages` limits Raft log pages per RPC and sets the RAM RPC size in units
of 4,096 bytes. The defaults equate to 512 KiB of RAM per repair RPC and a 10-second
repair deadline. Size retention so the target can catch up after repair.

### Examples

- [example1/](example1/): in-process MonsterXt cluster.
- [example2/](example2/): supervised child processes, Unix sockets, and TCP.

```sh
export WASI_SDK_PATH=/you/need/wasi
./example1/entry.sh
./example2/entry.sh
```

### Roadmap

MonsterXt is targeting survival of cosmic radiation and hardware faults and
in this way it is similar to [MonsterFt](https://github.com/rhodey/MonsterFt).
The difference is that an Xt cluster is a good fit for 3 computers sharing 1
location while Ft is often about 3 or more computers far away from each other.
Imagine a medium-sized drone/UAV or an airplane and 3 Raspberry Pi Zero 2w
onboard: they're running the flight control loop on Xt.

### Rust benchmarks

| Batch size | Latency (p95 ms) | Throughput (CMD/s) |
| ---: | ---: | ---: |
| 1 | 0.296 | 4,482 |
| 256 | 0.636 | 453,597 |
| 512 | 0.966 | 565,658 |
| 1024 | 1.628 | 650,402 |

### Collaborations

The work is licensed `AGPL-3.0-only` to encourage collaborations while
leaving open a path for negotiating commercial licenses and support
packages. Write to hello@lock.host for commercial licenses and other inquiries.
Opening GitHub issues is also encouraged.

### Install

The software is on NPM with version `0.9.1`. You'd use [the rust/](rust/)
pretty much in all prod cases but the JS is here for dev/prototype. See
[PRODUCTION.md](PRODUCTION.md) for everything not yet mentioned:

```sh
npm install monsterxt
```

### Copyright

LOCK HOST, INC. 2026.
