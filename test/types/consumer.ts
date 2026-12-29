import { Buffer } from 'node:buffer'
import {
  Gate, MonsterProc, MonsterApply, Supervisor, ErrorCodes,
  createReactor, TcpCluster, UdxRouter, tcpClient, tcpServer, udxClient, udxServer,
} from 'monsterxt'
import type {
  Guest, GuestFactory, ApplyOptions, Send, ProcOptions, GateOptions,
  LocalComponent, ProcRole, SupervisorSetup,
} from 'monsterxt'

const send: Send = (_to, _frame) => Promise.resolve()
const options: GateOptions = { localTimeout: 100, applyTimeout: 200, maxSamples: 64 }
const gate = new Gate('a', ['a', 'b', 'c'], send, send, options)
const nowNs: bigint | null = gate.now()
const sampled: void = gate.sample(Buffer.alloc(0))
const drained: [string, Array<[string, bigint, Buffer, Buffer]>] | null = gate.samples()
void nowNs; void sampled; void drained
const single = gate.append(Buffer.alloc(0))
single.then(result => {
  const [run, seq, value]: [string, bigint, Buffer] = result
  // @ts-expect-error Append results are tuples, not objects.
  void result.value
  return { run, seq, value }
})
gate.appendBatch([Buffer.alloc(0)]).then(result => {
  const [run, seq, values]: [string, bigint, Buffer[]] = result
  void run; void seq
  // @ts-expect-error Batch results are tuples, not objects.
  void result.results
  for (const value of values) {
    const bytes: Buffer = value
    void bytes
    // @ts-expect-error Batch values are raw Buffers, not outcome objects.
    void value.status
  }
})
gate.on('change', status => {
  const run: string | null = status.run
  const seq: bigint = status.seq
  void run; void seq
  // @ts-expect-error Status no longer exposes per-entry commit terms.
  void status.commitTerm
})
gate.on('warn', error => { const code: number | null = error.code; void code })
gate.onReceive(Buffer.alloc(0))
gate.onReceive(Buffer.alloc(0), 'procA')
void gate.awaitEvent('sync', event => event.quorum && event.values !== null)
gate.on('sync', event => {
  const values: Buffer[] | null = event.values
  void values
})
void gate.awaitEvent('clock', run => run.length > 0)
gate.on('clock', run => { const value: string = run; void value })
void gate.awaitLeader()
void gate.drainCmd()
void gate.close()
const procOptions: ProcOptions = { keepTarget: 1000, keepTrigger: 1200, repairPages: 4, repairTimeout: 1000, clockSyncInterval: 250 }
const proc = new MonsterProc('procA', 'a', ['a', 'b', 'c'], send, procOptions)
proc.onReceive(Buffer.alloc(0), 'gate')
proc.close()
const guest: Guest = {
  init() {}, step(_input, seq, idx) { return Buffer.from([seq === 1n && idx === 0 ? 1 : 2]) },
  snapshot() { return Buffer.alloc(8) }, swap(_image) {},
}
const factory: GuestFactory = () => guest
const applyOptions: ApplyOptions = { moduleHash: Buffer.alloc(16) }
const apply = new MonsterApply('a', send, factory, applyOptions)
new MonsterApply('a', send, Buffer.alloc(0))
const reactor: Guest = createReactor(new WebAssembly.Module(Buffer.alloc(0)))
void reactor
void apply.onReceive(Buffer.alloc(0), 'gate')
void apply.close()
const local = new UdxRouter(['procA', 'procB', 'apply'])
local.on('message', (role, frame) => gate.onReceive(frame, role))
const peers = new TcpCluster('a', {
  a: { host: '127.0.0.1', port: 1000 }, b: { host: '127.0.0.1', port: 1001 },
})
peers.on('message', frame => gate.onReceive(frame))
void peers.send('b', Buffer.alloc(0))
void tcpClient(1000, '127.0.0.1')
void tcpServer(0, (connection, _frame) => connection.write(Buffer.alloc(0)), () => {})
void udxClient('/tmp/test.sock')
void udxServer('/tmp/test.sock', connection => connection.write(Buffer.alloc(0)), () => {})
const setup: SupervisorSetup = {
  gate,
  children: { procA: { file: 'a.js' }, procB: { file: new URL('file:///b.js') }, apply: { file: 'apply.js' } },
  ready(children) { return children.get('apply') },
  stop() {}, cleanup() { return local.close() },
}
const supervisor = new Supervisor(() => setup, { restartDelay: 5 })
supervisor.on('open', current => { const item: Gate = current; void item })
void supervisor.open()
void supervisor.close(true)
void supervisor.drainCmd()
const role: ProcRole = 'procB'
const component: LocalComponent = 'apply'
void role; void component; void ErrorCodes

// @ts-expect-error awaitLeader has no commit mode.
void gate.awaitLeader(true)
// @ts-expect-error Gate no longer exposes commitTerm.
void gate.commitTerm
// @ts-expect-error Commands are Buffers.
gate.append('command')
// @ts-expect-error Batches contain Buffers.
gate.appendBatch([1])
// @ts-expect-error The two-Proc node has no Proc C.
new MonsterProc('procC', 'a', ['a', 'b', 'c'], send)
// @ts-expect-error Factories return the four-method guest interface.
new MonsterApply('a', send, () => ({ init() {} }))
// @ts-expect-error Step results are Buffers.
const invalidGuest: Guest = { ...guest, step() { return 1 } }
// @ts-expect-error Startup uses a setup callback.
new Supervisor({ id: 'a' })
// @ts-expect-error Millisecond options are numeric.
new Gate('a', ['a', 'b', 'c'], send, send, { applyTimeout: '100' })
// @ts-expect-error Samples are Buffers.
gate.sample('sensor')
// @ts-expect-error Sample limits are numeric.
new Gate('a', ['a', 'b', 'c'], send, send, { maxSamples: '10' })
// @ts-expect-error clockSyncInterval moved to ProcOptions.
new Gate('a', ['a', 'b', 'c'], send, send, { clockSyncInterval: 250 })
// @ts-expect-error sample() is fire-and-forget void.
const invalidSampleReturn: bigint | null = gate.sample(Buffer.alloc(0))
void invalidSampleReturn
// @ts-expect-error iterStepSize has been removed from ProcOptions.
new MonsterProc('procA', 'a', ['a', 'b', 'c'], send, { iterStepSize: 128 })
