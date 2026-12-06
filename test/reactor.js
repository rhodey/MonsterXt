import test from 'tape'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { createReactor, MonsterApply } from '../src/apply.js'
import * as util from '../src/util.js'
import * as wire from '../src/wire.js'
import { rpcId } from './fixtures/rpc-id.js'

const encode = value => {
  const bytes = Buffer.alloc(8)
  bytes.writeBigUInt64LE(value)
  return bytes
}

test('WASI SDK C reactor returns uint64 buffers and resumes from independent snapshots', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'monsterxt-reactor-'))
  let apply
  try {
    const build = fileURLToPath(new URL('../wasm/build.sh', import.meta.url))
    const output = join(directory, 'step.wasm')
    execFileSync(build, [output])
    const bytes = readFileSync(output)
    const module = new WebAssembly.Module(bytes)
    const donor = createReactor(module)
    donor.init()
    t.deepEqual(donor.step(Buffer.alloc(0), 1n, 0), encode(0n))
    const maximum = (1n << 64n) - 1n
    const sample = Buffer.alloc(10, 0xaa).subarray(1, 9)
    sample.writeBigUInt64LE(maximum - 1n)
    const first = donor.step(sample, 1n, 1)
    t.ok(Buffer.isBuffer(first))
    t.equal(first.readBigUInt64LE(), maximum - 1n, 'uint64 result retains precision beyond JS Number')
    const image = donor.snapshot()
    sample.writeBigUInt64LE(5n)
    t.deepEqual(donor.step(sample, 1n, 2), encode(3n), 'sum wraps at uint64 width')
    t.equal(first.readBigUInt64LE(), maximum - 1n, 'later step does not change earlier result bytes')
    const target = createReactor(module)
    target.init()
    t.throws(() => target.swap(image.subarray(1)), /snapshot length/)
    target.swap(image)
    image.fill(0)
    t.deepEqual(target.step(Buffer.alloc(0), (1n << 53n) + 1n, 0), encode(maximum - 1n))
    t.deepEqual(target.step(sample, 1n, 2), encode(3n))
    t.deepEqual(target.snapshot(), donor.snapshot())
    const samples = [maximum - 1n, 5n]
    const batch = [(1n << 53n) + 3n, 7n, 11n, 13n, 17n, 19n, 23n, 29n]
    for (const [idx, value] of batch.entries()) {
      samples.push(value)
      const expected = BigInt.asUintN(64, samples.slice(-8).reduce((sum, next) => sum + next, 0n))
      t.deepEqual(donor.step(encode(value), 3n, idx), encode(expected))
      t.deepEqual(target.step(encode(value), 3n, idx), encode(expected))
      t.deepEqual(target.snapshot(), donor.snapshot(), 'restored ring remains byte identical')
    }
    t.deepEqual(target.step(Buffer.alloc(0), 1n, 0), encode(0n), 'first step resets prior sample state')
    t.throws(() => target.step(Buffer.alloc(9), 3n, 0), /input exceeds guest buffer capacity/)
    t.throws(() => target.step(Buffer.alloc(1), 3n, 0), WebAssembly.RuntimeError)
    const replies = []
    apply = new MonsterApply('a', (to, frame) => replies.push(wire.decodeFrame(frame)), bytes)
    const receive = message => apply.onReceive(wire.encodeFrame(message), 'gate')
    await receive({ type: 'hello', cid: rpcId('hello'), seed: Buffer.alloc(16, 1), memberNonce: rpcId('nonce') })
    await receive({ type: 'open', cid: rpcId('open') })
    t.deepEqual(replies.at(-1).moduleHash, util.hash(bytes))
    const large = (1n << 53n) + 3n
    await receive({ type: 'execute', cid: rpcId('execute'), run: rpcId('run'),
      seq: 1n, tickCount: 1n, entryHash: util.hash(sample).subarray(0, util.CMD_CHK_BYTES), items: [sample, Buffer.alloc(0), encode(large)] })
    t.deepEqual(replies.at(-1).outcomes, [[0, encode(5n)], [0, encode(5n)], [0, encode(large + 5n)]])
  } finally {
    await apply?.close()
    rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})
