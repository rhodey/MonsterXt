import test from 'tape'
import { MonsterApply } from '../src/apply.js'
import * as Err from '../src/error.js'
import * as util from '../src/util.js'
import * as utilm from '../src/utilm.js'
import * as wire from '../src/wire.js'
import { rpcId } from './fixtures/rpc-id.js'

const run = '1111111111111111'
const moduleHash = util.hash(Buffer.from('test guest'))
const output = value => {
  const bytes = Buffer.alloc(4)
  bytes.writeUInt32LE(value)
  return bytes
}

function guestFactory(calls, fail = null) {
  return () => {
    const ram = Buffer.alloc(8)
    return {
      init() { ram.fill(0) },
      step(input, seq, idx) {
        calls.push({ input: Buffer.from(input), seq, idx })
        const value = ram.readUInt32LE() + (input[0] ?? 0)
        ram.writeUInt32LE(value >>> 0)
        if (fail && fail(input)) { throw new WebAssembly.RuntimeError('test trap') }
        return Buffer.from(ram.subarray(0, 4))
      },
      snapshot() { return Buffer.from(ram) },
      swap(image) {
        if (image.length !== ram.length) { throw new Error('RAM size mismatch') }
        image.copy(ram)
      },
    }
  }
}

async function fixture(fail = null) {
  const replies = []
  const errors = []
  const warnings = []
  const calls = []
  const apply = new MonsterApply('a', (to, frame) => replies.push(wire.decodeFrame(frame)),
    guestFactory(calls, fail), { moduleHash })
  apply.on('error', err => errors.push(err))
  apply.on('warn', err => warnings.push(err))
  let count = 0
  const request = async (message, from = 'gate') => {
    const msg = { cid: rpcId(`request-${++count}`), ...message }
    await apply.onReceive(wire.encodeFrame(msg), from)
    return replies.find(reply => reply.cid === msg.cid)
  }
  await request({ type: 'hello', seed: Buffer.alloc(16, 1) })
  const wasmId = await request({ type: 'open' })
  const execute = (seq, tickCount, items, extra = {}) => request({
    type: 'execute', run, seq, tickCount, entryHash: util.hash(Buffer.from(String(seq))).subarray(0, util.CMD_CHK_BYTES), items, ...extra,
  })
  return { apply, request, execute, replies, errors, warnings, calls, wasmId }
}

test('Apply executes without entry terms and hashes its final RAM and outcomes', async t => {
  const f = await fixture()
  try {
    t.deepEqual(f.wasmId.moduleHash, moduleHash)
    t.deepEqual(f.wasmId.ramHash, util.hash(Buffer.alloc(8)))
    const reply = await f.execute(1n, 1n, [Buffer.from([2]), Buffer.alloc(0), Buffer.from([3])])
    t.deepEqual(reply.outcomes, [[0, output(2)], [0, output(2)], [0, output(5)]])
    t.deepEqual(f.calls.map(({ seq, idx }) => [seq, idx]), [[1n, 0], [1n, 1], [1n, 2]])
    t.deepEqual(reply.ramHash, util.hash(f.apply.guest.snapshot()))
    t.deepEqual(reply.receipt.local_digest, utilm.digestCmd(run, 1n, moduleHash, reply.ramHash, reply.outcomes))
    t.deepEqual(reply.receipt.entry_hash, util.hash(Buffer.from('1')).subarray(0, util.CMD_CHK_BYTES))
    const seq = (1n << 53n) + 1n
    const next = await f.execute(seq, 3n, [Buffer.from([4])])
    t.deepEqual(next.outcomes, [[0, output(9)]], 'SYNC gaps do not require executing another step')
    t.deepEqual(f.calls.at(-1), { input: Buffer.from([4]), seq, idx: 0 })
    t.deepEqual(f.errors, [])
  } finally { await f.apply.close() }
  t.end()
})

test('Apply keeps one run per startup and rejects another run before guest execution', async t => {
  const f = await fixture()
  try {
    const guest = f.apply.guest
    await f.execute(1n, 1n, [Buffer.from([5])])
    const reply = await f.execute(3n, 2n, [Buffer.from([2])], { run: '2222222222222222' })
    t.equal(reply.type, 'err')
    t.equal(reply.code, Err.MONSTER_ILLEGAL)
    t.equal(f.calls.length, 1, 'the new run does not execute')
    t.deepEqual(f.calls[0], { input: Buffer.from([5]), seq: 1n, idx: 0 })
    t.equal(guest.snapshot().readUInt32LE(), 5, 'a different run cannot reset guest RAM')
    t.notOk(f.apply.isOpen)
  } finally { await f.apply.close() }
  t.end()
})

test('Apply rejects a non-buffer guest result before acknowledging the batch', async t => {
  const f = await fixture()
  f.apply.guest.step = () => 7
  const reply = await f.execute(1n, 1n, [Buffer.alloc(0)])
  t.equal(reply.type, 'err')
  t.equal(reply.code, Err.APPLY_ERROR)
  t.notOk(f.apply.isOpen)
  await f.apply.close()
  t.end()
})

for (const duplicate of ['tick', 'seq']) {
  test(`Apply rejects a repeated execution ${duplicate} without repeating guest work`, async t => {
    const f = await fixture()
    await f.execute(1n, 1n, [Buffer.from([2])])
    const reply = await f.execute(duplicate === 'seq' ? 1n : 3n,
      duplicate === 'tick' ? 1n : 2n, [Buffer.from([3])])
    t.equal(reply.type, 'err')
    t.equal(f.errors[0].code, Err.MONSTER_ILLEGAL)
    t.equal(f.calls.length, 1)
    t.notOk(f.apply.isOpen)
    await f.apply.close()
    t.end()
  })
}

test('A trap after an earlier batch item sends one error and discards the instance', async t => {
  const f = await fixture(input => input[0] === 7)
  const reply = await f.execute(1n, 1n, [Buffer.from([2]), Buffer.from([7]), Buffer.from([4])])
  t.equal(reply.type, 'err')
  t.equal(reply.code, Err.APPLY_ERROR)
  t.equal(reply.tickCount, 1n)
  t.equal(reply.seq, 1n)
  t.equal(f.calls.length, 2, 'no steps follow the trap')
  t.equal(reply.outcomes, undefined, 'a trap produces no item outcomes')
  t.equal(reply.receipt, undefined, 'a trap produces no successful batch receipt')
  t.equal(f.errors.length, 1)
  await f.apply.close()
  t.equal(f.apply.guest, null)
  t.end()
})

test('RAM pin remains stable during later execution and restores into a fresh target', async t => {
  const donor = await fixture()
  const target = await fixture()
  try {
    await donor.execute(1n, 1n, [Buffer.from([3])])
    const pin = await donor.request({ type: 'repair_ram_pin', run, seq: 3n })
    t.equal(pin.size, 8)
    await donor.execute(4n, 4n, [Buffer.from([9])])
    const repeat = await donor.request({ type: 'repair_ram_pin', run, seq: 3n })
    t.deepEqual(repeat.ramHash, pin.ramHash, 'retry refers to the captured image')
    const chunks = []
    for (const offset of [0, 4]) {
      const reply = await donor.request({ type: 'repair_ram_read', run, seq: 3n, offset, length: 4 })
      chunks.push(reply.data)
    }
    const image = Buffer.concat(chunks)
    t.equal(image.readUInt32LE(), 3)
    for (const offset of [0, 4]) {
      const staged = await target.request({ type: 'repair_ram_stage', run, seq: 3n,
        checkpointDigest: utilm.digestCheckpoint(run, 3n, moduleHash, pin.ramHash), size: image.length, offset,
        data: image.subarray(offset, offset + 4) })
      t.equal(staged.offset, offset, 'each bounded chunk is staged independently')
    }
    const installed = await target.request({ type: 'repair_ram_install', run, seq: 3n,
      checkpointDigest: utilm.digestCheckpoint(run, 3n, moduleHash, pin.ramHash) })
    t.deepEqual(installed.ramHash, pin.ramHash)
    t.equal(target.apply._staging, null, 'completed installation releases its transfer buffer')
    image.fill(0)
    const reply = await target.execute(4n, 2n, [Buffer.from([9])])
    t.deepEqual(reply.outcomes, [[0, output(12)]])
    t.deepEqual(target.calls[0], { input: Buffer.from([9]), seq: 4n, idx: 0 })
    t.deepEqual(target.apply.guest.snapshot(), donor.apply.guest.snapshot())
    await donor.request({ type: 'repair_ram_release', run, seq: 2n })
    t.ok(donor.apply._snapshot, 'late release preserves a different marker')
    await donor.request({ type: 'repair_ram_release', run, seq: 3n })
    t.equal(donor.apply._snapshot, null)
    t.deepEqual(donor.errors, [])
  } finally { await donor.apply.close(); await target.apply.close() }
  t.end()
})

test('frozen RAM reads and release proceed while an async step changes live RAM', async t => {
  const f = await fixture()
  let resume
  try {
    await f.execute(1n, 1n, [Buffer.from([3])])
    const pin = await f.request({ type: 'repair_ram_pin', run, seq: 2n })
    const step = f.apply.guest.step
    let started
    const executing = new Promise(resolve => { started = resolve })
    f.apply.guest.step = (input, seq, idx) => {
      const result = step(input, seq, idx)
      started()
      return new Promise(resolve => { resume = () => resolve(result) })
    }
    const execution = f.execute(3n, 3n, [Buffer.from([9])])
    await executing
    t.equal(f.apply.guest.snapshot().readUInt32LE(), 12, 'the pending step has changed live RAM')
    const read = await f.request({ type: 'repair_ram_read', run, seq: 2n, offset: 0, length: 8 })
    t.equal(read.type, 'ack')
    t.equal(read.data?.readUInt32LE(), 3, 'the reader sees the frozen checkpoint')
    if (read.data) t.deepEqual(util.hash(read.data), pin.ramHash)
    const released = await f.request({ type: 'repair_ram_release', run, seq: 2n })
    t.equal(released.type, 'ack')
    t.equal(f.apply._snapshot, null, 'release frees the snapshot during execution')
    resume()
    const completed = await execution
    t.deepEqual(completed?.outcomes, [[0, output(12)]], 'the command completes normally')
    t.ok(f.apply.isOpen)
    t.deepEqual(f.errors, [])
  } finally { resume?.(); await f.apply.close() }
  t.end()
})

for (const operation of ['pin', 'stage', 'install']) {
  test(`RAM ${operation} still requires an idle Apply instance`, async t => {
    const f = await fixture()
    try {
      await f.execute(1n, 1n, [Buffer.from([3])])
      const execution = f.execute(3n, 3n, [Buffer.from([9])])
      const reply = await f.request({ type: `repair_ram_${operation}`, run, seq: 4n,
        checkpointDigest: utilm.digestCheckpoint(run, 3n, moduleHash, util.hash(Buffer.alloc(8))), size: 8, offset: 0, data: Buffer.alloc(8) })
      await execution
      t.equal(reply.type, 'err')
      t.equal(reply.code, Err.MONSTER_ILLEGAL)
      t.equal(reply.message, 'Apply is already executing')
      t.equal(f.calls.length, 1, 'queued execution did not touch the guest after the fatal error')
      t.notOk(f.apply.isOpen)
    } finally { await f.apply.close() }
    t.end()
  })
}

test('RAM installation validates the restored image and module', async t => {
  for (const wrong of ['image', 'module']) {
    const f = await fixture()
    const message = { type: 'repair_ram_stage', run, seq: 3n,
      checkpointDigest: utilm.digestCheckpoint(run, 3n, moduleHash, util.hash(Buffer.alloc(8))), size: 8, offset: 0, data: Buffer.alloc(8) }
    if (wrong === 'image') { message.data[0] = 1 }
    else { message.checkpointDigest = utilm.digestCheckpoint(run, 3n, Buffer.alloc(16), util.hash(message.data)) }
    const staged = await f.request(message)
    t.equal(staged.type, 'ack', 'incoming bytes are not hashed during transfer')
    const reply = await f.request({ type: 'repair_ram_install', run, seq: 3n,
      checkpointDigest: message.checkpointDigest })
    t.equal(reply.type, 'err', `${wrong} disagreement rejects installation`)
    t.notOk(f.apply.isOpen)
    await f.apply.close()
  }
  t.end()
})

test('RAM installation requires every staged byte before restoring guest state', async t => {
  const f = await fixture()
  await f.request({ type: 'repair_ram_stage', run, seq: 3n,
    checkpointDigest: utilm.digestCheckpoint(run, 3n, moduleHash, util.hash(Buffer.alloc(8))), size: 8, offset: 0, data: Buffer.alloc(4) })
  const reply = await f.request({ type: 'repair_ram_install', run, seq: 3n,
    checkpointDigest: utilm.digestCheckpoint(run, 3n, moduleHash, util.hash(Buffer.alloc(8))) })
  t.equal(reply.type, 'err')
  t.equal(reply.code, Err.MONSTER_ILLEGAL)
  await f.apply.close()
  t.equal(f.apply._staging, null, 'shutdown releases an incomplete transfer')
  t.end()
})

test('Apply rejects wrong local senders and corrupt frames using Ft diagnostics', async t => {
  const f = await fixture()
  await f.request({ type: 'execute' }, 'procA')
  t.equal(f.warnings[0].code, Err.RPC_ILLEGAL)
  t.ok(f.apply.isOpen)
  const frame = wire.encodeFrame({ type: 'close', cid: rpcId('close') })
  frame[frame.length - 1] ^= 1
  await f.apply.onReceive(frame, 'gate')
  t.equal(f.errors[0].code, Err.FRAME_CORRUPT)
  t.notOk(f.apply.isOpen)
  await f.apply.close()
  t.end()
})

test('Apply rejects repair_ram_stage whose size differs from guest memory before allocating', async t => {
  const f = await fixture()
  const reply = await f.request({
    type: 'repair_ram_stage',
    run: 'a'.repeat(16),
    seq: 1n,
    checkpointDigest: Buffer.alloc(16, 1),
    size: 1024 * 1024 * 1024,
    offset: 0,
    data: Buffer.from('x'),
  })
  t.equal(reply.type, 'err')
  t.equal(reply.code, Err.MONSTER_ILLEGAL)
  t.equal(f.apply._staging, null, 'no staging buffer allocated for mismatched guest size')
  await f.apply.close()
  t.end()
})

test('Apply allows fresh repair_ram_pin before first execute, offset-0 stage retry, and rejects digest mismatch on continuation', async t => {
  // Fresh pin before any execute binds _run instead of crashing with RAM checkpoint run differs.
  const donor = await fixture()
  try {
    const pin = await donor.request({ type: 'repair_ram_pin', run, seq: 2n })
    t.equal(pin.type, 'ack', 'fresh Apply accepts repair_ram_pin before first execute')
    t.equal(donor.apply._run, run, 'repair_ram_pin binds run')
    const wrongRun = await donor.request({ type: 'repair_ram_pin', run: 'b'.repeat(16), seq: 3n })
    t.equal(wrongRun.type, 'err')
    t.equal(wrongRun.code, Err.MONSTER_ILLEGAL)
  } finally { await donor.apply.close() }

  // Stage retry from offset 0 for same (run, seq, digest) resets cleanly; mismatched continuation digest is rejected.
  const target = await fixture()
  try {
    const digestA = utilm.digestCheckpoint(run, 3n, moduleHash, util.hash(Buffer.alloc(8)))
    const digestB = Buffer.alloc(16, 0xee)
    const first = await target.request({
      type: 'repair_ram_stage', run, seq: 3n, checkpointDigest: digestA, size: 8, offset: 0, data: Buffer.alloc(4, 1),
    })
    t.equal(first.type, 'ack')
    const retry = await target.request({
      type: 'repair_ram_stage', run, seq: 3n, checkpointDigest: digestA, size: 8, offset: 0, data: Buffer.alloc(4, 2),
    })
    t.equal(retry.type, 'ack', 'retrying stage from offset 0 resets cleanly')
    const badCont = await target.request({
      type: 'repair_ram_stage', run, seq: 3n, checkpointDigest: digestB, size: 8, offset: 4, data: Buffer.alloc(4, 3),
    })
    t.equal(badCont.type, 'err', 'continuation chunk with different checkpointDigest is rejected')
    t.equal(badCont.code, Err.MONSTER_ILLEGAL)
  } finally { await target.apply.close() }

  // Synchronous localSend error on err reply does not mask primary fatal error.
  const trap = await fixture()
  try {
    trap.apply.guest.step = () => { throw new Error('guest trap boom') }
    trap.apply._localSend = () => { throw new Error('sync send boom') }
    await trap.apply.onReceive(wire.encodeFrame({
      type: 'execute', cid: rpcId('trap'), run, tickCount: 1n, seq: 1n,
      entryHash: Buffer.alloc(16, 1), items: [Buffer.from([1])],
    }), 'gate')
    t.equal(trap.apply._fatalError?.code, Err.APPLY_ERROR, 'primary trap error is preserved over sync send failure')
    t.match(trap.apply._fatalError?.message, /guest trap boom/)
  } finally { await trap.apply.close() }
  t.end()
})
