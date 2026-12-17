import { CMD_CHK_BYTES } from '../src/util.js'
import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import { Gate } from '../src/gate.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'
import * as wirePeer from '../src/wire-peer.js'
import * as utilm from '../src/utilm.js'
const { isInputType } = utilm

const procs = ['procA', 'procB']
const contribution = (role, payload) => wire.checksum(payload)
const frame = (payload) => wire.framePayload(payload, wire.checksum(payload))
const votePayload = (from, to) => wirePeer.encodePeer({ to, message: {
  type: 'vote_request', from, term: 1n, cid: 1n, run: null,
} })
const immediate = () => new Promise((resolve) => setImmediate(resolve))
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const status = (fields = {}) => ({
  state: 'leader', leader: 'a', run: 'a'.repeat(16), term: 1n, seq: 3n,
  commitSeq: 3n, followers: ['b'], ...fields,
})
const execution = (cid, tickCount = 2n) => ({
  type: 'execute', run: 'a'.repeat(16), cid, tickCount, seq: 1n,
  entryHash: Buffer.alloc(CMD_CHK_BYTES), items: [Buffer.from('work')], matchIndex: [0n, 0n, 0n],
})
const executionReply = (message) => ({
  type: 'ack', cid: message.cid, tickCount: message.tickCount,
  receipt: { seq: message.seq, entry_hash: message.entryHash, local_digest: Buffer.alloc(CMD_CHK_BYTES) },
  outcomes: message.items?.map(() => [0, Buffer.from('ok')]) ?? [],
})

function harness(options = {}) {
  const requests = []
  const sent = []
  const errors = []
  const warnings = []
  let gate
  const reply = (from, message) => gate.onReceive(wire.encodeFrame(message), from)
  const complete = (from, input, outputs = []) => reply(from, {
    type: 'ack', cid: input.cid, tickCount: input.tickCount,
    outputs: from === 'procA' ? outputs : outputs.map((output) => contribution(from, output)),
  })
  const localSend = (to, frame) => {
    const decoded = wire.decodeFrame(frame)
    const message = decoded.to === 'apply' ? decoded.message : decoded
    requests.push({ to, message, frame })
    if (options.local?.({ to, message, frame, reply, complete })) { return }
    if (message.type === 'hello' && procs.includes(to)) {
      reply(to, { type: 'ack', cid: message.cid, appendTimeout: options.appendTimeout ?? 1_500 })
    } else if (message.type === 'open' && to === 'apply') {
      reply(to, { type: 'ack', cid: message.cid, moduleHash: Buffer.alloc(16), ramHash: Buffer.alloc(16) })
    } else if (message.type === 'capture') {
      reply(to, {
        type: 'ack', cid: message.cid,
        selection: { state: Buffer.alloc(16), receipt: Buffer.alloc(16), donor: 'procA' },
      })
    } else if (message.type === 'reconcile') {
      reply(to, { type: 'ack', cid: message.cid, state: Buffer.alloc(16) })
    } else if (message.type === 'ready') {
      reply(to, { type: 'ack', cid: message.cid, pageCount: 4 })
    } else if (isInputType(message.type)) {
      complete(to, message, options.outputs?.(message) ?? [])
    } else {
      reply(to, { type: 'ack', cid: message.cid })
    }
  }
  gate = new Gate(options.id ?? 'a', options.nodes ?? ['a', 'b', 'c'], (to, frame) => {
    sent.push({ to, frame })
    return options.send?.(to, frame)
  }, localSend, {
    tickInterval: 10_000, localTimeout: 250, applyTimeout: 250,
    ...options.opts,
  })
  gate.on('error', (err) => errors.push(err))
  gate.on('warn', (err) => warnings.push(err))
  return { gate, requests, sent, errors, warnings, reply, complete }
}

const client = (input, values = input.items.map((buf) => [0, Buffer.from(buf)])) =>
  wire.encodePayload({
    to: 'gate', message: { type: 'ack', run: 'a'.repeat(16), clientId: input.clientId, cmdSeq: 3n, results: values },
  })

const fence = (code = Err.REPAIR_NO_QUORUM) => wire.encodePayload({
  to: 'gate', message: { type: 'fence', code },
})

test('Gate defaults Apply timeout to twice Proc appendTimeout and permits an override', async (t) => {
  for (const applyTimeout of [undefined, 12_000]) {
    const h = harness({ appendTimeout: 2_300, opts: { applyTimeout } })
    try {
      t.equal(h.gate.applyTimeout, applyTimeout ?? null, 'omitted timeout is unresolved before startup')
      await h.gate.open()
      t.equal(h.gate.applyTimeout, applyTimeout ?? 4_600,
        'startup resolves the default without changing an explicit override')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate requires local agreement on appendTimeout before opening databases', async (t) => {
  const h = harness({ local({ to, message, reply }) {
    if (to !== 'procB' || message.type !== 'hello') { return false }
    reply(to, { type: 'ack', cid: message.cid, appendTimeout: 2_000 })
    return true
  } })
  try {
    await assert.rejects(h.gate.open(), { code: Err.LOCAL_DISAGREE })
    t.notOk(h.requests.some(({ message }) => message.type === 'open'),
      'disagreeing deadlines cannot select runtime settings or open a database')
    t.equal(h.errors[0].code, Err.LOCAL_DISAGREE)
  } finally { await h.gate.close() }
  t.end()
})

test('Gate sends each ordered operation directly in its type field', async (t) => {
  const remote = frame(votePayload('b', 'a'))
  const h = harness({
    opts: { tickInterval: 2 },
    local({ to, message, reply }) {
      if (message.type !== 'execute') { return false }
      reply(to, executionReply(message))
      return true
    },
    outputs(input) {
      if (input.type === 'append') {
        return [wire.encodePayload({ to: 'apply', message: execution(rpcId('operation-type'), input.tickCount) }), client(input)]
      }
      if (input.type === 'drain') {
        return [wire.encodePayload({ to: 'gate', message: { type: 'ack', clientId: input.clientId } })]
      }
      return []
    },
  })
  try {
    await h.gate.open()
    t.deepEqual(await h.gate.append(Buffer.from('work')), ['a'.repeat(16), 3n, Buffer.from('work')])
    h.gate.onReceive(remote)
    await delay(10)
    await h.gate.drainCmd()
    const inputs = h.requests.filter(({ to, message }) => to === 'procA' && isInputType(message.type))
    t.deepEqual([...new Set(inputs.map(({ message }) => message.type))].sort(),
      ['append', 'apply_result', 'cluster_message', 'drain', 'start', 'tick'])
    t.ok(inputs.every(({ message }) => !Object.hasOwn(message, 'kind')), 'ordered frames have no kind field')
    t.ok(inputs.every(({ message }, index) => message.tickCount === BigInt(index + 1)),
      'all operation types share the ordered tick sequence')
    t.deepEqual(inputs.find(({ message }) => message.type === 'cluster_message').message.frame,
      remote, 'cluster message retains the original remote frame')
    const apply = inputs.find(({ message }) => message.type === 'apply_result').message
    t.equal(wire.decodeFrame(apply.frame).type, 'ack', 'Apply completion keeps its own checksummed ACK frame')
    t.deepEqual(h.errors, [])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate duplicate client IDs reject the new call without replacing or queuing it', async (t) => {
  const completions = []
  const h = harness({
    local({ to, message, complete }) {
      if (message.type !== 'append') { return false }
      completions.push(() => complete(to, message, [client(message)]))
      return true
    },
  })
  try {
    await h.gate.open()
    let first
    let duplicate
    const nextClientId = h.gate._nextClientId
    try {
      h.gate._nextClientId = () => rpcId('same-client-id')
      first = h.gate.append(Buffer.from('first'))
      duplicate = h.gate.appendBatch([Buffer.from('duplicate')])
    } finally { h.gate._nextClientId = nextClientId }
    first.catch(() => {})
    await assert.rejects(duplicate, { code: Err.MONSTER_ILLEGAL, message: 'duplicate client id' })
    await immediate()
    t.equal(h.gate._clients.size, 1, 'the original caller remains pending')
    t.deepEqual(h.requests.filter(({ message }) => message.type === 'append')
      .map(({ message }) => message.items[0].toString()), ['first', 'first'],
    'only the original call reaches the two Procs')
    for (const complete of completions) { complete() }
    t.deepEqual(await first, ['a'.repeat(16), 3n, Buffer.from('first')], 'the original caller still receives its result')
    t.equal(h.gate._clients.size, 0)
    t.ok(h.gate.isOpen)
    t.deepEqual(h.errors, [])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate duplicate local CIDs reject the new request without replacing or sending it', async (t) => {
  const h = harness({
    local: ({ message }) => message.type === 'execute',
  })
  try {
    await h.gate.open()
    const message = execution(rpcId('same-local-cid'))
    const first = h.gate._request('apply', message)
    first.catch(() => {})
    const pending = h.gate._requests.get(`apply:${message.cid}`)
    await assert.rejects(h.gate._request('apply', message), {
      code: Err.MONSTER_ILLEGAL, message: 'duplicate local request cid',
    })
    t.equal(h.gate._requests.get(`apply:${message.cid}`), pending,
      'the original request and timeout remain registered')
    t.equal(h.requests.filter(({ message }) => message.type === 'execute').length, 1,
      'the duplicate is never sent')
    t.ok(h.gate.isOpen, 'rejecting the duplicate alone does not stop Gate')
    t.deepEqual(h.errors, [])
    const completion = executionReply(message)
    h.reply('apply', completion)
    t.deepEqual(wire.decodeFrame(await first), completion, 'the original request still receives its reply frame')
    t.equal(h.gate._requests.size, 0)
  } finally { await h.gate.close() }
  t.end()
})

test('Gate repeated open waits for the same startup result', async (t) => {
  for (const finish of ['complete', 'timeout', 'close']) {
    let releaseC
    const h = harness({
      local({ to, message, complete }) {
        if (to !== 'procB' || message.type !== 'start') { return false }
        releaseC = () => complete(to, message)
        return true
      },
    })
    try {
      const opening = h.gate.open().then(() => null, (err) => err)
      await immediate()
      t.equal(typeof releaseC, 'function', `${finish}: final startup completion is held`)
      let settled = false
      const repeated = h.gate.open().then(() => null, (err) => err)
        .then((result) => { settled = true; return result })
      await immediate()
      t.notOk(settled, `${finish}: repeated open remains pending`)
      if (finish === 'complete') { releaseC() }
      if (finish === 'close') { await h.gate.close() }
      const [first, second] = await Promise.all([opening, repeated])
      if (finish === 'complete') {
        t.equal(first, null, 'startup succeeds after both Procs complete')
        await h.gate.open()
      } else {
        t.equal(first.code, finish === 'timeout' ? Err.LOCAL_TIMEOUT : Err.NODE_NOT_OPEN)
      }
      t.equal(second, first, `${finish}: both callers receive the same result`)
      t.equal(h.requests.filter((r) => r.message.type === 'open').length, 3,
        `${finish}: owners are opened only once`)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate assigns monotonic timestamps and counts every ordered input', async (t) => {
  const hrtime = process.hrtime.bigint
  let clock = 10_000_000_000n
  const h = harness({ outputs: (input) => input.type === 'append' ? [client(input)] : [] })
  try {
    process.hrtime.bigint = () => clock
    await h.gate.open()
    clock += 50_000_000n
    await h.gate.append(Buffer.from('second'))
    clock += 100_000_000n
    await h.gate.appendBatch([Buffer.from('third'), Buffer.from('fourth')])
    const a = h.requests.filter((r) => r.to === 'procA' && isInputType(r.message.type))
    t.deepEqual(a.map((r) => r.message.tickCount), [1n, 2n, 3n])
    t.deepEqual(a.map((r) => r.message.timems), [0, 50, 150])
    for (const input of a) {
      t.equal(h.requests.filter((r) => r.message.cid === input.message.cid &&
        r.message.timems === input.message.timems).length, 2, 'fanout shares timestamp')
    }
  } finally {
    process.hrtime.bigint = hrtime
    await h.gate.close()
  }
  t.end()
})

test('Gate fails fatally on monotonic clock regression or upper-bit timems corruption', async (t) => {
  const hrtime = process.hrtime.bigint
  let clock = 20_000_000_000n
  const h1 = harness({ outputs: (input) => input.type === 'append' ? [client(input)] : [] })
  try {
    process.hrtime.bigint = () => clock
    await h1.gate.open()
    clock += 50_000_000n
    await h1.gate.append(Buffer.from('ok'))
    h1.gate.timems += 2 ** 40
    clock += 10_000_000n
    const err = await h1.gate.append(Buffer.from('after-flip')).catch((e) => e)
    t.equal(err.code, Err.MONSTER_ILLEGAL, 'corrupted high timems fails fast instead of freezing')
    t.equal(h1.errors[0].code, Err.MONSTER_ILLEGAL)
    t.notOk(h1.gate.isOpen)
  } finally {
    process.hrtime.bigint = hrtime
    await h1.gate.close()
  }

  const h2 = harness({
    opts: { localTimeout: 200 },
    outputs: (input) => input.type === 'append' ? [client(input)] : [],
  })
  try {
    clock = 30_000_000_000n
    process.hrtime.bigint = () => clock
    await h2.gate.open()
    clock += BigInt(Math.max(10 * h2.gate._appendTimeout, 2 * h2.gate.localTimeout) + 1) * 1_000_000n
    const err = await h2.gate.append(Buffer.from('huge-step')).catch((e) => e)
    t.equal(err.code, Err.MONSTER_ILLEGAL, 'oversized forward step fails fast')
    t.equal(h2.errors[0].code, Err.MONSTER_ILLEGAL)
    t.notOk(h2.gate.isOpen)
  } finally {
    process.hrtime.bigint = hrtime
    await h2.gate.close()
  }
  t.end()
})

test('Gate coalesces ticks while a Proc completion is delayed', async (t) => {
  let releaseC
  const h = harness({
    opts: { tickInterval: 2 },
    outputs: (input) => input.type === 'append' ? [client(input)] : [],
    local({ to, message, complete }) {
      if (to !== 'procB' || message.type !== 'append') { return false }
      releaseC = () => complete(to, message, [client(message)])
      return true
    },
  })
  await h.gate.open()
  const pending = h.gate.append(Buffer.from('hold'))
  await delay(15)
  t.equal(h.gate._queue.filter((work) => work.input.type === 'tick').length, 1,
    'only one clock input waits')
  const sentBefore = Number((process.hrtime.bigint() - h.gate._clockStart) / 1_000_000n)
  releaseC()
  await pending
  await immediate()
  const tick = h.requests.find((r) => r.to === 'procA' && r.message.type === 'tick')
  t.ok(tick.message.timems >= sentBefore, 'tick gets current time at dispatch')
  await h.gate.close()
  t.end()
})

test('Gate stop cancels local work without coordinating owner shutdown', async (t) => {
  const h = harness({
    local({ message }) { return message.type === 'append' },
  })
  try {
    await h.gate.open()
    const command = h.gate.append(Buffer.from('pending')).catch((err) => err)
    const queued = h.gate.append(Buffer.from('queued')).catch((err) => err)
    const changed = h.gate.awaitEvent('change').catch((err) => err)
    let closed = false
    const closing = h.gate.awaitEvent('close').then(() => { closed = true })
    await immediate()
    h.gate.stop()
    t.notOk(h.gate.isOpen, 'stopping is immediate')
    t.equal(h.gate._requests.size, 0, 'stop finishes every outstanding RPC')
    t.equal(h.gate._clients.size, 0, 'each pending or queued client removes itself during stop')
    t.equal(h.gate._eventWaiters.size, 0, 'event waits remove themselves during stop')
    t.equal((await command).code, Err.NODE_NOT_OPEN)
    t.equal((await queued).code, Err.NODE_NOT_OPEN)
    t.equal((await changed).code, Err.NODE_NOT_OPEN)
    h.gate.stop()
    t.notOk(closed, 'close wait still requires coordinated cleanup')
    t.deepEqual(h.errors, [], 'explicit stop emits no error')
    t.equal(h.requests.filter(({ message }) => message.type === 'close').length, 0,
      'stop sends no close requests')
    const reopened = await h.gate.open().catch((err) => err)
    t.equal(reopened.code, Err.NODE_NOT_OPEN, 'stopped Gate cannot reopen')
    await h.gate.close()
    await closing
    t.ok(closed, 'explicit coordinated close remains available')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate stop preserves an earlier fatal error', async (t) => {
  const h = harness()
  await h.gate.open()
  h.gate.onReceive(Buffer.alloc(9), 'procA')
  const failure = h.errors[0]
  h.gate.stop()
  h.gate.stop()
  const rejected = await h.gate.append(Buffer.from('late')).catch((err) => err)
  t.equal(rejected, failure)
  t.equal(rejected.code, Err.FRAME_CORRUPT)
  t.equal(h.errors.length, 1)
  await h.gate.close()
  t.end()
})

test('Gate rejects corrupt or malformed local replies and closes pending public work', async (t) => {
  const checksum = wire.encodeFrame({ type: 'ack', cid: rpcId('corrupt-local-reply') })
  checksum[checksum.length - 1] ^= 1
  const invalid = [
    ['checksum', checksum, Err.FRAME_CORRUPT],
    ['decode', frame(Buffer.from([0xc4, 2, 0x61])), Err.FRAME_CORRUPT],
    ['header', wire.encodeFrame({ type: 'ack', cid: 3 }), Err.RPC_ILLEGAL],
  ]
  for (const [label, frame, code] of invalid) {
    const h = harness()
    let closed = false
    let fatals = 0
    h.gate.on('close', () => { closed = true })
    h.gate.on('fatal', () => { fatals++ })
    await h.gate.open()
    const pending = h.gate.append(Buffer.from('pending')).catch((err) => err)
    h.gate.onReceive(frame, 'procA')
    t.equal((await pending).code, code, `${label}: pending work rejects`)
    t.equal(h.errors[0].code, code)
    t.notOk(h.gate.isOpen, 'fatal failure stops Gate')
    t.notOk(closed, 'stopping Gate does not claim component shutdown')
    t.equal(fatals, 0, 'fatal handling is internal')
    t.notOk(h.requests.some((r) => r.message.type === 'close'), 'fatal path sends no close requests')
    await h.gate.close()
    t.ok(closed, 'explicit close waits for owner completion')
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 3)
  }
  t.end()
})

test('Gate treats an omitted, undefined, or null sender as remote', async (t) => {
  const h = harness()
  try {
    await h.gate.open()
    const received = frame(votePayload('b', 'a'))
    h.gate.onReceive(received, 'b')
    await immediate()
    t.deepEqual(h.warnings.map((err) => err.code), [Err.RPC_ILLEGAL])
    t.notOk(h.requests.some(({ message }) => message.type === 'cluster_message'),
      'an unknown local sender cannot queue a cluster message')
    h.gate.onReceive(received)
    h.gate.onReceive(received, undefined)
    h.gate.onReceive(received, null)
    await immediate()
    const delivered = h.requests.filter(({ message }) => message.type === 'cluster_message')
    t.deepEqual(delivered.map(({ to }) => to), [...procs, ...procs, ...procs],
      'all three calls deliver the frame to every Proc')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate drops corrupt remote frames without cancelling pending commands', async (t) => {
  const completions = []
  const h = harness({
    local({ to, message, complete }) {
      if (message.type !== 'append') { return false }
      completions.push(() => complete(to, message, [client(message)]))
      return true
    },
  })
  try {
    await h.gate.open()
    let settled = false
    const pending = h.gate.append(Buffer.from('pending')).then(
      (value) => { settled = true; return value },
      (error) => { settled = true; return error },
    )
    await immediate()
    const tickCount = h.gate.tickCount
    const good = frame(votePayload('b', 'a'))
    const badChecksum = Buffer.from(good)
    badChecksum[0] ^= 1
    const badPayload = Buffer.from(good)
    badPayload[badPayload.length - 1] ^= 1
    const frames = [badChecksum, badPayload, Buffer.alloc(0), Buffer.alloc(8), null]
    for (const [index, frame] of frames.entries()) {
      h.gate.onReceive(frame)
      t.equal(h.warnings.length, index + 1, 'one warning per rejected frame')
      t.equal(h.warnings[index].code, Err.FRAME_CORRUPT)
      t.match(h.warnings[index].message, /^cluster frame: frame (checksum differs|is incomplete)$/)
    }
    await immediate()
    t.deepEqual(h.errors, [], 'remote corruption emits no error')
    t.ok(h.gate.isOpen, 'Gate stays open')
    t.notOk(settled, 'pending command remains pending')
    t.equal(h.gate.tickCount, tickCount, 'rejected frames do not advance the ordered clock')
    t.equal(h.sent.length, 0, 'corrupt requests receive no response')
    for (const complete of completions) { complete() }
    t.deepEqual(await pending, ['a'.repeat(16), 3n, Buffer.from('pending')], 'healthy completion still resolves the command')
    await immediate()
    t.notOk(h.requests.some(({ message }) => message.type === 'cluster_message'), 'corrupt frames are never fanned out')
    h.gate.onReceive(good)
    await immediate()
    const delivered = h.requests.filter(({ message }) => message.type === 'cluster_message')
    t.equal(delivered.length, 2, 'a subsequent valid frame reaches all Procs')
    t.ok(delivered.every(({ message }) => message.frame.equals(good)), 'valid frame bytes are preserved')
  } finally { await h.gate.close() }
  t.end()
})

test('remote checksum warning listeners may close Gate or fail fatally', async (t) => {
  for (const action of ['close', 'throw']) {
    const h = harness()
    const failure = new Error('warning listener failed')
    let closing
    try {
      await h.gate.open()
      h.gate.on('warn', () => {
        if (action === 'throw') { throw failure }
        closing = h.gate.close()
      })
      h.gate.onReceive(Buffer.alloc(9))
      t.equal(h.warnings.length, 1)
      t.notOk(h.gate.isOpen, `${action}: listener stops Gate`)
      t.equal(h.errors.length, action === 'throw' ? 1 : 0)
      if (action === 'throw') { t.equal(h.errors[0].stack, failure.stack) }
      await closing
      t.notOk(h.requests.some(({ message }) => message.type === 'cluster_message'), 'no work follows the warning')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate transport failures warn and close cancels awaiting leader', async (t) => {
  const h = harness({
    outputs(input) {
      return input.type === 'append' ? [votePayload('a', 'b'), client(input)] : []
    },
    send() { throw new Error('lost transport') },
  })
  await h.gate.open()
  t.deepEqual(await h.gate.append(Buffer.from('one')), ['a'.repeat(16), 3n, Buffer.from('one')])
  t.equal(h.warnings[0].code, Err.SEND_ERROR)
  const waiting = h.gate.awaitLeader().catch((err) => err)
  await h.gate.close()
  t.equal((await waiting).code, Err.NODE_NOT_OPEN)
  t.equal(h.errors.length, 0)
  t.end()
})

test('Gate close waits observe successful cleanup across lifecycle states', async (t) => {
  let release
  const h = harness({
    local({ to, message, reply }) {
      if (to !== 'procB' || message.type !== 'close') { return false }
      release = () => reply(to, { type: 'ack', cid: message.cid })
      return true
    },
  })
  let resolved = 0
  let closes = 0
  let reentrant
  const wait = () => h.gate.awaitEvent('close').then((value) => { resolved++; return value })
  h.gate.once('close', () => { closes++; reentrant = wait() })
  try {
    const before = wait()
    await immediate()
    t.equal(resolved, 0, 'waiting before open stays pending')
    t.equal(h.requests.length, 0, 'waiting does not start or close components')
    await h.gate.open()
    const running = wait()
    const closing = h.gate.close()
    const during = wait()
    await immediate()
    t.equal(typeof release, 'function', 'one owner has not acknowledged close')
    t.equal(resolved, 0, 'all close waits survive stopping Gate until cleanup succeeds')
    t.equal(h.gate._eventWaiters.size, 0, 'close waits are not shutdown cancellations')
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 3,
      'only explicit close sends requests')
    h.gate.stop()
    t.equal(h.gate.close(), closing, 'stop during cleanup preserves the existing close attempt')
    t.equal(h.gate._requests.size, 1, 'the delayed close RPC remains pending after repeated stop')
    release()
    await closing
    t.equal(h.gate._requests.size, 0, 'the close ACK removes the final RPC')
    t.deepEqual(await Promise.all([before, running, during, reentrant]),
      [undefined, undefined, undefined, undefined], 'all lifecycle waits resolve without a value')
    t.equal(resolved, 4, 'registration inside a close listener resolves too')
    t.equal(h.gate.listenerCount('close'), 0, 'completed waits remove their listeners')
    const requests = h.requests.length
    t.equal(await h.gate.awaitEvent('close'), undefined, 'late registration resolves immediately')
    await h.gate.close()
    t.equal(h.requests.length, requests, 'late waits and repeated close send no requests')
    t.equal(closes, 1, 'successful shutdown emits close once')
    await assert.rejects(h.gate.open(), { code: Err.NODE_NOT_OPEN })
    t.equal(h.requests.length, requests, 'a stopped Gate cannot reopen')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate close waits survive fatal stop until explicit cleanup', async (t) => {
  const h = harness()
  await h.gate.open()
  let resolved = 0
  const before = h.gate.awaitEvent('close').then(() => { resolved++ })
  const ordinary = h.gate.awaitEvent('cmd').catch((err) => err)
  h.gate.onReceive(Buffer.alloc(0), 'procA')
  const after = h.gate.awaitEvent('close').then(() => { resolved++ })
  await immediate()
  t.equal(resolved, 0, 'neither existing nor new close waits resolve on fatal stop')
  t.equal((await ordinary), h.errors[0], 'ordinary waits reject with the fatal error')
  t.equal(h.errors[0].code, Err.FRAME_CORRUPT)
  t.notOk(h.requests.some((r) => r.message.type === 'close'), 'fatal stop and waits send no close requests')
  await h.gate.close()
  await Promise.all([before, after])
  t.equal(resolved, 2, 'explicit successful cleanup resolves both waits')
  t.equal(h.gate.listenerCount('close'), 0, 'resolved waits leave no listeners')
  t.end()
})

test('Gate close waits reject permanently after owner errors or timeouts', async (t) => {
  for (const failure of ['err', 'timeout']) {
    let failing = true
    let lateReply
    const reason = new Err.ErrorWithCode('owner close failed', Err.SQLITE_ERROR)
    const h = harness({
      opts: { localTimeout: 15 },
      local({ to, message, reply }) {
        if (!failing || to !== 'apply' || message.type !== 'close') { return false }
        if (failure === 'err') {
          reply(to, { type: 'err', cid: message.cid, error: wire.errorToWire(reason) })
        }
        lateReply = () => reply(to, { type: 'ack', cid: message.cid })
        return true
      },
    })
    let closes = 0
    let matches = 0
    h.gate.on('close', () => { closes++ })
    const wait = () => h.gate.awaitEvent('close', () => { matches++; return false })
      .then(() => null, (err) => err)
    const before = wait()
    await h.gate.open()
    const running = wait()
    const closing = h.gate.close()
    const during = wait()
    t.equal(h.gate.close(), closing, 'concurrent calls share the first attempt')
    const error = await closing.then(() => null, (err) => err)
    t.equal(error?.code, failure === 'err' ? Err.SQLITE_ERROR : Err.LOCAL_TIMEOUT,
      `${failure}: explicit close still rejects`)
    if (failure === 'err') {
      t.equal(error.message, reason.message, 'owner close error message is preserved')
      t.equal(error.stack, reason.stack, 'owner close error stack is preserved')
    }
    for (const waiting of [before, running, during, wait()]) {
      t.equal(await waiting, error, `${failure}: every close wait receives the cleanup failure`)
    }
    t.equal(matches, 0, 'failed cleanup rejects without invoking a close condition')
    t.equal(closes, 0, `${failure}: unsuccessful cleanup emits no close`)
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 3,
      `${failure}: waiting does not retry cleanup`)
    failing = false
    t.equal(h.gate.close(), closing, 'later calls retain the failed attempt')
    t.equal(await h.gate.close().catch((err) => err), error, 'the original failure is retained')
    lateReply()
    await immediate()
    t.equal(closes, 0, 'a late ACK cannot turn failed cleanup into success')
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 3,
      'recovering transport does not trigger another close request')
    t.equal(h.gate.listenerCount('close'), 1, `${failure}: only the persistent listener remains`)
    t.equal(h.gate._closeWaiters.size, 0, 'failed close waiters are removed')
    t.equal(h.errors.length, 0, `${failure}: Gate does not duplicate owner diagnostics`)
  }
  t.end()
})

test('Gate close waits retain condition behavior before and after cleanup', async (t) => {
  const h = harness()
  const error = new Error('close condition failed')
  const captureThrow = (reason) => h.gate.awaitEvent('close', () => { throw reason }).then(
    () => ({ fulfilled: true }),
    (error) => ({ error }),
  )
  let calls = 0
  let resolved = false
  const rejectMatch = (value) => {
    t.equal(value, undefined, 'close conditions receive no payload')
    calls++
    return false
  }
  h.gate.awaitEvent('close', rejectMatch).then(() => { resolved = true })
  const early = [captureThrow(undefined), captureThrow(error)]
  await h.gate.close()
  for (const [index, reason] of [undefined, error].entries()) {
    t.deepEqual(await early[index], { error: reason }, 'early condition rejects unchanged')
    t.deepEqual(await captureThrow(reason), { error: reason }, 'late condition rejects unchanged')
  }
  h.gate.awaitEvent('close', rejectMatch).then(() => { resolved = true })
  t.equal(await h.gate.awaitEvent('close', () => 'match'), undefined, 'truthy condition resolves late wait')
  await h.gate.close()
  t.notOk(resolved, 'false conditions remain pending after successful close')
  t.equal(calls, 2, 'each false condition runs once without a synthetic close event')
  t.equal(h.gate.listenerCount('close'), 2, 'only unmatched conditions retain listeners')
  t.equal(h.gate._eventWaiters.size, 0, 'close conditions never register shutdown cancellation')
  t.equal(h.errors.length, 0, 'condition failures are returned only to their callers')
  h.gate.removeAllListeners('close')
  t.end()
})

test('Gate awaitEvent preserves every thrown value', async (t) => {
  const h = harness({
    outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { type: 'cmd', cmdSeq: 3n, cmdCount: 1, status: status() },
    }), client(input)] : [],
  })
  const error = new Error('condition failed')
  const stack = error.stack
  const coded = new Err.ErrorWithCode('coded condition failure', Err.ARGUMENT_ILLEGAL)
  try {
    await h.gate.open()
    for (const reason of [undefined, null, false, 0, 0n, '', NaN, error, coded]) {
      const label = `${typeof reason}: ${String(reason)}`
      const waiting = h.gate.awaitEvent('cmd', () => { throw reason }).then(
        (value) => ({ status: 'fulfilled', value }),
        (error) => ({ status: 'rejected', error }),
      )
      await h.gate.append(Buffer.from('work'))
      const result = await waiting
      t.equal(result.status, 'rejected', `${label}: rejects`)
      t.ok(Object.is(result.error, reason), `${label}: preserves the exact thrown value`)
      t.equal(h.gate.listenerCount('cmd'), 0, `${label}: removes the listener`)
      t.equal(h.gate._eventWaiters.size, 0, `${label}: removes the shutdown wait`)
    }
    t.equal(error.stack, stack, 'original stack is unchanged')
    t.equal(h.errors.length, 0, 'condition failures belong to the waiting caller')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate awaitEvent filters events and rejects if its condition closes Gate', async (t) => {
  const h = harness({
    outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { type: 'cmd', cmdSeq: 3n, cmdCount: 1, status: status() },
    }), client(input)] : [],
  })
  try {
    await h.gate.open()
    let calls = 0
    let matched
    const waiting = h.gate.awaitEvent('cmd', (event) => {
      calls++
      if (calls === 1) { return false }
      matched = event
      return true
    })
    await h.gate.append(Buffer.from('skip'))
    t.equal(h.gate.listenerCount('cmd'), 1, 'unmatched event keeps waiting')
    await h.gate.append(Buffer.from('match'))
    t.equal(await waiting, matched, 'returns the exact matching event')
    await h.gate.append(Buffer.from('later'))
    t.equal(calls, 2, 'completed condition is not called again')
    t.equal(h.gate._eventWaiters.size, 0)

    const closing = h.gate.awaitEvent('cmd', () => {
      h.gate.close()
      return true
    })
    const rejected = assert.rejects(closing, { code: Err.NODE_NOT_OPEN })
    await assert.rejects(h.gate.append(Buffer.from('close')), { code: Err.NODE_NOT_OPEN })
    await rejected
    t.equal(h.gate.listenerCount('cmd'), 0, 'shutdown removes the listener')
    t.equal(h.gate._eventWaiters.size, 0, 'shutdown removes the wait')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate drain closes owners after agreed drain result and rejects new commands', async (t) => {
  let release
  const events = []
  const h = harness({
    appendTimeout: 20,
    local({ to, message, complete }) {
      if (message.type !== 'drain') { return false }
      const outputs = [
        wire.encodePayload({ to: 'gate', message: { type: 'ack', clientId: message.clientId } }),
        wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
      ]
      if (to === 'procB') { release = () => complete(to, message, outputs) }
      else { complete(to, message, outputs) }
      return true
    },
  })
  h.gate.on('change', () => {
    events.push('change')
    t.ok(h.gate.isOpen, 'remaining event is delivered before drain stops Gate')
    t.notOk(h.requests.some(({ message }) => message.type === 'close'), 'owners have not been asked to close')
  })
  h.gate.on('close', () => events.push('close'))
  await h.gate.open()
  const draining = h.gate.drainCmd()
  let settled = false
  draining.then(() => { settled = true }, () => { settled = true })
  await assert.rejects(h.gate.append(Buffer.alloc(0)), { code: Err.DRAINING })
  await delay(40)
  t.notOk(settled, 'the public append deadline does not expire a drain request')
  t.equal(h.requests.filter((r) => r.message.type === 'close').length, 0,
    'drain waits for the final completion before closing owners')
  release()
  await draining
  t.notOk(h.gate.isOpen)
  t.equal(h.gate._clients.size, 0, 'successful drain removes its pending client')
  t.equal(h.requests.filter((r) => r.message.type === 'close').length, 3)
  t.deepEqual(events, ['change', 'close'])
  t.end()
})

test('Gate stop during drain output delivery takes precedence over deferred success', async (t) => {
  const h = harness({ outputs: (input) => input.type === 'drain' ? [
    wire.encodePayload({ to: 'gate', message: { type: 'ack', clientId: input.clientId } }),
    wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
  ] : [] })
  h.gate.on('change', () => h.gate.stop())
  try {
    await h.gate.open()
    await assert.rejects(h.gate.drainCmd(), { code: Err.NODE_NOT_OPEN })
    await immediate()
    t.equal(h.gate._clients.size, 0, 'shutdown settles the client before deferred success runs')
    t.notOk(h.requests.some(({ message }) => message.type === 'close'),
      'the cancelled success does not initiate owner cleanup')
    t.deepEqual(h.errors, [])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate listener failures stop work before reporting and preserve later listeners', async (t) => {
  for (const type of ['change', 'warn']) {
    const h = harness({
      outputs(input) {
        if (input.type !== 'append') return []
        const output = type === 'warn' ? votePayload('a', 'b') :
          wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } })
        return [output, client(input)]
      },
      send() { throw new Error('transport warning') },
    })
    const original = new Error(`${type} listener failed`)
    let delivered = 0
    h.gate.prependListener('error', () => { throw new Error('error listener failed') })
    h.gate.on('error', () => {
      t.notOk(h.gate.isOpen, 'error listeners see stopped admission')
      h.gate.close().catch(() => {})
    })
    h.gate.once(type, () => { throw original })
    h.gate.on(type, () => { delivered++ })
    try {
      await h.gate.open()
      const first = h.gate.append(Buffer.from('first')).catch((err) => err)
      const queued = h.gate.append(Buffer.from('queued')).catch((err) => err)
      const failure = await first
      t.equal(failure, h.errors[0], `${type}: callers and listeners share the terminal error`)
      t.ok(failure instanceof Err.ErrorWithCode)
      t.equal(failure.message, original.message)
      t.equal(failure.stack, original.stack)
      t.equal(await queued, failure, 'queued work is canceled with the same error')
      t.equal(delivered, 1, `${type}: later event listener still runs`)
      t.equal(await h.gate.append(Buffer.from('second')).catch((err) => err), failure)
      t.equal(h.requests.filter(({ message, to }) =>
        to === 'procA' && message.type === 'append').length, 1,
      'queued and subsequent commands never reach the protocol owners')
      t.equal(h.errors.length, 1, `${type}: once listener is not called again`)
      t.equal(delivered, 1, `${type}: subsequent work cannot publish another event`)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate reports close listener failures without repeating shutdown', async (t) => {
  const h = harness()
  const events = []
  const failure = new Error('close listener failed')
  let later = 0
  h.gate.on('close', () => { events.push('close'); throw failure })
  h.gate.on('close', () => { later++ })
  h.gate.on('error', (err) => {
    events.push('error')
    t.notOk(h.gate.isOpen)
    t.equal(err.message, failure.message)
    t.equal(err.stack, failure.stack)
    h.gate.close().catch(() => {})
  })
  try {
    await h.gate.open()
    await h.gate.close()
    await h.gate.close()
    t.deepEqual(events, ['close', 'error'], 'the listener failure follows the close that triggered it')
    t.equal(later, 1, 'later close listeners still run exactly once')
    t.equal(h.requests.filter(({ message }) => message.type === 'close').length, 3,
      'reentrant close does not repeat owner shutdown')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate rejects diagnostic and unknown event outputs instead of forwarding them', async (t) => {
  for (const type of ['warn', 'error', 'fatal', 'unknown']) {
    const h = harness({
      outputs: (input) => input.type === 'append' ? [wire.encodePayload({
        to: 'gate', message: { type, error: { message: 'Proc diagnostic', code: Err.REPAIR_OUTSIDE } },
      }), client(input)] : [],
    })
    let forwarded = 0
    h.gate.on('fatal', () => { forwarded++ })
    h.gate.on('unknown', () => { forwarded++ })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from(type)), { code: Err.RPC_ILLEGAL })
      t.equal(h.errors.length, 1, `${type}: Gate reports only its invalid-output error`)
      t.equal(h.errors[0].code, Err.RPC_ILLEGAL)
      t.equal(h.warnings.length, 0)
      t.equal(forwarded, 0, 'no generic event forwarding')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate preserves supported protocol events', async (t) => {
  const status = {
    state: 'leader', leader: 'a', run: 'a'.repeat(16), term: 1n, seq: 4n,
    commitSeq: 4n, followers: ['b'],
  }
  const messages = [
    { type: 'change' },
    { type: 'commit', seq: 3n },
    { type: 'cmd', cmdSeq: 3n, cmdCount: 1 },
    { type: 'sync', cmdSeq: 3n, syncSeq: 4n, quorum: true, agree: ['a', 'b'], disagree: [], values: [Buffer.from('work')] },
  ]
  const h = harness({
    outputs: (input) => input.type === 'append'
      ? [...messages.map((message) => wire.encodePayload({
        to: 'gate', message: { ...message, status },
      })), client(input), client(input), wire.encodePayload({
        to: 'gate', message: { type: 'err', clientId: rpcId('old-request'), message: 'late failure', code: Err.NO_LEADER },
      })] : [],
  })
  const events = []
  for (const { type } of messages) { h.gate.on(type, (value) => events.push([type, value])) }
  try {
    await h.gate.open()
    t.deepEqual(await h.gate.append(Buffer.from('work')), ['a'.repeat(16), 3n, Buffer.from('work')])
    t.deepEqual(events.map(([type]) => type), messages.map(({ type }) => type))
    t.deepEqual(events[0][1], status, 'change contains only the status fields')
    t.equal(events[1][1], 3n)
    t.deepEqual(events[2][1], messages[2])
    t.deepEqual(events[3][1], messages[3])
    t.equal(h.errors.length, 0, 'duplicate and unrelated client results remain ignored')
    t.ok(h.requests.every(({ to }) => [...procs, 'apply'].includes(to)),
      'Gate handles its outputs without an additional localSend')
  } finally { await h.gate.close() }
  t.end()
})

test('awaitLeader waits for a known leader without requiring committed or applied progress', async (t) => {
  for (const [state, leader] of [['follower', 'b'], ['leader', 'a']]) {
    const h = harness({
      outputs: (input) => input.type === 'append' ? [wire.encodePayload({
        to: 'gate',
        message: { type: 'change', status: {
          state, leader, run: 'a'.repeat(16), term: 2n, seq: -1n,
          commitSeq: -1n, followers: [],
        } },
      }), client(input)] : [],
    })
    try {
      await h.gate.open()
      let resolved = false
      const known = h.gate.awaitLeader().then(() => { resolved = true })
      known.catch(() => {})
      await Promise.resolve()
      t.notOk(resolved, 'wait remains pending while no leader is known')
      await h.gate.append(Buffer.from('leader known'))
      await known
      t.equal(h.gate.state, state)
      t.equal(h.gate.leader, leader)
      t.equal(h.gate.commitSeq, -1n, 'no committed entry is needed')
      await h.gate.awaitLeader()
      t.notOk('commitTerm' in h.gate, 'Gate no longer exposes commitTerm')
      t.notOk('appliedSeq' in h.gate)
      t.equal(h.errors.length, 0)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate forwards the exact peer bytes the two Procs agreed on', async t => {
  // Field 100 is unknown to this schema. Gate must preserve its bytes and checksum.
  const vote = votePayload('a', 'b')
  const payload = Buffer.concat([vote, Buffer.from([0xa0, 0x06, 0x01])])
  const h = harness({ outputs: input => input.type === 'append' ? [payload, client(input)] : [] })
  try {
    await h.gate.open()
    await h.gate.append(Buffer.from('work'))
    t.deepEqual(h.sent, [{ to: 'b', frame: frame(payload) }])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate checks every output before releasing a matching prefix of the list', async (t) => {
  for (const mode of ['A payload', 'B checksum', 'output order',
    'procA count', 'procB count']) {
    const h = harness({
      local({ to, message, reply }) {
        if (message.type !== 'append') { return false }
        const outputs = [
          votePayload('a', 'b'),
          wire.encodePayload({ to: 'apply', message: execution(rpcId('late-disagreement')) }),
          wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
          client(message),
        ]
        let contributions = to === 'procA' ? outputs
          : outputs.map((payload) => contribution(to, payload))
        if (mode === 'A payload' && to === 'procA') {
          contributions[3] = client(message, [[0, Buffer.from('different')]])
        } else if (mode === 'B checksum' && to === 'procB') {
          contributions[3][0] ^= 1
        } else if (mode === 'output order' && to === 'procB') {
          [contributions[2], contributions[3]] = [contributions[3], contributions[2]]
        } else if (mode === `${to} count`) {
          contributions.pop()
        }
        reply(to, { type: 'ack', cid: message.cid, tickCount: message.tickCount, outputs: contributions })
        return true
      },
    })
    let changed = false
    h.gate.on('change', () => { changed = true })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code: Err.LOCAL_DISAGREE })
      t.equal(h.errors[0].code, Err.LOCAL_DISAGREE, `${mode}: disagreement is terminal`)
      t.equal(h.sent.length, 0, 'matching earlier remote output is not released')
      t.notOk(h.requests.some(({ message }) => message.type === 'execute'), 'earlier Apply request is withheld')
      t.notOk(changed, 'earlier event is withheld')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate correlates Proc completion ticks before releasing outputs', async (t) => {
  for (const [tickCount, code] of [
    [undefined, Err.RPC_ILLEGAL], [-1n, Err.RPC_ILLEGAL], [2, Err.RPC_ILLEGAL],
    [1n, Err.MONSTER_ILLEGAL], [3n, Err.MONSTER_ILLEGAL],
  ]) {
    const h = harness({
      local({ to, message, reply }) {
        if (message.type !== 'append') { return false }
        const completion = { type: 'ack', cid: message.cid,
          outputs: to === 'procA' ? [client(message)] : [contribution(to, client(message))] }
        if (tickCount !== undefined) { completion.tickCount = tickCount }
        reply(to, completion)
        return true
      },
    })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code })
      t.equal(h.errors.length, 1, `${String(tickCount)}: invalid completion stops Gate`)
      t.equal(h.errors[0].code, code)
      t.notOk(h.gate.isOpen)
      t.equal(h.sent.length, 0, 'invalid completion cannot release protocol outputs')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate correlates Apply replies with the execution tick', async (t) => {
  for (const [tickCount, code] of [
    [undefined, Err.RPC_ILLEGAL], [-1n, Err.RPC_ILLEGAL], [2, Err.RPC_ILLEGAL],
    [1n, Err.MONSTER_ILLEGAL], [3n, Err.MONSTER_ILLEGAL],
  ]) {
    const h = harness({
      outputs: (input) => input.type === 'append'
        ? [wire.encodePayload({ to: 'apply', message: execution(rpcId('apply-tick'), input.tickCount) })] : [],
      local({ to, message, reply }) {
        if (message.type !== 'execute') { return false }
        const completion = executionReply(message)
        if (tickCount === undefined) { delete completion.tickCount }
        else { completion.tickCount = tickCount }
        reply(to, completion)
        return true
      },
    })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code })
      t.equal(h.errors.length, 1)
      t.equal(h.errors[0].code, code)
      t.notOk(h.requests.some(({ message }) => message.type === 'apply_result'),
        'bad execution completion is not delivered to Procs')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate validates complete event status before changing public properties', async (t) => {
  const malformed = Object.keys(status()).map((field) => {
    const value = status()
    delete value[field]
    return value
  })
  malformed.push(status({ state: 'unknown' }), status({ term: 1 }),
    status({ followers: [3] }), status({ seq: -2n }), status({ leader: 3 }))
  for (const value of malformed) {
    const h = harness({ outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { type: 'change', status: value },
    }), client(input)] : [] })
    let changes = 0
    h.gate.on('change', () => { changes++ })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code: Err.RPC_ILLEGAL })
      t.equal(changes, 0, 'invalid status is not emitted')
      t.equal(h.gate.state, 'follower', 'invalid status cannot partially update public state')
      t.equal(h.gate.term, 0n)
      t.equal(h.gate.seq, -1n)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate validates event-specific fields before delivery', async (t) => {
  const messages = [
    { type: 'commit' }, { type: 'commit', seq: -1n },
    { type: 'cmd', cmdSeq: 1n }, { type: 'cmd', cmdSeq: 1n, cmdCount: -1 },
    { type: 'sync', cmdSeq: 1n, syncSeq: 2n, quorum: 'yes', agree: ['a', 'b'], disagree: [], values: null },
    { type: 'sync', cmdSeq: 1n, syncSeq: 2n, quorum: true, agree: [4], disagree: [], values: null },
    { type: 'sync', cmdSeq: 1n, syncSeq: 2n, quorum: false, agree: ['a'], disagree: ['b'], values: [Buffer.from('bad')] },
    { type: 'sync', cmdSeq: 1n, syncSeq: 2n, quorum: true, agree: ['a', 'b'], disagree: [], values: 'bad' },
  ]
  for (const message of messages) {
    const h = harness({ outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { ...message, status: status() },
    }), client(input)] : [] })
    let emitted = 0
    h.gate.on(message.type, () => { emitted++ })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code: Err.RPC_ILLEGAL })
      t.equal(emitted, 0, `${message.type}: invalid event is not published`)
      t.equal(h.gate.term, 0n, 'status is not updated before the whole event validates')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate invalid command results stop before releasing further outputs', async (t) => {
  const invalid = [
    { clientId: undefined, cid: rpcId('not-a-client-result') }, { clientId: '' },
    { clientId: null }, { clientId: 1 },
    { cmdSeq: undefined }, { cmdSeq: -1n }, { cmdSeq: 3 },
    { results: undefined }, { results: [[0]] },
    { results: [[0, 'not bytes']] }, { results: [[0, 7]] },
    { results: [[0, Buffer.from('ok'), 'extra']] }, { results: [[1, 'failed', null, null, 3]] },
    { results: [[1, 'failed', 'code', null]] }, { results: [[2, 'unknown']] },
    { results: [[1, 'failed', Err.APPLY_ERROR, null]] },
    { results: [[1, 'failed', Err.APPLY_ERROR, null, 'guest stack']] },
  ]
  for (const batch of [false, true]) {
    const mismatched = [
      { results: [] }, { results: [[0, Buffer.from('one')], [0, Buffer.from('two')], [0, Buffer.from('three')]] },
      ...(batch ? [{ results: [[0, Buffer.from('missing second result')]] }] : []),
    ]
    const cases = [
      ...invalid.map((fields) => [fields, Err.RPC_ILLEGAL]),
      ...mismatched.map((fields) => [fields, Err.MONSTER_ILLEGAL]),
      ...(batch ? [
        [{ results: [[0, Buffer.from('ok')], [1, 'failed', Err.APPLY_ERROR, null]] }, Err.RPC_ILLEGAL],
        [{ results: [[0, Buffer.from('ok')], [1, 'failed', Err.APPLY_ERROR, null, 'guest stack']] }, Err.RPC_ILLEGAL],
      ] : []),
    ]
    for (const [fields, code] of cases) {
      const h = harness({ outputs(input) {
        if (input.type !== 'append') { return [] }
        return [wire.encodePayload({ to: 'gate', message: {
          type: 'ack', run: 'a'.repeat(16), clientId: input.clientId, cmdSeq: 3n,
          results: input.items.map(() => [0, Buffer.from('ok')]), ...fields,
        } }), votePayload('a', 'b'), client(input)]
      } })
      let closed = false
      h.gate.on('close', () => { closed = true })
      h.gate.on('error', () => t.notOk(h.gate.isOpen, 'Gate stops before reporting the error'))
      try {
        await h.gate.open()
        const items = [Buffer.from('one'), Buffer.from('two')]
        const work = (batch ? h.gate.appendBatch(items) : h.gate.append(items[0])).catch((err) => err)
        const queued = h.gate.append(Buffer.from('queued')).catch((err) => err)
        const failure = await work
        t.equal(failure.code, code, `${batch ? 'batch' : 'single'}: invalid result rejects`)
        t.equal(await queued, failure, 'other pending callers receive the terminal error')
        t.deepEqual(h.errors, [failure], 'invalid local result is reported once')
        t.equal(h.sent.length, 0, 'outputs following the invalid result are not released')
        t.equal(h.requests.filter(({ to, message }) => to === 'procA' && message.type === 'append').length, 1,
          'queued command never reaches Procs')
        t.notOk(closed, 'fatal stop does not emit close')
        t.notOk(h.requests.some(({ message }) => message.type === 'close'), 'fatal stop sends no close requests')
        await h.gate.close()
        t.ok(closed, 'explicit cleanup still emits close')
      } finally { await h.gate.close() }
    }
  }
  t.end()
})

test('Gate protocol errors and encoded application errors remain nonfatal', async (t) => {
  const reason = new Err.ErrorWithCode('not leader', Err.NOT_LEADER)
  const applicationError = Buffer.alloc(4)
  applicationError.writeUInt32LE(17)
  let mode = 'err'
  const h = harness({ outputs(input) {
    if (input.type !== 'append') { return [] }
    if (mode === 'err') {
      return [wire.encodePayload({ to: 'gate', message: {
        type: 'err', clientId: input.clientId, error: wire.errorToWire(reason),
      } })]
    }
    return [client(input)]
  } })
  try {
    await h.gate.open()
    for (const batch of [false, true]) {
      const work = batch ? h.gate.appendBatch([Buffer.from('work')]) : h.gate.append(Buffer.from('work'))
      await assert.rejects(work, { message: reason.message, code: reason.code, stack: reason.stack })
      t.ok(h.gate.isOpen, 'protocol ERR leaves Gate running')
      t.equal(h.gate._clients.size, 0, 'protocol ERR removes its pending client')
    }
    mode = 'outcomes'
    t.deepEqual(await h.gate.append(applicationError), ['a'.repeat(16), 3n, applicationError], 'an encoded application error is an ordinary Buffer result')
    const [run, seq, values] = await h.gate.appendBatch([applicationError, Buffer.from('keep')])
    t.equal(run, 'a'.repeat(16))
    t.equal(seq, 3n)
    t.deepEqual(values, [applicationError, Buffer.from('keep')],
      'all batch results remain ordinary application bytes')
    t.ok(h.gate.isOpen, 'encoded application errors leave Gate running')
    t.deepEqual(h.errors, [], 'protocol and application results do not emit Gate errors')
    t.deepEqual(await h.gate.append(Buffer.from('next')), ['a'.repeat(16), 3n, Buffer.from('next')])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate enforces XT_MAX_INBOX and XT_MAX_WAITERS overrides', async (t) => {
  const prevInbox = process.env.XT_MAX_INBOX
  const prevWait = process.env.XT_MAX_WAITERS
  process.env.XT_MAX_INBOX = '2'
  process.env.XT_MAX_WAITERS = '2'
  let h
  try {
    h = harness({
      local({ message }) {
        return message.type === 'append'
      },
    })
    t.equal(h.gate.maxInbox, 2, 'XT_MAX_INBOX overrides default')
    t.equal(h.gate.maxWaiters, 2, 'XT_MAX_WAITERS overrides default')
    await h.gate.open()
    const first = h.gate.append(Buffer.from('a'))
    first.catch(() => {})
    await immediate()
    const second = h.gate.append(Buffer.from('b'))
    second.catch(() => {})
    await assert.rejects(h.gate.append(Buffer.from('c')), { code: Err.SEND_ERROR })
    await assert.rejects(h.gate.drainCmd(), { code: Err.SEND_ERROR })
    t.equal(h.gate._drainWork, null, 'capacity-rejected drainCmd is not cached')
    t.ok(h.gate.isOpen, 'command capacity rejection does not stop Gate')
    const w1 = h.gate.awaitEvent('change', () => false)
    const w2 = h.gate.awaitEvent('change', () => false)
    w1.catch(() => {}); w2.catch(() => {})
    await assert.rejects(h.gate.awaitEvent('change', () => false), { code: Err.SEND_ERROR })
    t.ok(h.gate.isOpen, 'waiter capacity rejection does not stop Gate')
  } finally {
    if (prevInbox === undefined) { delete process.env.XT_MAX_INBOX } else { process.env.XT_MAX_INBOX = prevInbox }
    if (prevWait === undefined) { delete process.env.XT_MAX_WAITERS } else { process.env.XT_MAX_WAITERS = prevWait }
    if (h) { await h.gate.close() }
  }
  t.end()
})

test('Gate appendBatch rejects sparse arrays', async (t) => {
  const h = harness()
  try {
    await h.gate.open()
    const sparse1 = new Array(2)
    sparse1[1] = Buffer.from('x')
    const sparse2 = [Buffer.from('a'), , Buffer.from('b')] // eslint-disable-line no-sparse-arrays
    await assert.rejects(h.gate.appendBatch(sparse1), { code: Err.ARGUMENT_ILLEGAL })
    await assert.rejects(h.gate.appendBatch(sparse2), { code: Err.ARGUMENT_ILLEGAL })
    await assert.rejects(h.gate.appendBatch(new Array(1)), { code: Err.ARGUMENT_ILLEGAL })
  } finally {
    await h.gate.close()
  }
  t.end()
})

test('Gate rejects oversized commands with ARGUMENT_ILLEGAL before local IPC', async (t) => {
  let sent = 0
  const h = harness({
    local({ message }) {
      if (message.type === 'append') { sent++ }
      return false
    },
  })
  try {
    await h.gate.open()
    const large = Buffer.alloc(1)
    Object.defineProperty(large, 'byteLength', { value: 999_999_000 })
    await assert.rejects(h.gate.append(large), { code: Err.ARGUMENT_ILLEGAL })
    await assert.rejects(h.gate.appendBatch([large]), { code: Err.ARGUMENT_ILLEGAL })
    t.equal(sent, 0, 'oversized command is rejected at Gate without sending IPC')
    t.ok(h.gate.isOpen, 'rejected oversized command leaves Gate open')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate evicts oldest droppable cluster_message for startup start and runtime apply_result', async (t) => {
  const prevInbox = process.env.XT_MAX_INBOX
  process.env.XT_MAX_INBOX = '3'
  try {
    // 1. Saturated pre-open queue evicts oldest cluster_message so start succeeds.
    const delivered = []
    let releaseApplyOpen = null
    const h1 = harness({
      local({ to, message, reply, complete }) {
        if (to === 'apply' && message.type === 'open') {
          releaseApplyOpen = () => reply(to, {
            type: 'ack', cid: message.cid, moduleHash: Buffer.alloc(16), ramHash: Buffer.alloc(16),
          })
          return true
        }
        if (to === 'procA' && message.type === 'cluster_message') {
          delivered.push(wirePeer.decodePeer(wire.verifyFrame(message.frame)).message.term)
        }
        if (message.type === 'cluster_message') {
          complete(to, message, [])
          return true
        }
        return false
      },
    })
    try {
      const opening = h1.gate.open()
      while (releaseApplyOpen === null) { await immediate() }
      for (const term of [1n, 2n, 3n, 4n]) {
        const payload = wirePeer.encodePeer({
          to: 'a', message: { type: 'vote_request', from: 'b', term, cid: term, run: null },
        })
        h1.gate.onReceive(frame(payload))
      }
      t.equal(h1.gate._queue.length, 3, 'pre-open queue stays bounded by XT_MAX_INBOX')
      releaseApplyOpen()
      await opening
      for (let i = 0; i < 6; i++) { await immediate() }
      t.ok(h1.gate.isOpen, 'startup succeeds under saturated pre-open cluster traffic')
      t.deepEqual(delivered, [2n, 3n], 'oldest pre-open cluster_message was evicted to make room for start')
    } finally { await h1.gate.close() }

    // 2. Runtime apply_result evicts oldest queued cluster_message instead of crashing Gate.
    let finishExecute = null
    let sawApplyResult = false
    const h2 = harness({
      local({ to, message, reply, complete }) {
        if (to === 'apply' && message.type === 'execute') {
          finishExecute = () => reply(to, executionReply(message))
          return true
        }
        if (message.type === 'append') {
          complete(to, message, [
            wire.encodePayload({ to: 'apply', message: execution(rpcId('evict-exec'), message.tickCount) }),
          ])
          return true
        }
        if (message.type === 'apply_result') {
          if (to === 'procA') { sawApplyResult = true }
          complete(to, message, [])
          return true
        }
        if (message.type === 'cluster_message') {
          complete(to, message, [])
          return true
        }
        return false
      },
    })
    try {
      await h2.gate.open()
      const pending = h2.gate.append(Buffer.from('cmd')).catch(() => {})
      while (finishExecute === null) { await immediate() }
      for (const term of [10n, 11n, 12n]) {
        const payload = wirePeer.encodePeer({
          to: 'a', message: { type: 'vote_request', from: 'b', term, cid: term, run: null },
        })
        h2.gate.onReceive(frame(payload))
      }
      t.equal(h2.gate._queue.length, 3, 'runtime queue saturated with cluster messages')
      finishExecute()
      for (let i = 0; i < 8; i++) { await immediate() }
      t.ok(h2.gate.isOpen, 'runtime apply_result evicts droppable cluster_message without fataling Gate')
      t.ok(sawApplyResult, 'evicted slot delivered apply_result to Procs')
      await h2.gate.close()
      await pending
    } finally { await h2.gate.close() }
  } finally {
    if (prevInbox === undefined) { delete process.env.XT_MAX_INBOX } else { process.env.XT_MAX_INBOX = prevInbox }
  }
  t.end()
})

test('commandBytes accounts for max node ID length and worst-case append/fwd_cmd/execute frames', async (t) => {
  const prevMax = process.env.XT_MAX_FRAME_BYTES
  process.env.XT_MAX_FRAME_BYTES = '4096'
  try {
    const longId = 'node-' + 'x'.repeat(80)
    const nodes = ['a', 'b', longId]
    const limit = wire.maxFrameBytes()
    const emptyOverhead = utilm.commandBytes([Buffer.alloc(0)], nodes)
    const maxItemLen = limit - emptyOverhead
    t.ok(maxItemLen > 0, 'boundary payload length is positive')
    const atLimit = Buffer.alloc(maxItemLen, 7)
    const overLimit = Buffer.alloc(maxItemLen + 1, 7)
    t.equal(utilm.commandBytes([atLimit], nodes), limit, 'atLimit hits maxFrameBytes exactly')
    t.equal(utilm.commandBytes([overLimit], nodes), limit + 1, 'overLimit exceeds maxFrameBytes by 1')

    const packedCmd = wire.encodePayload({
      type: 'cmd',
      items: [atLimit],
      matchIndex: [1n << 60n, 1n << 60n, 1n << 60n],
    })
    const appendRpc = wirePeer.encodePeer({
      to: longId,
      message: {
        from: longId, type: 'append', cid: (1n << 63n) - 1n, run: 'a'.repeat(16),
        term: (1n << 62n) - 1n, seqP: (1n << 62n) - 1n, termP: (1n << 62n) - 1n,
        commitSeq: (1n << 62n) - 1n,
        data: [{ term: (1n << 62n) - 1n, entry: packedCmd }],
      },
    })
    t.ok(appendRpc.length + 16 <= limit, 'worst-case protobuf append RPC frame fits within maxFrameBytes')
    const fwdRpc = wirePeer.encodePeer({
      to: longId,
      message: {
        from: longId, type: 'fwd_cmd', cid: (1n << 63n) - 1n, run: 'a'.repeat(16),
        term: (1n << 62n) - 1n, items: [atLimit],
      },
    })
    t.ok(fwdRpc.length + 16 <= limit, 'worst-case protobuf fwd_cmd RPC frame fits within maxFrameBytes')
    const execFrame = wire.encodePayload({
      to: 'apply',
      message: {
        type: 'execute', run: 'a'.repeat(16), cid: (1n << 63n) - 1n, tickCount: (1n << 62n) - 1n,
        seq: (1n << 62n) - 1n, entryHash: Buffer.alloc(CMD_CHK_BYTES, 1),
        items: [atLimit], matchIndex: [1n << 60n, 1n << 60n, 1n << 60n],
      },
    })
    t.ok(execFrame.length + 16 <= limit, 'worst-case execute frame fits within maxFrameBytes')

    const h = harness({
      id: 'a',
      nodes,
      outputs: (msg) => msg.type === 'append' ? [client(msg, [[0, Buffer.from('ok')]])] : [],
    })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(overLimit), { code: Err.ARGUMENT_ILLEGAL },
        'Gate rejects 1-byte-over boundary payload')
      const [, seq, result] = await h.gate.append(atLimit)
      t.equal(seq, 3n, 'Gate accepts exact-boundary payload')
      t.deepEqual(result, Buffer.from('ok'))
    } finally { await h.gate.close() }
  } finally {
    if (prevMax === undefined) { delete process.env.XT_MAX_FRAME_BYTES } else { process.env.XT_MAX_FRAME_BYTES = prevMax }
  }
  t.end()
})
