import test from 'tape'
import { cluster, counterGuest, until, pause } from './helper.js'
import { decodeFrame, encodeFrame, decodePayload } from '../src/wire.js'
import * as Err from '../src/error.js'

const input = (value) => {
  const buffer = Buffer.alloc(4)
  buffer.writeUInt32LE(value)
  return buffer
}
const admitted = async (c) => {
  await c.open()
  await until(() => c.nodes.get(c.leader().id).procA.engine.admitted.size === c.ids.length,
    'all initial members admitted')
}

test('readiness admits different modules and the first CMD detects them', async t => {
  const c = cluster()
  try {
    for (const [id, node] of c.nodes) node.apply.moduleHash = Buffer.alloc(16, id.charCodeAt(0))
    await admitted(c)
    const leader = c.leader()
    const error = await leader.append(input(5)).catch(err => err)
    t.equal(error.code, Err.REPAIR_NO_QUORUM)
    const ram = c.nodes.get(leader.id).apply.guest.snapshot()
    for (const node of c.nodes.values()) t.deepEqual(node.apply.guest.snapshot(), ram)
    for (const key of ['moduleHash', 'ramHash']) {
      t.notOk(c.history.some(({ message }) => key in message), `cluster RPC omits ${key}`)
    }
  } finally { await c.close() }
  t.end()
})

test('empty and variable-length buffer results survive batching and forwarding', async t => {
  const c = cluster({ createGuest() {
    const ram = Buffer.alloc(4)
    return {
      init() { ram.fill(0) },
      step(input) {
        ram.writeUInt32LE(ram.readUInt32LE() + 1)
        return Buffer.from(input).reverse()
      },
      snapshot() { return Buffer.from(ram) },
      swap(image) { image.copy(ram) },
    }
  } })
  try {
    await admitted(c)
    const leader = c.leader()
    const follower = c.gates().find(gate => gate !== leader)
    const inputs = [Buffer.alloc(0), Buffer.from([0, 255, 7]), Buffer.alloc(513, 0xa5)]
    const expected = inputs.map(input => Buffer.from(input).reverse())
    const [, , values] = await follower.appendBatch(inputs)
    t.deepEqual(values, expected)
    t.ok(values.every(value => Buffer.isBuffer(value)))
    const [, , value] = await leader.append(Buffer.from([1, 2, 3, 4, 5]))
    t.deepEqual(value, Buffer.from([5, 4, 3, 2, 1]))
    t.deepEqual(values, expected,
      'later steps do not change earlier owned result buffers')
    await c.settled()
    for (const node of c.nodes.values()) {
      t.equal(node.apply.guest.snapshot().readUInt32LE(), 4)
    }
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('equal RAM cannot hide a leader result buffer that disagrees with healthy followers', async t => {
  let wrong
  const c = cluster({ createGuest(id) {
    const guest = counterGuest()
    return { ...guest, step(input, seq, idx) {
      const result = guest.step(input, seq, idx)
      if (id === wrong) { result[0] ^= 1 }
      return result
    } }
  } })
  try {
    await admitted(c)
    const leader = c.leader()
    wrong = leader.id
    const failure = await leader.append(input(5)).then(() => null, error => error)
    t.equal(failure?.code, Err.REPAIR_NO_QUORUM, 'different output bytes prevent command agreement')
    const ram = c.nodes.get(wrong).apply.guest.snapshot()
    for (const node of c.nodes.values()) {
      t.deepEqual(node.apply.guest.snapshot(), ram, 'every member has equal final RAM')
    }
    t.notOk(leader.isOpen)
  } finally { await c.close() }
  t.end()
})

test('batches and forwarded appends agree on outputs and RAM', async (t) => {
  const c = cluster()
  try {
    await admitted(c)
    const leader = c.leader()
    const [run, seq, values] = await leader.appendBatch([input(1), input(2), Buffer.alloc(0), input(3)])
    t.equal(seq, 1n)
    t.equal(run, leader.run)
    t.deepEqual(values.map((value) => value.readUInt32LE()), [1, 3, 3, 6])
    const follower = c.gates().find((gate) => gate !== leader)
    const [singleRun, singleSeq, value] = await follower.append(input(5))
    t.equal(singleRun, run)
    t.equal(value.readUInt32LE(), 11)
    await c.settled()
    const ram = c.nodes.get(leader.id).apply.guest.snapshot()
    for (const [id, node] of c.nodes) {
      t.deepEqual(node.apply.guest.snapshot(), ram, `${id} RAM agrees`)
      t.deepEqual(c.calls.filter((call) => call.id === id).map(({ seq, idx }) => [seq, idx]),
        [[seq, 0], [seq, 1], [seq, 2], [seq, 3], [singleSeq, 0]], `${id} executes at the returned sequences`)
      t.equal(node.procA.engine.pendingCommand, null)
      t.equal(node.procA.engine.appliedSeq, node.procB.engine.appliedSeq)
    }
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
})

test('lost data append ACK retries without executing the batch again', async (t) => {
  let leaderId
  let followerId
  let dropped = false
  let retryCount = 0
  const dataCids = new Set()
  const c = cluster({
    opts: { electionTimeout: 400, appendTimeout: 200 },
    transport({ from, to, message }) {
      if (from === leaderId && to === followerId && message.type === 'append' && message.data) {
        if (message.data.some((record) => record.entry.length && decodePayload(record.entry).type === 'cmd')) {
          dataCids.add(message.cid)
          retryCount++
        }
      }
      if (!dropped && from === followerId && to === leaderId &&
          message.type === 'ack' && dataCids.has(message.cid)) {
        dropped = true
        return false
      }
    },
  })
  try {
    await admitted(c)
    leaderId = c.leader().id
    followerId = c.ids.find((id) => id !== leaderId)
    t.equal((await c.leader().append(input(7)))[2].readUInt32LE(), 7)
    await until(() => retryCount >= 2, 'data retransmission')
    await c.settled()
    t.ok(dropped)
    for (const id of c.ids) {
      t.equal(c.calls.filter((call) => call.id === id).length, 1, `${id} executes once`)
    }
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
})

test('restarted follower installs DB1 and RAM then continues the same run', async (t) => {
  const c = cluster()
  try {
    await admitted(c)
    const leader = c.leader()
    const [firstRun] = await leader.appendBatch([input(4), input(6)])
    await c.settled()
    const id = c.ids.find((peer) => peer !== leader.id)
    const previousCalls = c.calls.filter((call) => call.id === id).length
    const replacement = await c.restart(id)
    await until(() => !replacement.procA.engine.repairNeeded &&
      replacement.procA.engine.run === firstRun &&
      c.nodes.get(leader.id).procA.engine.admitted.has(id),
    'repaired follower activated')
    t.equal(c.calls.filter((call) => call.id === id).length, previousCalls, 'installation does not replay old commands')
    t.deepEqual(replacement.apply.guest.snapshot(), c.nodes.get(leader.id).apply.guest.snapshot())
    const [run, seq, value] = await leader.append(input(5))
    t.equal(run, firstRun)
    t.equal(value.readUInt32LE(), 15)
    await c.settled()
    const last = c.calls.filter((call) => call.id === id).at(-1)
    t.deepEqual([last.seq, last.idx], [seq, 0])
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
})

test('old-startup heartbeat cannot affect a restarted member', async (t) => {
  let target
  let oldHeartbeat
  const c = cluster({ transport({ to, message, frame }) {
    if (to === target && message.type === 'append' && !message.data) oldHeartbeat ??= Buffer.from(frame)
  } })
  try {
    await admitted(c)
    const leader = c.leader()
    target = c.ids.find((id) => id !== leader.id)
    await leader.append(input(2))
    await c.settled()
    await until(() => oldHeartbeat, 'old addressed heartbeat')
    const replacement = await c.restart(target)
    await until(() => replacement.procA.engine.run === leader.run && !replacement.procA.engine.repairNeeded,
      'repaired target')
    const run = replacement.procA.engine.run
    const term = replacement.procA.engine.term
    const seq = replacement.procA.engine.appliedSeq
    replacement.gate.onReceive(oldHeartbeat)
    await pause(30)
    t.ok(replacement.gate.isOpen)
    t.equal(replacement.procA.engine.run, run)
    t.equal(replacement.procA.engine.term, term)
    t.equal(replacement.procA.engine.appliedSeq, seq)
    t.equal((await leader.append(input(3)))[2].readUInt32LE(), 5)
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
})

test('leader loss elects a surviving follower and continues the same run, while a fresh quorum starts a new run', async (t) => {
  const c = cluster({ opts: { electionTimeout: 350 } })
  try {
    await admitted(c)
    const oldLeader = c.leader()
    const [oldRun] = await oldLeader.append(input(20))
    await c.settled()
    c.blocked.add(oldLeader.id)
    await c.stopNode(oldLeader.id)
    const survivors = c.ids.filter(id => id !== oldLeader.id)
    const failoverLeader = await until(() => c.leader([oldLeader.id]), 'surviving leader elected')
    t.equal(failoverLeader.run, oldRun, 'surviving leader keeps the active run')
    const [sameRun, , continuedValue] = await failoverLeader.append(input(3))
    t.equal(sameRun, oldRun, 'subsequent commands stay on the same run')
    t.equal(continuedValue.readUInt32LE(), 23, 'WASM RAM survives leader failover')

    // Restarting both survivors fresh forms a fresh quorum and begins a brand-new run at seq 1.
    await Promise.all(survivors.map(id => c.restart(id)))
    const newLeader = await until(() => c.leader([oldLeader.id]), 'replacement readiness')
    const newId = newLeader.id
    const followerId = survivors.find(id => id !== newId)
    const previousCalls = c.calls.length
    const [run, seq, value] = await newLeader.append(input(3))
    t.notEqual(run, oldRun)
    t.equal(seq, 1n)
    t.equal(value.readUInt32LE(), 3)
    for (const id of [newId, followerId]) {
      const call = await until(() => c.calls.slice(previousCalls).find(call => call.id === id), 'new run execution')
      t.deepEqual([call.seq, call.idx], [1n, 0])
    }
  } finally { await c.close() }
})

test('a disagreement in the last Proc output releases no output from that input', async (t) => {
  let armed = false
  let target
  let corrupted = false
  let sends = 0
  const c = cluster({
    local({ id, from, frame, members }) {
      if (!armed || id !== target || from !== 'procB') return
      const reply = decodeFrame(frame)
      if (!reply.outputs?.length) return
      armed = false
      corrupted = true
      reply.outputs.at(-1)[0] ^= 1
      members.gate.onReceive(encodeFrame(reply), from)
      return false
    },
    transport({ from }) { if (corrupted && from === target) sends++ },
  })
  try {
    await admitted(c)
    target = c.leader().id
    armed = true
    const error = await c.leader().append(input(1)).then(() => null, (err) => err)
    t.equal(error?.code, Err.LOCAL_DISAGREE)
    t.ok(corrupted)
    t.equal(sends, 0)
    t.equal(c.calls.filter((call) => call.id === target).length, 0)
    t.notOk(c.nodes.get(target).gate.isOpen)
  } finally { await c.close() }
})

test('retention cancels a lagging follower and fresh repair restores replication', async (t) => {
  let lagging
  let dropData = true
  const c = cluster({
    opts: { electionTimeout: 400, appendTimeout: 250, keepTarget: 2, keepTrigger: 4 },
    transport({ to, message }) {
      if (dropData && to === lagging && message.type === 'append' && message.data) return false
    },
  })
  try {
    await admitted(c)
    const leader = c.leader()
    lagging = c.ids.find((id) => id !== leader.id)
    for (let value = 1; value <= 4; value++) await leader.append(input(value))
    await until(() => c.errors.some(({ id, error }) => id === lagging && error.code === Err.REPAIR_NO_REPL),
      'retention repair fence')
    t.notOk(c.nodes.get(lagging).gate.isOpen)
    t.ok(c.nodes.get(leader.id).procA.store.log.begin > 1n)
    dropData = false
    const replacement = await c.restart(lagging)
    await until(() => !replacement.procA.engine.repairNeeded &&
      replacement.procA.engine.run === leader.run &&
      c.nodes.get(leader.id).procA.engine.admitted.has(lagging),
      'retention target repaired')
    const [, , value] = await leader.append(input(5))
    t.equal(value.readUInt32LE(), 15)
    await c.settled()
    t.deepEqual(replacement.apply.guest.snapshot(), c.nodes.get(leader.id).apply.guest.snapshot())
  } finally { await c.close() }
})

test('lost installation acknowledgement retries confirmation without another install', async (t) => {
  let target
  let dropped = false
  let confirmations = 0
  let installs = 0
  const confirmationCids = new Set()
  const c = cluster({
    transport({ from, to, message }) {
      if (from === target && message.type === 'repair_installed') {
        confirmations++
        confirmationCids.add(message.cid)
      }
      if (!dropped && to === target && message.type === 'ack' && confirmationCids.has(message.cid)) {
        dropped = true
        return false
      }
    },
    local({ id, from, to, frame }) {
      if (id === target && from === 'gate' && to === 'procA' && decodeFrame(frame).type === 'repair_install') installs++
    },
  })
  try {
    await admitted(c)
    const leader = c.leader()
    await leader.append(input(9))
    await c.settled()
    target = c.ids.find((id) => id !== leader.id)
    const replacement = await c.restart(target)
    await until(() => dropped && !replacement.procA.engine.repairNeeded && confirmations >= 2,
      'installed notification retry')
    t.equal(installs, 1)
    t.equal(c.nodes.get(leader.id).procA.engine.repair, null)
    t.equal((await leader.append(input(1)))[2].readUInt32LE(), 10)
    await c.settled()
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
})

test('boot initialization supplies sequence-zero RAM without another Apply request', async t => {
  const created = new Map()
  const initialized = new Map()
  let setupRequests = 0
  const c = cluster({
    createGuest(id) {
      created.set(id, (created.get(id) ?? 0) + 1)
      const ram = Buffer.alloc(4)
      return {
        init() {
          initialized.set(id, (initialized.get(id) ?? 0) + 1)
          ram.writeUInt32LE(40)
        },
        step(bytes) {
          ram.writeUInt32LE(ram.readUInt32LE() + bytes.readUInt32LE())
          return Buffer.from(ram)
        },
        snapshot() { return Buffer.from(ram) },
        swap(image) { image.copy(ram) },
      }
    },
    local({ from, to, frame }) {
      if (from === 'gate' && to === 'apply') {
        const message = decodeFrame(frame)
        if (message.type === 'execute' && message.items === null) setupRequests++
      }
    },
  })
  try {
    await admitted(c)
    t.equal(setupRequests, 0, 'sequence-zero readiness does not send Apply setup')
    t.equal((await c.leader().append(input(2)))[2].readUInt32LE(), 42, 'execution preserves nonzero boot RAM')
    await c.settled()
    for (const id of c.ids) {
      t.equal(created.get(id), 1, `${id} creates one guest`)
      t.equal(initialized.get(id), 1, `${id} initializes once`)
      const call = c.calls.find(call => call.id === id)
      t.deepEqual([call.seq, call.idx], [1n, 0])
    }
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('leader loss while a follower Apply is executing finishes Apply and continues the same run', async t => {
  let slow
  let started = false
  let release
  const waiting = new Promise(resolve => { release = resolve })
  const c = cluster({ createGuest(id) {
    const guest = counterGuest()
    return { ...guest, async step(bytes, seq, idx) {
      if (id === slow && !started) { started = true; await waiting }
      return guest.step(bytes, seq, idx)
    } }
  } })
  try {
    await admitted(c)
    const leader = c.leader()
    slow = c.ids.find(id => id !== leader.id)
    const node = c.nodes.get(slow)
    const run = node.procA.engine.run
    await leader.append(input(5))
    await until(() => started, 'slow follower execution started')
    c.blocked.add(leader.id)
    await c.stopNode(leader.id)
    const nextLeader = await until(() => c.leader([leader.id]), 'surviving leader elected while Apply busy')
    t.equal(nextLeader.run, run, 'surviving leader keeps the same run')
    release()
    const [nextRun, , nextValue] = await nextLeader.append(input(7))
    t.equal(nextRun, run)
    t.equal(nextValue.readUInt32LE(), 12, 'cluster continues from the completed Apply RAM')
    t.notOk(c.errors.some(item => item.id === slow && item.error.code === Err.MONSTER_ILLEGAL),
      'outstanding Apply never collides with failover')
  } finally { release(); await c.close() }
  t.end()
})

test('sync event delivers verified values to leader and followers, and null on a corrupt outlier', async (t) => {
  let corruptId = null
  const c = cluster({
    createGuest(id) {
      const base = counterGuest()
      return {
        ...base,
        step(bytes, seq, idx) {
          const out = base.step(bytes, seq, idx)
          if (id === corruptId) {
            const bad = Buffer.from(out)
            bad[0] ^= 0xff
            return bad
          }
          return out
        },
      }
    },
  })
  const synced = new Map(c.ids.map((id) => [id, []]))
  try {
    await admitted(c)
    for (const id of c.ids) {
      c.nodes.get(id).gate.on('sync', (ev) => synced.get(id).push(ev))
    }
    const leader = c.leader()
    const [, seq1, values1] = await leader.appendBatch([input(4), input(5)])
    await until(() => c.ids.every((id) => synced.get(id).some((e) => e.cmdSeq === seq1)),
      'all nodes synced batch 1')
    for (const id of c.ids) {
      const ev = synced.get(id).find((e) => e.cmdSeq === seq1)
      t.equal(ev.quorum, true, `${id}: quorum true`)
      t.deepEqual(ev.values, values1, `${id}: sync values match committed batch`)
      t.ok(ev.values.every((b) => Buffer.isBuffer(b)), `${id}: values are Buffers`)
    }

    // Corrupt one follower's guest output: quorum agrees with honest majority, outlier gets null values.
    corruptId = c.ids.find((id) => id !== leader.id)
    const [, seq2, value2] = await leader.append(input(6))
    await until(() => c.ids.every((id) => synced.get(id).some((e) => e.cmdSeq === seq2)),
      'all nodes synced cmd 2')
    for (const id of c.ids) {
      const ev = synced.get(id).find((e) => e.cmdSeq === seq2)
      if (id === corruptId) {
        t.equal(ev.values, null, `${id}: corrupt outlier gets null sync values`)
      } else {
        t.deepEqual(ev.values, [value2], `${id}: honest node gets verified sync value`)
      }
    }
  } finally { await c.close() }
  t.end()
})
