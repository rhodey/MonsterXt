import test from 'tape'
import { Gate } from '../src/gate.js'
import { MonsterProc } from '../src/proc.js'
import {
  ProcClock, GateClock, normalizeClockSyncInterval, normalizeSampleOptions,
  DISSENT_CONFIRM_PROBES, FOLLOWER_SELF_FENCE_PROBES,
} from '../src/clock.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'
import * as wirePeer from '../src/wire-peer.js'
import { cluster, until, pause } from './helper.js'

const noop = () => {}
const RUN1 = '1'.repeat(16)
const RUN2 = '2'.repeat(16)

function makeProcClockHarness({
  ids = ['a', 'b', 'c'],
  quorum = 2,
  followerSkewPpm = 0n,
  clockSyncInterval = 500,
  electionTimeout = 100,
} = {}) {
  let simNs = 0n
  let nextTimerId = 1
  const timers = Object.fromEntries(ids.map((id) => [id, []]))
  const sent = []
  const leases = Object.fromEntries(ids.map((id) => [id, []]))
  const samples = Object.fromEntries(ids.map((id) => [id, []]))
  const fatals = Object.fromEntries(ids.map((id) => [id, []]))
  const clocks = {}
  const offsets = new Map(ids.map((id, i) => [id, BigInt(i + 1) * 5_000_000_000n]))

  const monoFor = (id) => () => {
    const skew = id === 'a' ? 0n : followerSkewPpm
    return offsets.get(id) + simNs + (simNs * skew) / 1_000_000n
  }

  for (const id of ids) {
    const engine = {
      id,
      quorum,
      stopped: false,
      opts: { clockSyncInterval, electionTimeout },
      get monoNs() { return monoFor(id)() },
      get now() { return Number(monoFor(id)() / 1_000_000n) },
      executor: {
        after(delay, fn) {
          const entry = { id: nextTimerId++, fn, delay, cancelled: false }
          timers[id].push(entry)
          return entry
        },
        cancel(entry) { entry.cancelled = true },
      },
      output(to, message) {
        if (to === 'gate') { leases[id].push(message) }
      },
      send(to, message) {
        sent.push({ from: id, to, message: { ...message, from: id, run: clocks[id].run } })
      },
      fatal(err) {
        fatals[id].push(err)
        engine.stopped = true
      },
      proc: {
        executor: { running: true },
        outputSample(to, message) {
          const payload = wirePeer.encodeGatePeer({ to, message })
          samples[id].push({ to, frame: wire.framePayload(payload, wire.checksum(payload)), payload })
        },
      },
    }
    clocks[id] = new ProcClock(engine)
    clocks[id]._engine = engine
  }

  const adopt = (id, status) => clocks[id].onStatus(status, monoFor(id)())
  const deliverOne = (outboundDelayNs = 50_000n, returnDelayNs = 50_000n) => {
    const req = sent.shift()
    if (!req) return null
    simNs += outboundDelayNs
    clocks[req.to].onClockReq(req.from, req.message, monoFor(req.to)(), Number(monoFor(req.to)() / 1_000_000n))
    const res = sent.shift()
    if (!res) return { req, res: null }
    simNs += returnDelayNs
    clocks[res.to].onClockRes(res.from, res.message, monoFor(res.to)())
    return { req, res }
  }
  const fireNextTimer = (id) => {
    while (timers[id].length) {
      const entry = timers[id].shift()
      if (!entry.cancelled) {
        entry.fn()
        return entry.delay
      }
    }
    return null
  }
  return {
    clocks, sent, leases, samples, fatals, offsets, timers,
    advance(ns) { simNs += ns },
    monoFor,
    adopt,
    deliverOne,
    fireNextTimer,
    jumpHostClock(id, deltaNs) { offsets.set(id, offsets.get(id) + deltaNs) },
  }
}

test('clock option validation: clockSyncInterval on Proc, sample bounds on Gate', t => {
  t.equal(normalizeClockSyncInterval({}), 500)
  t.equal(normalizeClockSyncInterval({ clockSyncInterval: 0 }), 0)
  t.deepEqual(normalizeSampleOptions({}), { maxSamples: 1_024, maxSampleBytes: 16 * 1024 * 1024 })

  for (const opts of [
    { clockSyncInterval: -1 },
    { clockSyncInterval: 1.5 },
    { clockSyncInterval: '500' },
  ]) {
    t.throws(() => normalizeClockSyncInterval(opts),
      (err) => err.code === Err.ARGUMENT_ILLEGAL)
    t.throws(() => new MonsterProc('procA', 'a', ['a', 'b', 'c'], noop, opts),
      (err) => err.code === Err.ARGUMENT_ILLEGAL)
  }

  for (const opts of [
    { maxSamples: 0 },
    { maxSamples: -1 },
    { maxSamples: 1.5 },
    { maxSampleBytes: 0 },
    { maxSampleBytes: -1 },
  ]) {
    t.throws(() => new Gate('a', ['a', 'b', 'c'], noop, noop, opts),
      (err) => err.code === Err.ARGUMENT_ILLEGAL)
  }
  t.end()
})

test('wire-peer encodes ClockReq/ClockRes in Peer and Sample-only in GatePeer', t => {
  const req = { to: 'a', message: { type: 'clock_req', from: 'b', run: RUN1, t1: 123_456_789n, dissent: -1 } }
  const reqPayload = wirePeer.encodePeer(req)
  t.equal(wirePeer.isGatePeer(reqPayload), false, 'clock_req is a Peer frame, not GatePeer')
  t.deepEqual(wirePeer.decodePeer(reqPayload), req, 'clock_req round trips with dissent')

  const zeroReq = { to: 'a', message: { type: 'clock_req', from: 'b', run: RUN1, t1: 55n, dissent: 0 } }
  t.deepEqual(wirePeer.decodePeer(wirePeer.encodePeer(zeroReq)), zeroReq, 'clock_req dissent=0 round trips')

  const res = { to: 'b', message: { type: 'clock_res', from: 'a', run: RUN1, t1: 100n, t2: 200n, t3: 200n } }
  const resPayload = wirePeer.encodePeer(res)
  t.equal(wirePeer.isGatePeer(resPayload), false, 'clock_res is a Peer frame, not GatePeer')
  t.deepEqual(wirePeer.decodePeer(resPayload), res, 'clock_res round trips')

  for (const sample of [
    { to: 'a', message: { type: 'sample', from: 'b', run: RUN1, timestamp: 987_654_321n, data: Buffer.from([1, 2, 3]) } },
    { to: 'a', message: { type: 'sample', from: 'b', run: RUN1, timestamp: 0n, data: Buffer.alloc(0) } },
  ]) {
    const payload = wirePeer.encodeGatePeer(sample)
    t.equal(payload[0], 0x01, '0x01 prefix for GatePeer sample')
    t.equal(wirePeer.isGatePeer(payload), true)
    t.deepEqual(wirePeer.decodeGatePeer(payload), sample)
  }
  t.end()
})

test('ProcClock min-RTT filter, burst schedule, skew holdover, and strict monotonicity', t => {
  const h = makeProcClockHarness({ followerSkewPpm: 100n, clockSyncInterval: 500 })
  h.adopt('a', { state: 'leader', leader: 'a', term: 1n, run: RUN1 })
  t.equal(h.leases.a.at(-1).ready, true, 'leader emits ready lease immediately')
  t.equal(h.clocks.a.now(h.monoFor('a')()), 0n)

  h.advance(10_000_000n)
  h.adopt('b', { state: 'follower', leader: 'a', term: 1n, run: RUN1 })
  t.equal(h.clocks.b.now(h.monoFor('b')()), null)
  h.deliverOne(50_000n, 50_000n)
  t.equal(h.leases.b.at(-1).ready, true, 'follower emits ready lease on first ClockRes')

  const delays = [h.clocks.b._probeDelayMs]
  for (let i = 0; i < 5; i += 1) {
    h.advance(BigInt(delays.at(-1)) * 1_000_000n)
    const d = h.fireNextTimer('b')
    if (d !== null) delays.push(h.clocks.b._probeDelayMs)
    h.deliverOne(i === 1 ? 10_000_000n : 50_000n, 50_000n)
  }
  t.deepEqual(delays, [25, 25, 25, 25, 500, 500], 'burst transitions to steady clockSyncInterval')

  for (let i = 0; i < 24; i += 1) {
    h.advance(500_000_000n)
    h.fireNextTimer('b')
    h.deliverOne(50_000n, 50_000n)
  }
  h.advance(5_000_000_000n)
  const est = h.clocks.b.now(h.monoFor('b')())
  const truth = h.clocks.a.now(h.monoFor('a')())
  const errNs = est > truth ? est - truth : truth - est
  t.ok(errNs < 100_000n, `skew-compensated clock drifted < 100us over 5s holdover (err=${errNs}ns)`)

  // Delayed ClockRes after run cleared does not emit a lease.
  const leaseCountBefore = h.leases.b.length
  h.advance(500_000_000n)
  h.fireNextTimer('b')
  h.clocks.b.onStatus({ state: 'follower', leader: null, term: 1n, run: null }, h.monoFor('b')())
  h.deliverOne(50_000n, 50_000n)
  t.equal(h.leases.b.length, leaseCountBefore + 1, 'only clock_clear emitted, no ready lease')
  t.equal(h.leases.b.at(-1).type, 'clock_clear')
  t.end()
})

test('Marzullo watchdog ignores asymmetric network spikes, kills faulty leader, and self-fences faulty follower', t => {
  // 1. Asymmetric 40ms network spike: |probeErr| - rtt/2 <= 0 => ZERO dissent.
  const asym = makeProcClockHarness({ clockSyncInterval: 500 })
  asym.adopt('a', { state: 'leader', leader: 'a', term: 1n, run: RUN1 })
  asym.adopt('b', { state: 'follower', leader: 'a', term: 1n, run: RUN1 })
  asym.deliverOne(50_000n, 50_000n)
  for (let i = 0; i < 6; i += 1) {
    asym.advance(500_000_000n)
    asym.fireNextTimer('b')
    asym.deliverOne(40_000_000n, 50_000n)
    t.equal(asym.clocks.b._dissentStreak, 0, `40ms asymmetric spike ${i + 1} creates zero dissent`)
  }
  t.equal(asym.fatals.a.length, 0)
  t.equal(asym.fatals.b.length, 0)

  // 2. Leader host clock jumps +50ms: both followers confirm dissent in 3 probes and leader fail-stops.
  const badLeader = makeProcClockHarness({ clockSyncInterval: 500 })
  badLeader.adopt('a', { state: 'leader', leader: 'a', term: 1n, run: RUN1 })
  badLeader.adopt('b', { state: 'follower', leader: 'a', term: 1n, run: RUN1 })
  badLeader.deliverOne(50_000n, 50_000n)
  badLeader.adopt('c', { state: 'follower', leader: 'a', term: 1n, run: RUN1 })
  badLeader.deliverOne(50_000n, 50_000n)

  badLeader.jumpHostClock('a', 50_000_000n)
  const bBefore = badLeader.clocks.b.now(badLeader.monoFor('b')())
  for (let i = 0; i < DISSENT_CONFIRM_PROBES + 1; i += 1) {
    badLeader.advance(25_000_000n)
    badLeader.fireNextTimer('b')
    badLeader.deliverOne(50_000n, 50_000n)
    badLeader.fireNextTimer('c')
    badLeader.deliverOne(50_000n, 50_000n)
  }
  t.equal(badLeader.fatals.a[0]?.code, Err.MONSTER_ILLEGAL, 'quorum dissent fail-stops faulty leader')
  t.equal(badLeader.fatals.b.length, 0, 'honest follower b stays healthy')
  t.equal(badLeader.fatals.c.length, 0, 'honest follower c stays healthy')
  const bAfter = badLeader.clocks.b.now(badLeader.monoFor('b')())
  t.ok(bAfter - bBefore < 200_000_000n, 'honest follower never hard-stepped toward bad leader')

  // 3. Single faulty follower jumps +50ms: leader stays alive, follower self-fences after 6 probes.
  const badFollower = makeProcClockHarness({ clockSyncInterval: 500 })
  badFollower.adopt('a', { state: 'leader', leader: 'a', term: 1n, run: RUN1 })
  badFollower.adopt('b', { state: 'follower', leader: 'a', term: 1n, run: RUN1 })
  badFollower.deliverOne(50_000n, 50_000n)
  badFollower.jumpHostClock('b', 50_000_000n)
  for (let i = 0; i < FOLLOWER_SELF_FENCE_PROBES; i += 1) {
    badFollower.advance(25_000_000n)
    badFollower.fireNextTimer('b')
    badFollower.deliverOne(50_000n, 50_000n)
  }
  t.equal(badFollower.fatals.a.length, 0, 'leader unaffected by single faulty follower')
  t.equal(badFollower.fatals.b[0]?.code, Err.MONSTER_ILLEGAL, 'faulty follower self-fences after 6 probes')
  t.end()
})

test('GateClock enforces maxSamples/maxSampleBytes, sorts by timestamp, and detects raw buffer bitflips', t => {
  const warnings = []
  const clock = new GateClock({
    id: 'a',
    nodes: ['a', 'b', 'c'],
    maxSamples: 3,
    maxSampleBytes: 10,
    warn: (err) => warnings.push(err),
  })
  clock.onStatus({ state: 'leader', leader: 'a', run: RUN1, term: 1n, seq: 0n, commitSeq: 0n, followers: [] })

  const pushSample = (from, timestamp, data, local = false) => {
    const payload = wirePeer.encodeGatePeer({
      to: 'a',
      message: { type: 'sample', from, run: RUN1, timestamp, data },
    })
    const frame = wire.framePayload(payload, wire.checksum(payload))
    clock.pushFrame(frame, payload, { local })
  }

  pushSample('b', 30n, Buffer.from('l1'))
  pushSample('a', 40n, Buffer.from('l2'), true)
  pushSample('b', 10n, Buffer.from('f1'))
  t.equal(warnings.length, 0)
  pushSample('a', 50n, Buffer.from('l3'), true)
  t.equal(warnings.length, 1, 'maxSamples eviction warns')

  const [run, entries] = clock.samples(true)
  t.equal(run, RUN1)
  t.deepEqual(entries.map(([from, ts, buf]) => [from, ts, buf.toString()]), [
    ['b', 10n, 'f1'],
    ['a', 40n, 'l2'],
    ['a', 50n, 'l3'],
  ])
  for (const [from, ts, buf, frame] of entries) {
    const decoded = wirePeer.decodeGatePeer(wire.verifyFrame(frame))
    t.equal(decoded.to, 'a')
    t.equal(decoded.message.from, from)
    t.equal(decoded.message.run, RUN1)
    t.equal(decoded.message.timestamp, ts)
    t.deepEqual(decoded.message.data, buf)
  }
  const tampered = Buffer.from(entries[0][3])
  tampered[tampered.length - 1] ^= 0x01
  t.throws(() => wire.verifyFrame(tampered), (err) => err.code === Err.FRAME_CORRUPT,
    '1-bit flip in returned raw sample frame fails wire verification')

  // Enforce maxSampleBytes.
  pushSample('a', 60n, Buffer.alloc(4, 1), true)
  pushSample('a', 70n, Buffer.alloc(4, 2), true)
  pushSample('a', 80n, Buffer.alloc(5, 3), true)
  pushSample('a', 90n, Buffer.alloc(11, 4), true)
  const [, sized] = clock.samples(true)
  t.deepEqual(sized.map(([, , buf]) => buf.length), [4, 5])

  // Flipping 1 bit inside a buffered raw frame causes samples() to fail closed.
  pushSample('b', 100n, Buffer.from('ok'))
  clock._samples[0][1][0] ^= 0x01
  t.throws(() => clock.samples(true), (err) => err.code === Err.MONSTER_CORRUPT,
    'bitflip in leader Gate sample buffer fails XXH3 re-verification')
  t.end()
})

test('Proc rejects Gate monoNs diverging from Proc local monotonic clock', t => {
  let procMono = 1_000_000_000n
  const replies = []
  const proc = new MonsterProc('procA', 'a', ['a', 'b', 'c'], (_to, frame) => {
    replies.push(wire.decodeFrame(frame))
  }, { localTimeout: 200, _mono: () => procMono })
  try {
    proc.onReceive(wire.encodeFrame({ type: 'hello', cid: 1n, seed: Buffer.alloc(16, 1) }), 'gate')
    proc.onReceive(wire.encodeFrame({ type: 'open', cid: 2n }), 'gate')
    proc.onReceive(wire.encodeFrame({
      type: 'start', cid: 3n, tickCount: 1n, timems: 0, monoNs: 0n,
      frame: wire.encodeFrame({
        type: 'ack', cid: 2n, moduleHash: Buffer.alloc(16, 2), ramHash: Buffer.alloc(16, 3),
      }),
    }), 'gate')
    // Advance Gate monoNs by +500ms while Proc's own monotonic clock stayed flat (> 200ms tolerance).
    proc.onReceive(wire.encodeFrame({
      type: 'tick', cid: 4n, tickCount: 2n, timems: 500, monoNs: 500_000_000n,
    }), 'gate')
    t.equal(replies.at(-1).type, 'err')
    t.equal(replies.at(-1).code, Err.MONSTER_ILLEGAL, 'diverged Gate monoNs fails closed')
  } finally {
    proc.close()
  }
  t.end()
})

test('cluster end-to-end: 2-Proc clock sync, 2-Proc-framed samples, failover carry, and new run reset', async t => {
  let leaderProcSawSample = false
  let leaderIdRef = null
  const c = cluster({
    opts: { clockSyncInterval: 40 },
    local({ id, to, frame }) {
      if (id === leaderIdRef && (to === 'procA' || to === 'procB')) {
        const msg = wire.decodeFrame(frame)
        if (msg.type === 'cluster_message' && wirePeer.isGatePeer(wire.verifyFrame(msg.frame))) {
          leaderProcSawSample = true
        }
      }
    },
  })
  try {
    await c.open()
    const leader = c.leader()
    leaderIdRef = leader.id
    const followers = c.gates().filter((g) => g !== leader)

    await until(() => leader.now() !== null && followers.every((f) => f.now() !== null),
      'leader and all followers synced')
    for (const f of followers) {
      const diff = f.now() > leader.now() ? f.now() - leader.now() : leader.now() - f.now()
      t.ok(diff < 50_000_000n, `follower ${f.id} now() tracks leader (${diff}ns diff)`)
    }

    // Fire-and-forget void sample() from followers and leader.
    t.equal(followers[0].sample(Buffer.from('sensor-0')), undefined)
    await pause(5)
    t.equal(leader.sample(Buffer.from('sensor-leader')), undefined)
    await pause(5)
    t.equal(followers[1].sample(Buffer.alloc(0)), undefined)

    let collected = null
    await until(() => {
      const batch = leader.samples()
      if (!batch || batch[1].length === 0) return false
      collected = collected ? [batch[0], [...collected[1], ...batch[1]]] : batch
      return collected[1].length === 3
    }, 'all 3 samples received by leader')

    t.equal(collected[0], leader.run)
    const byFrom = new Map(collected[1].map(([from, ts, buf, frame]) => [from, { ts, buf, frame }]))
    t.deepEqual(byFrom.get(followers[0].id).buf, Buffer.from('sensor-0'))
    t.deepEqual(byFrom.get(leader.id).buf, Buffer.from('sensor-leader'))
    t.deepEqual(byFrom.get(followers[1].id).buf, Buffer.alloc(0))
    for (const [from, { ts, buf, frame }] of byFrom) {
      const decoded = wirePeer.decodeGatePeer(wire.verifyFrame(frame))
      t.equal(decoded.to, leader.id)
      t.equal(decoded.message.from, from)
      t.equal(decoded.message.run, leader.run)
      t.equal(decoded.message.timestamp, ts)
      t.deepEqual(decoded.message.data, buf)
    }
    t.equal(leaderProcSawSample, false, 'incoming remote Sample frames never wake leader ProcA/ProcB')
    t.equal(c.errors.length, 0)

    // Leader failover preserves monotonic timeline on the same run.
    const oldRun = leader.run
    const prevLeaderNow = leader.now()
    const survivors = c.ids.filter((id) => id !== leader.id)
    const prevFollowerNow = new Map(survivors.map((id) => [id, c.nodes.get(id).gate.now()]))
    c.blocked.add(leader.id)
    await c.stopNode(leader.id)
    const failoverLeader = await until(() => c.leader([leader.id]), 'failover leader elected')
    const failoverFollower = c.nodes.get(survivors.find((id) => id !== failoverLeader.id)).gate
    t.equal(failoverLeader.run, oldRun)
    await until(() => failoverLeader.now() !== null, 'failover leader lease ready')
    t.ok(failoverLeader.now() >= prevFollowerNow.get(failoverLeader.id))
    t.ok(failoverLeader.now() + 50_000_000n >= prevLeaderNow)
    await until(() => failoverFollower.leader === failoverLeader.id && failoverFollower.now() !== null,
      'surviving follower tracks new leader')
    t.ok(failoverFollower.now() >= prevFollowerNow.get(failoverFollower.id))

    // Restarting both survivors starts a fresh run near t=0.
    await Promise.all(survivors.map((id) => c.restart(id)))
    const nextLeader = await until(() => c.leader([leader.id]), 'new leader elected')
    t.notEqual(nextLeader.run, oldRun)
    await until(() => nextLeader.now() !== null, 'new leader clock ready')
    t.ok(nextLeader.now() < 2_000_000_000n)
    t.deepEqual(nextLeader.samples(), [nextLeader.run, []])
  } finally {
    await c.close()
  }
  t.end()
})

test('cluster with clockSyncInterval=0 on Proc disables clock on Gate and sends no clock traffic', async t => {
  const c = cluster({ opts: { clockSyncInterval: 0 } })
  try {
    await c.open()
    await pause(50)
    const clockTraffic = c.history.filter(({ message }) =>
      ['clock_req', 'clock_res', 'sample'].includes(message.type))
    t.equal(clockTraffic.length, 0)
    for (const gate of c.gates()) {
      t.throws(() => gate.now(), (err) => err.code === Err.ARGUMENT_ILLEGAL)
      t.throws(() => gate.sample(Buffer.alloc(0)), (err) => err.code === Err.ARGUMENT_ILLEGAL)
      t.throws(() => gate.samples(), (err) => err.code === Err.ARGUMENT_ILLEGAL)
      const waitErr = await gate.awaitEvent('clock').catch((err) => err)
      t.equal(waitErr.code, Err.ARGUMENT_ILLEGAL)
    }
    t.equal(c.errors.length, 0)
  } finally {
    await c.close()
  }
  t.end()
})

test('clock event fires once per run and never after Gate stops inside change listener', async t => {
  const c = cluster({ opts: { clockSyncInterval: 40 } })
  try {
    const eventsById = new Map(c.ids.map((id) => [id, []]))
    for (const gate of c.gates()) {
      gate.on('clock', (run) => {
        eventsById.get(gate.id).push({ run, leader: gate.leader, now: gate.now() })
      })
    }
    await c.open()
    const leader = c.leader()
    await until(() => c.ids.every((id) => eventsById.get(id).length > 0), 'all clock events fired')
    await pause(120)
    for (const gate of c.gates()) {
      const seen = eventsById.get(gate.id)
      t.equal(seen.length, 1, `${gate.id} emitted clock exactly once`)
      t.equal(seen[0].run, leader.run)
      t.ok(typeof seen[0].now === 'bigint')
    }
    t.equal(c.errors.length, 0)
  } finally {
    await c.close()
  }

  const c2 = cluster({ opts: { clockSyncInterval: 40 } })
  try {
    let clockFiredAfterStop = false
    for (const gate of c2.gates()) {
      gate.on('change', (status) => {
        if (status.state === 'leader') { gate.stop() }
      })
      gate.on('clock', () => {
        if (!gate.isOpen) { clockFiredAfterStop = true }
      })
    }
    await Promise.all(c2.gates().map((g) => g.open()))
    await until(() => c2.gates().some((g) => !g.isOpen), 'leader stopped inside change listener')
    await pause(30)
    t.equal(clockFiredAfterStop, false)
  } finally {
    await c2.close()
  }
  t.end()
})
