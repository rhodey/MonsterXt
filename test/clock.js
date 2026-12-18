import test from 'tape'
import { Gate } from '../src/gate.js'
import { RunClock, normalizeClockOptions } from '../src/clock.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'
import * as wirePeer from '../src/wire-peer.js'
import { cluster, until, pause } from './helper.js'

const noop = () => {}
const RUN1 = '1'.repeat(16)
const RUN2 = '2'.repeat(16)

function makeClockHarness({
  leaderMonoStart = 5_000_000_000n,
  followerMonoStart = 90_000_000_000n,
  followerSkewPpm = 0n,
  maxSamples = 1_024,
  clockSyncInterval = 500,
} = {}) {
  let simTime = 0n
  const leaderMono = () => leaderMonoStart + simTime
  const followerMono = () => followerMonoStart + simTime + (simTime * followerSkewPpm) / 1_000_000n
  const warnings = { a: [], b: [] }
  const timers = { a: [], b: [] }
  const sent = []
  let nextTimerId = 1

  const scheduleFor = (id) => (fn, ms) => {
    const entry = { id: nextTimerId++, fn, ms, cancelled: false }
    timers[id].push(entry)
    return entry
  }
  const cancelFor = () => (entry) => { entry.cancelled = true }

  const clocks = {}
  const make = (id, mono) => new RunClock({
    id,
    nodes: ['a', 'b', 'c'],
    maxSamples,
    clockSyncInterval,
    send: (to, frame) => sent.push({ from: id, to, frame }),
    warn: (err) => warnings[id].push(err),
    mono,
    schedule: scheduleFor(id),
    cancel: cancelFor(),
  })

  clocks.a = make('a', leaderMono)
  clocks.b = make('b', followerMono)

  const deliverOne = (outboundDelayNs = 50_000n, returnDelayNs = 50_000n) => {
    const req = sent.shift()
    if (!req) return null
    simTime += outboundDelayNs
    const payload = wire.verifyFrame(req.frame)
    clocks[req.to].onReceive(payload)
    const res = sent.shift()
    if (!res) return { req, res: null, readyRun: null }
    simTime += returnDelayNs
    const readyRun = clocks[res.to].onReceive(wire.verifyFrame(res.frame))
    return { req, res, readyRun }
  }

  const adopt = (id, status) => {
    const action = clocks[id].onStatus(status)
    if (action.shouldProbe) { clocks[id].startProbe() }
    return action
  }

  const fireNextTimer = (id) => {
    while (timers[id].length) {
      const entry = timers[id].shift()
      if (!entry.cancelled) {
        entry.fn()
        return entry.ms
      }
    }
    return null
  }

  return {
    clocks,
    warnings,
    sent,
    timers,
    advance(ns) { simTime += ns },
    deliverOne,
    adopt,
    fireNextTimer,
    leaderTrueNow() { return clocks.a.now(true) },
  }
}

test('clock option validation and zero-pair disabling', t => {
  t.deepEqual(normalizeClockOptions({}), { maxSamples: 1_024, maxSampleBytes: 16 * 1024 * 1024, clockSyncInterval: 500, enabled: true })
  t.deepEqual(normalizeClockOptions({ maxSamples: 0, clockSyncInterval: 0 }),
    { maxSamples: 0, maxSampleBytes: 0, clockSyncInterval: 0, enabled: false })

  for (const opts of [
    { maxSamples: 0 },
    { clockSyncInterval: 0 },
    { maxSamples: 0, clockSyncInterval: 10 },
    { maxSamples: 10, clockSyncInterval: 0 },
    { maxSamples: 10, maxSampleBytes: 0, clockSyncInterval: 500 },
    { maxSamples: 0, maxSampleBytes: 10, clockSyncInterval: 0 },
    { maxSamples: 10, maxSampleBytes: -1, clockSyncInterval: 500 },
    { maxSamples: -1, clockSyncInterval: 500 },
    { maxSamples: 10, clockSyncInterval: -5 },
    { maxSamples: 1.5, clockSyncInterval: 500 },
    { maxSamples: 10, clockSyncInterval: '500' },
  ]) {
    t.throws(() => new Gate('a', ['a', 'b', 'c'], noop, noop, opts),
      (err) => err.code === Err.ARGUMENT_ILLEGAL,
      `rejects invalid options ${JSON.stringify(opts)}`)
  }

  const disabled = new Gate('a', ['a', 'b', 'c'], noop, noop, { maxSamples: 0, clockSyncInterval: 0 })
  t.equal(disabled.maxSamples, 0)
  t.equal(disabled.clockSyncInterval, 0)
  t.throws(() => disabled.now(), (err) => err.code === Err.ARGUMENT_ILLEGAL, 'disabled now() throws')
  t.throws(() => disabled.sample(), (err) => err.code === Err.ARGUMENT_ILLEGAL, 'disabled sample() with no args throws')
  t.throws(() => disabled.sample(Buffer.from('x')), (err) => err.code === Err.ARGUMENT_ILLEGAL, 'disabled sample(buf) throws')
  t.throws(() => disabled.samples(), (err) => err.code === Err.ARGUMENT_ILLEGAL, 'disabled samples() throws')
  disabled.awaitEvent('clock').then(
    () => t.fail('disabled awaitEvent(clock) must reject'),
    (err) => {
      t.equal(err.code, Err.ARGUMENT_ILLEGAL, 'disabled awaitEvent(clock) rejects with ARGUMENT_ILLEGAL')
      t.end()
    },
  )
})

test('wire-peer round trips GatePeer clock_req, clock_res, sample with 0x01 prefix', t => {
  const cases = [
    { to: 'a', message: { type: 'clock_req', from: 'b', run: RUN1, t1: 123_456_789n } },
    { to: 'b', message: { type: 'clock_res', from: 'a', run: RUN1, t1: 100n, t2: 200n, t3: 250n } },
    { to: 'a', message: { type: 'sample', from: 'b', run: RUN1, timestamp: 987_654_321n, data: Buffer.from([1, 2, 3]) } },
    { to: 'a', message: { type: 'sample', from: 'b', run: RUN1, timestamp: 0n, data: Buffer.alloc(0) } },
  ]
  for (const envelope of cases) {
    const payload = wirePeer.encodeGatePeer(envelope)
    t.equal(payload[0], 0x01, `0x01 prefix for ${envelope.message.type}`)
    t.equal(wirePeer.isGatePeer(payload), true, `isGatePeer true for ${envelope.message.type}`)
    t.deepEqual(wirePeer.decodeGatePeer(payload), envelope, `round trip ${envelope.message.type}`)
  }

  const raftPayload = wirePeer.encodePeer({
    to: 'a',
    message: {
      type: 'vote_request', from: 'b', cid: 1n, run: RUN1, term: 1n,
    },
  })
  t.equal(wirePeer.isGatePeer(raftPayload), false, 'isGatePeer false for raft RPC')
  t.equal(wirePeer.isGatePeer(Buffer.alloc(0)), false, 'isGatePeer false for empty payload')
  t.equal(wirePeer.isGatePeer(Buffer.from([0xff, 0xff])), false, 'isGatePeer false for non-prefixed bytes')
  t.end()
})

test('RunClock min-RTT filter rejects asymmetric queueing spikes and stays strictly monotonic', t => {
  const h = makeClockHarness()
  t.deepEqual(h.adopt('a', { state: 'leader', leader: 'a', run: RUN1 }),
    { readyRun: RUN1, shouldProbe: false }, 'leader reports readyRun immediately')
  t.equal(h.clocks.a.now(true), 0n, 'leader starts at t = 0')

  h.advance(10_000_000n) // 10ms into run
  t.deepEqual(h.adopt('b', { state: 'follower', leader: 'a', run: RUN1 }),
    { readyRun: null, shouldProbe: true }, 'follower defers readyRun until first ClockRes')
  t.equal(h.clocks.b.now(true), null, 'follower now() is null before first probe reply')
  t.equal(h.clocks.b.sample(Buffer.from('early'), true), null, 'follower sample() drops before sync')

  // First probe: clean symmetric 100us RTT.
  const first = h.deliverOne(50_000n, 50_000n)
  t.equal(first.readyRun, RUN1, 'first ClockRes signals readyRun')
  const afterFirst = h.clocks.b.now(true)
  const leaderNow1 = h.leaderTrueNow()
  t.ok(afterFirst !== null, 'follower synced after first reply')
  t.ok(afterFirst >= leaderNow1 - 10_000n && afterFirst <= leaderNow1 + 10_000n,
    `initial sync accurate (${afterFirst} vs ${leaderNow1})`)

  // Burst probes use 25ms cadence for initial burst, then 500ms steady-state.
  const delays = []
  for (let i = 0; i < 6; i += 1) {
    h.advance(25_000_000n)
    delays.push(h.fireNextTimer('b'))
    // Inject a massive 10ms asymmetric outbound spike on probe 2: min-RTT window should ignore it.
    const reply = i === 1 ? h.deliverOne(10_000_000n, 50_000n) : h.deliverOne(50_000n, 50_000n)
    t.equal(reply.readyRun, null, `subsequent probe ${i} does not re-emit readyRun`)
  }
  t.deepEqual(delays, [25, 25, 25, 25, 500, 500], 'burst schedule transitions to steady clockSyncInterval')

  const followerAfterSpike = h.clocks.b.now(true)
  const leaderAfterSpike = h.leaderTrueNow()
  const errNs = followerAfterSpike > leaderAfterSpike
    ? followerAfterSpike - leaderAfterSpike
    : leaderAfterSpike - followerAfterSpike
  t.ok(errNs < 100_000n, `min-RTT filter rejected 10ms spike (err=${errNs}ns)`)

  // Force an initial overestimate (asymmetric outbound delay on fresh run), then correct with symmetric probes:
  // verify follower now() NEVER moves backward while slewing down.
  h.adopt('a', { state: 'leader', leader: 'a', run: RUN2 })
  h.advance(5_000_000n)
  h.adopt('b', { state: 'follower', leader: 'a', run: RUN2 })
  // Asymmetric 4ms outbound / 0 return puts initial estimate ~2ms ahead of leader.
  h.deliverOne(4_000_000n, 0n)
  let prev = h.clocks.b.now(true)
  t.ok(prev > h.leaderTrueNow(), 'initial asymmetric probe placed follower ahead of leader')

  for (let step = 0; step < 12; step += 1) {
    const next = h.timers.b.find((entry) => !entry.cancelled)
    h.advance(BigInt(next.ms) * 1_000_000n)
    h.fireNextTimer('b')
    h.deliverOne(50_000n, 50_000n)
    const cur = h.clocks.b.now(true)
    t.ok(cur >= prev, `strictly monotonic step ${step} (${cur} >= ${prev})`)
    prev = cur
  }
  const finalErr = prev > h.leaderTrueNow() ? prev - h.leaderTrueNow() : h.leaderTrueNow() - prev
  t.ok(finalErr < 100_000n, `slewed back into tight sync without going backward (err=${finalErr}ns)`)

  // A delayed ClockRes arriving after run/leader returns to null must NOT fire readyRun.
  h.adopt('a', { state: 'leader', leader: 'a', run: RUN1 })
  h.adopt('b', { state: 'follower', leader: 'a', run: RUN1 })
  const req = h.sent.shift()
  h.clocks.a.onReceive(wire.verifyFrame(req.frame))
  const delayedRes = h.sent.shift()
  h.adopt('b', { state: 'follower', leader: null, run: null })
  t.equal(h.clocks.b.onReceive(wire.verifyFrame(delayedRes.frame)), null,
    'delayed ClockRes after run/leader cleared does not signal readyRun')
  t.equal(h.clocks.b.now(true), null, 'follower clock stays null after reset')
  t.end()
})

test('RunClock estimates oscillator skew and stays accurate across long intervals', t => {
  // Follower crystal runs +100 ppm fast (gains 100us per second relative to leader).
  const h = makeClockHarness({ followerSkewPpm: 100n, clockSyncInterval: 500 })
  h.adopt('a', { state: 'leader', leader: 'a', run: RUN1 })
  h.adopt('b', { state: 'follower', leader: 'a', run: RUN1 })
  h.deliverOne(50_000n, 50_000n)

  // Run 12 seconds of periodic probes so skew estimation converges.
  for (let i = 0; i < 24; i += 1) {
    h.advance(500_000_000n)
    h.fireNextTimer('b')
    h.deliverOne(50_000n, 50_000n)
  }

  // Without further probes for 5 full seconds, an uncompensated +100 ppm clock would drift 500us.
  h.advance(5_000_000_000n)
  const est = h.clocks.b.now(true)
  const truth = h.leaderTrueNow()
  const errNs = est > truth ? est - truth : truth - est
  t.ok(errNs < 100_000n, `skew-compensated clock drifted < 100us over 5s holdover (err=${errNs}ns)`)
  t.end()
})

test('RunClock sample queue caps at maxSamples, drops oldest with warn, and sorts by timestamp', t => {
  const h = makeClockHarness({ maxSamples: 3, clockSyncInterval: 500 })
  h.adopt('a', { state: 'leader', leader: 'a', run: RUN1 })
  h.adopt('b', { state: 'follower', leader: 'a', run: RUN1 })
  h.deliverOne(50_000n, 50_000n)

  // Follower captures a sample at t=10ms, holds in flight; leader samples at t=20ms and t=30ms.
  h.advance(10_000_000n)
  const tsFollower1 = h.clocks.b.sample(Buffer.from('f1'), true)
  const inFlight1 = h.sent.shift()

  h.advance(10_000_000n)
  const tsLeader1 = h.clocks.a.sample(Buffer.from('l1'), true)
  h.advance(10_000_000n)
  const tsLeader2 = h.clocks.a.sample(Buffer.from('l2'), true)

  // Deliver follower's earlier-stamped sample after leader's two samples.
  h.clocks.a.onReceive(wire.verifyFrame(inFlight1.frame))
  t.equal(h.warnings.a.length, 0, 'at capacity (3) emits no warning yet')

  // Adding a 4th sample drops oldest arrival ('l1') and warns.
  h.advance(10_000_000n)
  const tsLeader3 = h.clocks.a.sample(Buffer.from('l3'), true)
  t.equal(h.warnings.a.length, 1, 'overflow warns when dropping oldest sample')

  const drained = h.clocks.a.samples(true)
  t.equal(drained[0], RUN1, 'samples() returns active run')
  t.deepEqual(drained[1].map(([from, ts, buf]) => [from, ts, buf.toString()]), [
    ['b', tsFollower1, 'f1'],
    ['a', tsLeader2, 'l2'],
    ['a', tsLeader3, 'l3'],
  ], 'samples() drops oldest and returns remaining entries sorted ascending by timestamp')
  t.ok(tsLeader1 < tsLeader2 && tsFollower1 < tsLeader2, 'timestamps ordered as expected')

  // Draining again returns empty entries for the same run; follower returns null.
  t.deepEqual(h.clocks.a.samples(true), [RUN1, []], 'second drain is empty')
  t.equal(h.clocks.b.samples(true), null, 'follower samples() returns null')
  t.end()
})

test('cluster end-to-end: synced run clock, Gate-only bypass of ProcA/B, sampling into append, and new run reset', async t => {
  const localClusterFrames = []
  const c = cluster({
    local({ to, frame }) {
      if (to === 'procA' || to === 'procB') {
        const msg = wire.decodeFrame(frame)
        if (msg.type === 'cluster_message') {
          const payload = wire.verifyFrame(msg.frame)
          if (wirePeer.isGatePeer(payload)) {
            localClusterFrames.push(payload)
          }
        }
      }
    },
  })
  try {
    await c.open()
    const leader = c.leader()
    const followers = c.gates().filter((g) => g !== leader)

    t.ok(typeof leader.now() === 'bigint' && leader.now() >= 0n, 'leader now() available immediately')
    await until(() => followers.every((f) => f.now() !== null), 'all followers synced')

    for (const f of followers) {
      const fNow = f.now()
      const lNow = leader.now()
      const diff = fNow > lNow ? fNow - lNow : lNow - fNow
      t.ok(diff < 50_000_000n, `follower ${f.id} now() tracks leader (${diff}ns diff)`)
    }

    // Leader and both followers submit samples; verify they arrive and bypass ProcA/B.
    const t0 = followers[0].sample(Buffer.from('sensor-0'))
    await pause(5)
    const t1 = leader.sample(Buffer.from('sensor-leader'))
    await pause(5)
    const t2 = followers[1].sample(Buffer.alloc(0))
    t.ok(typeof t0 === 'bigint' && typeof t1 === 'bigint' && typeof t2 === 'bigint', 'sample() returns bigint timestamps')

    let collected = null
    await until(() => {
      const batch = leader.samples()
      if (!batch || batch[1].length === 0) return false
      collected = collected ? [batch[0], [...collected[1], ...batch[1]]] : batch
      return collected[1].length === 3
    }, 'all 3 samples received by leader')

    t.equal(collected[0], leader.run, 'samples tagged with active run')
    const byFrom = new Map(collected[1].map(([from, ts, buf]) => [from, { ts, buf }]))
    t.deepEqual(byFrom.get(followers[0].id).buf, Buffer.from('sensor-0'))
    t.equal(byFrom.get(followers[0].id).ts, t0, 'follower timestamp preserved')
    t.deepEqual(byFrom.get(leader.id).buf, Buffer.from('sensor-leader'))
    t.equal(byFrom.get(leader.id).ts, t1)
    t.deepEqual(byFrom.get(followers[1].id).buf, Buffer.alloc(0), 'empty sample buffer supported')
    t.equal(byFrom.get(followers[1].id).ts, t2)

    // Verify user can pack collected samples into a normal append() command.
    const packed = Buffer.alloc(4)
    packed.writeUInt32LE(collected[1].length)
    const [appendRun, , value] = await leader.append(packed)
    t.equal(appendRun, leader.run)
    t.equal(value.readUInt32LE(0), 3, 'packed samples committed via normal append()')

    t.equal(localClusterFrames.length, 0, 'clock and sample frames never entered ProcA or ProcB')
    t.equal(c.errors.length, 0, 'no errors')

    // Stop the old leader; survivors elect a new leader on the SAME run and carry the clock forward monotonically!
    const oldRun = leader.run
    const prevLeaderNow = leader.now()
    const survivors = c.ids.filter((id) => id !== leader.id)
    const prevFollowerNow = new Map(survivors.map((id) => [id, c.nodes.get(id).gate.now()]))
    c.blocked.add(leader.id)
    await c.stopNode(leader.id)
    const failoverLeader = await until(() => c.leader([leader.id]), 'failover leader elected')
    const failoverFollower = c.nodes.get(survivors.find((id) => id !== failoverLeader.id)).gate
    t.equal(failoverLeader.run, oldRun, 'failover leader keeps the same run')
    t.ok(failoverLeader.now() >= prevFollowerNow.get(failoverLeader.id),
      'promoted leader clock continues monotonically without resetting to zero')
    t.ok(failoverLeader.now() + 50_000_000n >= prevLeaderNow,
      'promoted leader clock stays near the old leader timeline')
    await until(() => failoverFollower.leader === failoverLeader.id && failoverFollower.now() !== null,
      'surviving follower follows new leader on same run')
    t.ok(failoverFollower.now() >= prevFollowerNow.get(failoverFollower.id),
      'surviving follower clock continues monotonically across leader switch')

    // Restarting BOTH survivors fresh (run = null) starts a brand-new run and re-anchors clock near zero.
    await Promise.all(survivors.map((id) => c.restart(id)))
    const nextLeader = await until(() => c.leader([leader.id]), 'new leader elected')
    const nextFollower = c.nodes.get(survivors.find((id) => id !== nextLeader.id)).gate
    t.notEqual(nextLeader.run, oldRun, 'fresh quorum started a new run')
    t.ok(nextLeader.now() !== null && nextLeader.now() < 2_000_000_000n, 'new run clock re-anchored near zero')
    await until(() => nextFollower.run === nextLeader.run && nextFollower.now() !== null, 'follower synced to new run')
    t.deepEqual(nextLeader.samples(), [nextLeader.run, []], 'new leader starts with empty sample buffer')
  } finally {
    await c.close()
  }
  t.end()
})

test('cluster with clock sampling disabled sends no clock traffic and rejects API calls', async t => {
  const c = cluster({ opts: { maxSamples: 0, clockSyncInterval: 0 } })
  try {
    await c.open()
    await pause(50)
    const clockTraffic = c.history.filter(({ message }) =>
      ['clock_req', 'clock_res', 'sample'].includes(message.type))
    t.equal(clockTraffic.length, 0, 'no clock or sample RPCs sent when disabled')
    for (const gate of c.gates()) {
      t.throws(() => gate.now(), (err) => err.code === Err.ARGUMENT_ILLEGAL)
      t.throws(() => gate.sample(Buffer.alloc(0)), (err) => err.code === Err.ARGUMENT_ILLEGAL)
      t.throws(() => gate.samples(), (err) => err.code === Err.ARGUMENT_ILLEGAL)
      const waitErr = await gate.awaitEvent('clock').catch((err) => err)
      t.equal(waitErr.code, Err.ARGUMENT_ILLEGAL, 'open disabled gate rejects awaitEvent(clock)')
    }
    t.equal(c.errors.length, 0)
  } finally {
    await c.close()
  }
  t.end()
})

test('clock event fires once per run with ready now(), works with awaitEvent, and does not fire if stopped during change', async t => {
  const c = cluster({ opts: { clockSyncInterval: 40 } })
  try {
    const clockEvents = new Map(c.ids.map((id) => [id, []]))
    for (const gate of c.gates()) {
      gate.on('clock', (run) => {
        clockEvents.get(gate.id).push({ run, now: gate.now(), leader: gate.leader, gateRun: gate.run })
      })
    }
    await c.open()
    const leader = c.leader()
    const followers = c.gates().filter((g) => g !== leader)

    for (const gate of [leader, ...followers]) {
      const readyRun = gate.now() !== null ? gate.run : await gate.awaitEvent('clock')
      t.equal(readyRun, leader.run, `${gate.id} clock ready for active run`)
      t.ok(typeof gate.now() === 'bigint', `${gate.id} now() is ready`)
    }

    // Let multiple steady-state probes run and confirm clock fired exactly once per member.
    await pause(120)
    for (const gate of c.gates()) {
      const seen = clockEvents.get(gate.id)
      t.equal(seen.length, 1, `${gate.id} emitted clock exactly once for run`)
      t.equal(seen[0].run, leader.run)
      t.equal(seen[0].gateRun, leader.run)
      t.ok(seen[0].leader !== null, `${gate.id} had a leader when clock fired`)
      t.ok(typeof seen[0].now === 'bigint', `${gate.id} had non-null now() inside clock listener`)
    }
    t.equal(c.errors.length, 0)
  } finally {
    await c.close()
  }

  // If a change listener stops Gate right as it becomes leader, clock must NOT fire.
  const c2 = cluster()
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
    t.equal(clockFiredAfterStop, false, 'clock never fires after Gate stops inside change listener')
  } finally {
    await c2.close()
  }
  t.end()
})

test('RunClock enforces maxSampleBytes alongside maxSamples', t => {
  const warnings = []
  let nowNs = 0n
  const clock = new RunClock({
    id: 'a',
    nodes: ['a', 'b', 'c'],
    maxSamples: 10,
    maxSampleBytes: 10,
    clockSyncInterval: 500,
    send: () => {},
    warn: (err) => warnings.push(err),
    mono: () => nowNs,
  })
  clock.onStatus({ state: 'leader', leader: 'a', run: '1'.repeat(16), term: 1n, seq: 0n, commitSeq: 0n, followers: [] })
  nowNs += 100n
  clock.sample(Buffer.alloc(4, 1))
  nowNs += 100n
  clock.sample(Buffer.alloc(4, 2))
  t.equal(warnings.length, 0, '8 bytes fits within 10-byte cap')
  nowNs += 100n
  clock.sample(Buffer.alloc(5, 3))
  t.equal(warnings.length, 1, 'evicts oldest sample to respect maxSampleBytes')
  nowNs += 100n
  clock.sample(Buffer.alloc(11, 4))
  t.equal(warnings.length, 2, 'oversized single sample warns and is dropped')
  const [, drained] = clock.samples()
  t.deepEqual(drained.map(([, , data]) => data.length), [4, 5], 'only samples fitting within maxSampleBytes remain')
  t.end()
})

test('RunClock fails stop with MONSTER_ILLEGAL on upper-bit SEU in leader or follower state', t => {
  const h = makeClockHarness()
  h.adopt('a', { state: 'leader', leader: 'a', run: RUN1, term: 1n, seq: 0n, commitSeq: 0n, followers: [] })
  h.advance(5_000_000n)
  t.equal(h.clocks.a.now(true), 5_000_000n)

  // Upper-bit SEU in leader _lastNow fails stop instead of latching.
  h.clocks.a._lastNow |= 1n << 40n
  h.advance(1_000_000n)
  t.throws(() => h.clocks.a.now(true), err => err.code === Err.MONSTER_ILLEGAL, 'leader lastNow SEU fails stop')

  // Upper-bit SEU in leader _runOrigin fails stop.
  h.clocks.a._lastNow = 5_000_000n
  h.clocks.a._runOrigin -= 1n << 40n
  t.throws(() => h.clocks.a.now(true), err => err.code === Err.MONSTER_ILLEGAL, 'leader runOrigin SEU fails stop')

  // Sync follower cleanly, then inject upper-bit SEU in follower _lastNow and _baseRun.
  h.clocks.a.reset()
  h.adopt('a', { state: 'leader', leader: 'a', run: RUN1, term: 1n, seq: 0n, commitSeq: 0n, followers: [] })
  h.adopt('b', { state: 'follower', leader: 'a', run: RUN1, term: 1n, seq: 0n, commitSeq: 0n, followers: [] })
  h.deliverOne(50_000n, 50_000n)
  const savedLast = h.clocks.b._lastNow
  h.clocks.b._lastNow |= 1n << 40n
  h.advance(1_000_000n)
  t.throws(() => h.clocks.b.now(true), err => err.code === Err.MONSTER_ILLEGAL, 'follower lastNow SEU fails stop')
  h.clocks.b._lastNow = savedLast
  h.clocks.b._baseRun += 1n << 40n
  t.throws(() => h.clocks.b.now(true), err => err.code === Err.MONSTER_ILLEGAL, 'follower baseRun SEU fails stop')
  t.end()
})
