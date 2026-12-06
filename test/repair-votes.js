import test from 'tape'
import { cluster, counterGuest, until } from './helper.js'
import { decodeFrame } from '../src/wire.js'
import { decodePeerFrame, encodePeerFrame } from './fixtures/peer-frame.js'
import { digestCheckpoint } from '../src/utilm.js'
import { hash, CMD_CHK_BYTES } from '../src/util.js'
import * as Err from '../src/error.js'

const ids = ['a', 'b', 'c', 'd', 'e']

async function admitAll(c) {
  await c.open()
  await until(() => c.nodes.get(c.leader().id).procA.engine.admitted.size === c.ids.length,
    'initial members admitted')
}

test('five-member repair refuses the donor image when the healthy votes disagree', async t => {
  let donor
  let target
  let corruptPin = false
  let capturedHash
  let installs = 0
  const voters = new Set()
  const c = cluster({
    ids,
    createGuest(id) {
      const guest = counterGuest()
      return { ...guest, snapshot() {
        const image = guest.snapshot()
        if (id === donor && corruptPin) {
          corruptPin = false
          image[0] ^= 1
          capturedHash = hash(image)
        }
        return image
      } }
    },
    local({ id, from, to, frame }) {
      if (from !== 'gate') { return }
      const message = decodeFrame(frame)
      if (id === donor && to === 'apply' && message.message?.type === 'repair_ram_pin') {
        corruptPin = true
      }
      if (id === target && to === 'procA' && message.type === 'repair_install') { installs++ }
    },
    transport({ to, from, message }) {
      if (to === donor && message.type === 'repair_report') { voters.add(from) }
    },
  })
  try {
    await admitAll(c)
    const leader = c.leader()
    donor = leader.id
    target = ids.find(id => id !== donor)
    await leader.append(Buffer.from([7]))
    await c.settled()
    const goodHash = hash(c.nodes.get(donor).apply.guest.snapshot())
    await c.restart(target)
    await until(() => c.errors.some(({ id, role, error }) =>
      id === donor && role === 'gate' && error.code === Err.REPAIR_NO_QUORUM),
    'donor rejected by repair votes')
    t.ok(capturedHash && !capturedHash.equals(goodHash), 'pin hashes the corrupted captured bytes')
    t.ok(voters.size >= 2, 'healthy votes make a donor quorum impossible')
    t.notOk(voters.has(target), 'target does not contribute a repair vote')
    t.equal(installs, 0, 'unapproved donor image is never installed')
    t.notOk(c.history.some(({ from, to, message }) => from === donor && to === target &&
      message.type === 'ack' && (message.pages || message.data)), 'no image bytes leave the donor')
    t.notOk(leader.isOpen)
  } finally { await c.close() }
  t.end()
})

test('five-member repair succeeds with one disagreeing healthy follower', async t => {
  let donor
  let target
  let minority
  let badVote = false
  const heldVotes = []
  let installationVotes
  const wrongHash = hash(Buffer.from('minority repair vote')).subarray(0, CMD_CHK_BYTES)
  const c = cluster({
    ids,
    transport({ from, to, frame, message, deliver }) {
      if (to !== donor || message.type !== 'repair_report') { return }
      if (from === minority) {
        const envelope = decodePeerFrame(frame)
        envelope.message.checkpointDigest = wrongHash
        c.nodes.get(to).gate.onReceive(encodePeerFrame(envelope))
        badVote = true
        for (const release of heldVotes.splice(0)) { release() }
        return false
      }
      if (!badVote) { heldVotes.push(deliver); return false }
    },
    local({ id, from, to, frame }) {
      if (id === target && from === 'gate' && to === 'procA' &&
          decodeFrame(frame).type === 'repair_install') {
        installationVotes = new Map(c.nodes.get(donor).procA.engine.repair.reports)
      }
    },
  })
  try {
    await admitAll(c)
    const leader = c.leader()
    donor = leader.id
    const followers = ids.filter(id => id !== donor)
    target = followers[0]
    minority = followers[1]
    await leader.append(Buffer.from([7]))
    await c.settled()
    const goodHash = hash(c.nodes.get(donor).apply.guest.snapshot())
    const replacement = await c.restart(target)
    await until(() => replacement.procA.engine.run === leader.run &&
      !replacement.procA.engine.repairNeeded, 'repair with minority disagreement completes')
    t.ok(badVote)
    t.ok(installationVotes.get(minority).equals(wrongHash))
    const digest = digestCheckpoint(leader.run, replacement.procA.engine.appliedSeq,
      c.nodes.get(donor).apply.moduleHash, goodHash)
    t.equal([...installationVotes.values()].filter(vote => vote.equals(digest)).length, 3,
      'donor and two healthy followers form the configured majority')
    t.notOk(installationVotes.has(target))
    t.deepEqual(replacement.apply.guest.snapshot(), c.nodes.get(donor).apply.guest.snapshot())
    t.equal((await leader.append(Buffer.from([2])))[2].readUInt32LE(), 9)
    await c.settled()
    t.ok(leader.isOpen)
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('a sequence-zero readiness ACK arriving after command one cannot bypass repair', async t => {
  const target = 'c'
  let heldAck
  let heldInstruction
  let holdRepair = true
  let installs = 0
  const c = cluster({
    opts: { electionTimeout: 900 },
    nodeOpts: { a: { electionTimeout: 300 }, c: { electionTimeout: 1200 } },
    transport({ from, to, message, frame, deliver }) {
      if (from === target && message.type === 'ack' && message.ready === true) {
        heldAck ??= { deliver, cid: message.cid }
        return false
      }
      if (to === target && message.type === 'append' && message.repairRequired) {
        heldInstruction = Buffer.from(frame)
        if (holdRepair) { return false }
      }
    },
    local({ id, from, to, frame }) {
      if (id === target && from === 'gate' && to === 'procA' &&
          decodeFrame(frame).type === 'repair_install') { installs++ }
    },
  })
  try {
    await c.open()
    const leader = c.leader()
    t.notEqual(leader.id, target)
    await until(() => heldAck, 'sequence-zero readiness ACK captured')
    await leader.append(Buffer.from([4]))
    const engine = c.nodes.get(leader.id).procA.engine
    t.ok(engine.established)
    t.ok(engine.requests.has(heldAck.cid), 'readiness reply still matches a live heartbeat request')
    const tick = c.nodes.get(leader.id).procA.tickCount
    heldAck.deliver()
    await until(() => c.nodes.get(leader.id).procA.tickCount > tick && heldInstruction,
      'late readiness ACK and repair instruction processed')
    t.notOk(engine.admitted.has(target), 'late readiness does not admit the startup')
    t.equal(c.calls.filter(call => call.id === target).length, 0, 'unadmitted member did not execute command one')
    holdRepair = false
    c.nodes.get(target).gate.onReceive(heldInstruction)
    await until(() => engine.admitted.get(target) === c.nodes.get(target).procA.memberNonce &&
      !c.nodes.get(target).procA.engine.repairNeeded, 'late joiner repaired')
    t.equal(installs, 1)
    const [, seq, value] = await leader.append(Buffer.from([2]))
    t.equal(value.readUInt32LE(), 6)
    await c.settled()
    const last = c.calls.filter(call => call.id === target).at(-1)
    t.deepEqual([last.seq, last.idx], [seq, 0])
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})
