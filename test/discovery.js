import test from 'tape'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

function take(f, from, to, type) {
  const index = f.queue.findIndex(item =>
    item.from === from && item.to === to && item.message.type === type)
  if (index < 0) throw new Error(`missing ${type} from ${from} to ${to}`)
  return f.queue.splice(index, 1)[0]
}

function deliver(f, item) {
  f.input(item.to, engine => engine.receive(item.from, item.message))
}

function voteChallenge(f) {
  f.input('a', engine => engine.voteSelf())
  deliver(f, take(f, 'a', 'b', 'vote_request'))
  deliver(f, take(f, 'b', 'a', 'nonce'))
  deliver(f, take(f, 'a', 'b', 'vote_request'))
  return take(f, 'b', 'a', 'nonce_request')
}

test('a delayed nonce reply cannot roll a peer back after two restarts', t => {
  const f = engines()
  try {
    const a = f.nodes.get('a').engine
    f.input('a', engine => engine.voteSelf())
    deliver(f, take(f, 'a', 'b', 'vote_request'))
    deliver(f, take(f, 'b', 'a', 'nonce'))
    const firstRequest = take(f, 'a', 'b', 'vote_request')
    const first = f.restart('b')
    deliver(f, firstRequest)
    const firstReply = take(f, 'b', 'a', 'nonce')
    deliver(f, firstReply)
    t.equal(a.peerNonces.get('b'), first.engine.memberNonce, 'first restart is discovered')

    const secondRequest = take(f, 'a', 'b', 'vote_request')
    const second = f.restart('b')
    deliver(f, secondRequest)
    const secondReply = take(f, 'b', 'a', 'nonce')
    deliver(f, secondReply)
    t.equal(a.peerNonces.get('b'), second.engine.memberNonce, 'second restart is discovered')
    t.equal(firstReply.message.cid, secondReply.message.cid, 'both replies belong to one election request')
    t.equal(firstReply.message.requestedNonce, firstRequest.message.toNonce,
      'reply identifies the startup addressed by its request')
    t.equal(secondReply.message.requestedNonce, secondRequest.message.toNonce)

    const queued = f.queue.length
    deliver(f, firstReply)
    t.equal(a.peerNonces.get('b'), second.engine.memberNonce, 'delayed reply cannot restore the first startup')
    t.equal(f.queue.length, queued, 'delayed reply does not resend the old request')
  } finally { f.close() }
  t.end()
})

test('heartbeat discovery preserves its request and deadline across two nonce redirects', t => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const { engine, proc } = f.leader()
    const peer = [...f.nodes.keys()].find(id => id !== proc.id)
    f.drop = () => true
    f.input(proc.id, leader => leader.heartbeatFollower(leader.replication.get(peer)))
    let outgoing = take(f, proc.id, peer, 'append')
    const { cid } = outgoing.message
    const request = engine.requests.get(cid)
    const timer = request.timer
    const due = engine.executor.timers.get(timer).due
    let firstReply
    for (let i = 0; i < 2; i++) {
      const replacement = f.restart(peer)
      deliver(f, outgoing)
      const reply = take(f, peer, proc.id, 'nonce')
      firstReply ??= reply
      f.tick(5)
      deliver(f, reply)
      outgoing = take(f, proc.id, peer, 'append')
      t.equal(engine.peerNonces.get(peer), replacement.engine.memberNonce, 'current startup is discovered')
      t.equal(outgoing.message.cid, cid, 'redirect keeps the heartbeat RPC identity')
      t.equal(engine.requests.get(cid), request, 'redirect retains the original request')
    }
    t.equal(request.timer, timer, 'redirects keep the original timeout timer')
    t.equal(engine.executor.timers.get(timer).due, due, 'redirects do not renew the deadline')
    t.notOk(engine.discoveries.has(JSON.stringify([peer, cid])),
      'tracked RPC needs no separate discovery record')
    const current = engine.peerNonces.get(peer)
    const queued = f.queue.length
    deliver(f, firstReply)
    t.equal(engine.peerNonces.get(peer), current, 'late first reply cannot roll back the peer')
    t.equal(f.queue.length, queued, 'late first reply cannot resend the heartbeat')
  } finally { f.close() }
  t.end()
})

test('an explicit peer challenge requires the expected recipient nonce echo', t => {
  const f = engines()
  try {
    const b = f.nodes.get('b').engine
    const challenge = voteChallenge(f)
    deliver(f, challenge)
    const reply = take(f, 'a', 'b', 'nonce')
    t.equal(reply.message.requestedNonce, challenge.message.toNonce, 'real reply echoes the challenged startup')
    deliver(f, { ...reply, message: { ...reply.message, requestedNonce: null } })
    t.notOk(b.peerNonces.has('a'), 'wrong echo does not establish the peer')
    t.ok(b.peerChallenges.has('a'), 'wrong echo does not consume the real challenge')
    t.notOk(f.queue.some(item => item.from === 'b' && item.message.type === 'vote'),
      'the buffered vote request has not been admitted')

    deliver(f, reply)
    t.equal(b.peerNonces.get('a'), f.nodes.get('a').engine.memberNonce, 'matching echo confirms the peer')
    t.notOk(b.peerChallenges.has('a'), 'completed challenge is released')
    const vote = take(f, 'b', 'a', 'vote')
    t.equal(vote.message.voteGranted, true, 'confirmed request can now receive a vote')
  } finally { f.close() }
  t.end()
})

test('request timeout prevents a delayed nonce from resending it', t => {
  const f = engines()
  try {
    const a = f.nodes.get('a').engine
    let calls = 0
    let timeoutError
    let cid
    f.input('a', engine => {
      cid = engine.request('b', { type: 'repair_request' }, 5, error => { calls++; timeoutError = error })
    })
    deliver(f, take(f, 'a', 'b', 'repair_request'))
    const reply = take(f, 'b', 'a', 'nonce')
    const key = JSON.stringify(['b', cid])
    const timer = a.requests.get(cid).timer
    f.tick(10)
    t.equal(calls, 1, 'parent request timed out once')
    t.equal(timeoutError.code, Err.RPC_TIMEOUT, 'one repair RPC deadline has its own classification')
    t.notOk(a.requests.has(cid), 'parent request is gone')
    t.notOk(a.discoveries.has(key), 'no discovery outlives the parent request')
    t.notOk(a.executor.timers.has(timer), 'request timer is released')
    deliver(f, reply)
    t.equal(f.queue.length, 0, 'late reply cannot resend the expired request')
    t.notOk(a.peerNonces.has('b'), 'expired exchange does not establish a peer')
  } finally { f.close() }
  t.end()
})

test('leadership cancellation stops pending replication discovery', t => {
  const f = engines()
  try {
    f.drop = item => item.from === 'c' || item.to === 'c'
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const a = f.nodes.get('a').engine
    t.equal(a.state, 'leader', 'two members elect a leader without discovering the third')
    const state = a.replication.get('c')
    const cid = [...state.heartbeatCids][0]
    const key = JSON.stringify(['c', cid])
    const timer = a.requests.get(cid).timer
    const heartbeat = f.history.find(item => item.from === 'a' && item.to === 'c' && item.message.cid === cid)
    deliver(f, heartbeat)
    const reply = take(f, 'c', 'a', 'nonce')
    t.ok(a.requests.has(cid), 'heartbeat waits for the missing member')
    f.input('a', engine => engine.cancelLeadership(new Error('leadership ended')))
    t.notOk(a.requests.has(cid), 'pending heartbeat was cancelled')
    t.notOk(a.discoveries.has(key), 'no discovery outlives the cancelled heartbeat')
    t.notOk(a.executor.timers.has(timer), 'cancelled request retains no timer')
    deliver(f, reply)
    t.equal(f.queue.length, 0, 'late nonce cannot resend the cancelled heartbeat')
  } finally { f.close() }
  t.end()
})

test('stopping an engine releases pending discoveries and peer challenges', t => {
  const f = engines()
  try {
    voteChallenge(f)
    const b = f.nodes.get('b').engine
    f.input('b', engine => engine.voteSelf())
    t.ok(b.discoveries.size > 0, 'outbound election discoveries are pending')
    t.equal(b.peerChallenges.size, 1, 'inbound challenge is pending')
    const timers = [...b.discoveries.values(), ...b.peerChallenges.values()].map(value => value.timer)
    f.input('b', engine => engine.stop())
    t.equal(b.discoveries.size, 0, 'outbound messages are released')
    t.equal(b.peerChallenges.size, 0, 'buffered inbound messages are released')
    t.ok(timers.every(timer => !b.executor.timers.has(timer)), 'discovery timers are cancelled')
  } finally { f.close() }
  t.end()
})

test('lost discovery replies and challenges recover through ordinary protocol retries', t => {
  const f = engines()
  try {
    const dropped = new Set()
    f.drop = item => {
      if (!['nonce', 'nonce_request'].includes(item.message.type)) return false
      const key = JSON.stringify([item.from, item.to, item.message.type])
      if (dropped.has(key)) return false
      dropped.add(key)
      return true
    }
    f.until(() => f.leader()?.engine.admitted.size === 3)
    t.ok(dropped.size > 0, 'discovery traffic was lost')
    f.submit(f.leader().proc.id, [7])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    for (let i = 0; i < 20; i++) f.tick()
    for (const node of f.nodes.values()) {
      t.equal(node.memory.readUInt32LE(), 7, 'member executed the agreed command')
      t.equal(node.calls.length, 1, 'discovery retries did not repeat application work')
      t.equal(node.engine.discoveries.size, 0, 'outbound discovery has settled')
      t.equal(node.engine.peerChallenges.size, 0, 'inbound challenge has settled')
      t.notOk(node.engine.fatalError, 'member remains healthy')
    }
  } finally { f.close() }
  t.end()
})
