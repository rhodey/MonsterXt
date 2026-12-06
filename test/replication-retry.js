import test from 'tape'
import { unpack } from 'msgpackr'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

const advance = (f, ms) => {
  while (ms > 0) {
    const step = Math.min(ms, 10)
    f.tick(step)
    ms -= step
  }
}

function fixture() {
  const f = engines()
  f.input('a', engine => engine.voteSelf())
  f.flush()
  f.until(() => f.nodes.get('a').engine.admitted.size === 3)
  return f
}

for (const kind of ['cmd', 'sync', 'paired', 'repair_begin']) {
  for (const loss of ['request', 'ack']) {
    test(`${kind} replication recovers three lost ${loss}s within the original deadline`, t => {
      const f = fixture()
      try {
        const leader = f.nodes.get('a')
        if (kind === 'repair_begin') {
          f.submit('a', [7])
          f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
        }
        const attempts = []
        const heldOutcomes = []
        let holdOutcomes = kind === 'paired'
        let cid
        let acks = 0
        const matches = message => {
          const types = message.data.map(record => unpack(record.entry).type)
          if (kind === 'paired') return types.join(',') === 'sync,cmd'
          return types.includes(kind)
        }
        f.drop = item => {
          const { from, to, message } = item
          if (holdOutcomes && to === 'a' && message.type === 'monster_outcome') {
            heldOutcomes.push(item)
            return true
          }
          if (from === 'a' && message.type === 'append' && message.data && matches(message)) {
            if (to === 'c') return true
            if (to === 'b') {
              cid ??= message.cid
              if (message.cid === cid) {
                const waiting = leader.engine.requests.get(cid)
                attempts.push({ message, time: leader.engine.now,
                  deadline: leader.proc.executor.timers.get(waiting.timer).due })
                return loss === 'request' && attempts.length <= 3
              }
            }
          }
          if (loss === 'ack' && from === 'b' && to === 'a' && message.type === 'ack' && message.cid === cid) {
            return ++acks <= 3
          }
          return false
        }
        let target
        if (kind === 'repair_begin') target = f.restart('c')
        else {
          f.submit('a', [7])
          if (kind === 'paired') {
            f.submit('a', [2])
            holdOutcomes = false
            f.queue.push(...heldOutcomes)
            f.flush()
          }
        }
        f.until(() => attempts.length > 0)
        const original = attempts[0]
        const lastSeq = original.message.seqP + BigInt(original.message.data.length)
        const waiter = [...leader.engine.appendWaiters].find(item => item.seq === lastSeq)
        const commitDeadline = leader.proc.executor.timers.get(waiter.timer).due
        f.until(() => attempts.length === 4)
        t.deepEqual(attempts.map(item => item.time - original.time), [0, 300, 600, 900],
          'three resends fit inside appendTimeout without an additional retry delay')
        t.deepEqual(attempts.map(item => item.message), Array(4).fill(original.message),
          'every resend preserves the same CID and data')
        t.deepEqual(attempts.map(item => item.deadline), Array(4).fill(original.deadline),
          'retries never renew the request deadline')
        t.equal(commitDeadline, original.time + 1000, 'commitment retains its full original budget')
        t.ok(leader.engine.commitSeq >= lastSeq, 'the fourth attempt commits before the deadline')
        t.equal(leader.engine.fatalError, null)
        if (kind === 'repair_begin') {
          f.until(() => !target.engine.repairNeeded && target.engine.appliedSeq >= lastSeq)
          t.equal(target.results.filter(message => message.type === 'repair_install').length, 1)
          t.equal(f.history.filter(item => item.from === 'a' && item.message.type === 'repair_ram_pin').length, 1)
        }
        const count = kind === 'paired' ? 2 : 1
        t.equal(leader.calls.length, count, 'leader executes each input once')
        t.equal(f.nodes.get('b').calls.length, count, 'retransmission does not repeat follower execution')
        advance(f, 310)
        t.equal(attempts.length, 4, 'completion cancels the periodic resend')
        t.equal(leader.engine.fatalError, null, 'successful commitment cancels its deadline')
      } finally { f.close() }
      t.end()
    })
  }
}

test('an original replication ACK delayed beyond the resend interval remains usable', t => {
  const f = fixture()
  try {
    const leader = f.nodes.get('a')
    const attempts = []
    const held = []
    let cid
    f.drop = item => {
      const { from, to, message } = item
      if (from === 'a' && message.type === 'append' && message.data) {
        if (to === 'c') return true
        if (to === 'b') {
          cid ??= message.cid
          if (message.cid === cid) attempts.push(message)
        }
      }
      if (from === 'b' && to === 'a' && message.type === 'ack' && message.cid === cid) {
        held.push(item)
        return true
      }
      return false
    }
    f.submit('a', [5])
    advance(f, 450)
    t.equal(attempts.length, 2)
    t.equal(leader.engine.commitSeq, 0n)
    t.equal(leader.calls.length, 0)
    const originalAck = held[0]
    f.drop = () => false
    f.input('a', engine => engine.receive(originalAck.from, originalAck.message))
    f.flush()
    t.equal(leader.engine.appliedSeq, 2n, 'the original ACK commits CMD and allows SYNC to finish')
    t.notOk(leader.engine.requests.has(cid), 'completion retires the original tracked request')
    f.input('a', engine => engine.receive(held[1].from, held[1].message))
    f.flush()
    advance(f, 700)
    t.equal(f.history.filter(item => item.from === 'a' && item.to === 'b' && item.message.cid === cid).length, 2,
      'late duplicate ACKs cannot restart retransmission')
    t.equal(leader.calls.length, 1)
    t.equal(f.nodes.get('b').calls.length, 1)
    t.equal(leader.engine.fatalError, null)
  } finally { f.close() }
  t.end()
})

test('retransmission cannot extend commitment past appendTimeout despite healthy heartbeats', t => {
  const f = fixture()
  try {
    const leader = f.nodes.get('a')
    const attempts = []
    f.drop = ({ from, to, message }) => {
      if (from === 'a' && message.type === 'append' && message.data) {
        if (to === 'b') attempts.push(leader.engine.now)
        return true
      }
      return false
    }
    f.submit('a', [1])
    const start = leader.engine.now
    advance(f, 990)
    t.deepEqual(attempts.map(time => time - start), [0, 300, 600, 900])
    t.equal(leader.engine.followers.length, 2, 'both followers continue acknowledging heartbeats')
    t.equal(leader.engine.fatalError, null, 'the original budget is still available')
    advance(f, 10)
    t.ok(leader.engine.fatalError, 'failure to commit ends the run at the original deadline')
    t.ok(leader.results.some(message => message.code === Err.APPEND_TIMEOUT),
      'the quorum commitment deadline retains the caller append classification')
    t.equal(leader.engine.commitSeq, 0n)
    t.equal(leader.proc.executor.timers.size, 0, 'fatal clears resends and all other runnable work')
  } finally { f.close() }
  t.end()
})

test('a replication error cancels periodic resends before normal backtracking', t => {
  const f = fixture()
  try {
    const leader = f.nodes.get('a')
    let original
    f.drop = item => {
      if (item.from === 'a' && item.message.type === 'append' && item.message.data) {
        if (item.to === 'b') original ??= item
        return true
      }
      return false
    }
    f.submit('a', [8])
    const state = leader.engine.replication.get('b')
    const retryTimer = state.retryTimer
    const b = f.nodes.get('b').engine
    f.input('a', engine => engine.receive('b', {
      type: 'err', from: 'b', cid: original.message.cid, term: engine.term, run: engine.run,
      memberNonce: b.memberNonce, toNonce: engine.memberNonce,
      code: Err.REPL_BACKTRACK, message: 'missing predecessor', logSeq: -1n
    }))
    f.flush()
    t.notOk(leader.proc.executor.timers.has(retryTimer), 'the old periodic resend is cancelled')
    t.notEqual(state.cid, original.message.cid, 'backtracking starts a different data request')
    advance(f, 310)
    t.equal(f.history.filter(item => item.from === 'a' && item.to === 'b' &&
      item.message.cid === original.message.cid).length, 1, 'the rejected range is never retransmitted')
  } finally { f.close() }
  t.end()
})

test('one missing replication ACK reports RPC_TIMEOUT while quorum commits normally', t => {
  const f = fixture()
  try {
    const leader = f.nodes.get('a')
    const cids = new Set()
    f.drop = ({ from, to, message }) => {
      if (from === 'a' && to === 'b' && message.type === 'append' && message.data)
        cids.add(message.cid)
      return from === 'b' && to === 'a' && message.type === 'ack' && cids.has(message.cid)
    }
    f.submit('a', [6])
    f.until(() => f.diagnostics.some(({ id, type, error }) =>
      id === 'a' && type === 'warn' && error.code === Err.RPC_TIMEOUT))
    t.equal(leader.engine.appliedSeq, 2n, 'the other follower committed CMD and SYNC')
    t.ok(leader.results.some(message => message.clientId && message.type === 'ack'),
      'the caller succeeded despite one missing replication ACK')
    t.notOk(leader.engine.fatalError, 'one peer timeout does not end the run')
    t.notOk(f.diagnostics.some(({ error }) => error.code === Err.APPEND_TIMEOUT),
      'there was no quorum append timeout')
    f.drop = () => false
    f.until(() => leader.engine.replication.get('b').matchIndex === leader.engine.seq)
    t.equal(f.nodes.get('b').calls.length, 1, 'replication retries do not execute the command twice')
  } finally { f.close() }
  t.end()
})

test('a forwarded command reply deadline remains APPEND_TIMEOUT', t => {
  const f = fixture()
  try {
    let cid
    f.drop = ({ from, to, message }) => {
      if (from === 'b' && message.type === 'fwd_cmd') cid = message.cid
      return from === 'a' && to === 'b' && message.type === 'ack' && message.cid === cid
    }
    f.submit('b', [5])
    const follower = f.nodes.get('b')
    f.until(() => follower.results.some(message => message.clientId && message.type === 'err'))
    const error = follower.results.find(message => message.clientId && message.type === 'err')
    t.equal(error.code, Err.APPEND_TIMEOUT, 'forwarding retains the whole-command deadline code')
    t.ok([...f.nodes.values()].every(node => node.engine.appliedSeq === 2n),
      'the command committed despite loss of its caller reply')
    t.notOk(follower.engine.fatalError, 'caller timeout does not stop the forwarding member')
  } finally { f.close() }
  t.end()
})

test('lost one-way CMD and SYNC announcements recover through acknowledged periodic heartbeats', t => {
  const f = fixture()
  try {
    const leader = f.nodes.get('a').engine
    const hints = []
    f.drop = item => {
      if (item.from !== 'a' || item.to === 'gate' || item.message.type !== 'commit') return false
      hints.push(item)
      return true
    }
    f.submit('a', [7])
    t.equal(leader.commitSeq, 1n)
    t.deepEqual(hints.map(item => item.to).sort(), ['b', 'c'])
    t.ok(hints.every(item => !leader.requests.has(item.message.cid)), 'one-way sends create no request timer')
    t.ok(['b', 'c'].every(id => f.nodes.get(id).calls.length === 0))
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    t.equal(hints.filter(item => item.message.seq === 2n).length, 2, 'idle SYNC was announced immediately')
    for (const id of ['b', 'c']) {
      const beat = f.history.find(({ from, to, message: m }) =>
        from === 'a' && to === id && m.type === 'append' && !m.data && m.commitSeq === 2n)
      t.ok(f.history.some(item => item.from === id && item.message.type === 'ack' && item.message.cid === beat.message.cid))
    }
    f.drop = () => false
    f.queue.push(...hints.reverse())
    f.flush()
    t.ok(hints.every(hint => !f.history.some(item => item.to === 'a' && item.message.cid === hint.message.cid)),
      'replayed announcements produce no ACK')
    t.ok([...f.nodes.values()].every(node => node.calls.length === 1 && node.engine.appliedSeq === 2n))
  } finally { f.close() }
  t.end()
})

test('the next CMD carries the preceding SYNC commit only to peers it can reach immediately', t => {
  const f = fixture()
  try {
    const held = []
    const syncCids = new Set()
    f.drop = item => {
      const { from, to, message } = item
      if (from === 'a' && message.type === 'append' && message.data?.some(row => unpack(row.entry).type === 'sync')) syncCids.add(message.cid)
      if (to === 'a' && message.type === 'ack' && syncCids.has(message.cid)) {
        held.push(item)
        return true
      }
      return false
    }
    f.submit('a', [7])
    f.submit('a', [2])
    const ack = held.find(item => item.from === 'b')
    f.input('a', engine => engine.receive(ack.from, ack.message))
    const toPeer = id => f.queue.filter(item => item.to === id).map(item => item.message)
    const b = toPeer('b')
    t.deepEqual(b.map(m => m.type), ['append'])
    t.equal(b[0].commitSeq, 2n)
    t.equal(unpack(b[0].data[0].entry).type, 'cmd')
    t.deepEqual(toPeer('c').map(m => [m.type, m.seq]), [['commit', 2n]])
    f.drop = () => false
    f.queue.push(...held.filter(item => item.from === 'c'))
    f.flush()
    t.ok([...f.nodes.values()].every(node => node.engine.appliedSeq === 4n && node.calls.length === 2))
  } finally { f.close() }
  t.end()
})

test('fresh data appends carry missed commit positions without waiting for a heartbeat', t => {
  const f = fixture()
  try {
    const follower = f.nodes.get('c')
    const start = f.history.length
    f.drop = item => item.to === 'c' && item.message.type === 'commit'
    f.submit('a', [7])
    t.equal(follower.engine.appliedSeq, 1n, 'the SYNC data append also commits the first CMD')
    f.submit('a', [2])
    t.equal(follower.engine.appliedSeq, 3n, 'the next CMD and SYNC carry both intervening commits')
    t.equal(follower.memory.readUInt32LE(), 9)
    const appends = f.history.slice(start).filter(item => item.to === 'c' && item.message.type === 'append')
    t.deepEqual(appends.map(item => item.message.commitSeq), [0n, 1n, 2n, 3n])
    t.ok(appends.every(item => item.message.data), 'there was no periodic heartbeat')
  } finally { f.close() }
  t.end()
})
