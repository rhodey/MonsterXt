import test from 'tape'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

const advance = (f, ms) => {
  while (ms > 0) {
    const step = Math.min(ms, 5)
    f.tick(step)
    ms -= step
  }
}
const requests = f => f.history.filter(item => item.from === 'a' && item.message.type === 'vote_request')

test('a peer starting after the first vote request can elect the candidate in the same term', t => {
  const f = engines()
  try {
    let online = false
    f.drop = item => item.to === 'c' || item.from === 'c' || !online
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const a = f.nodes.get('a').engine
    const cid = a.voteCid
    const term = a.term
    const deadline = a.executor.timers.get(a.electionTimer).due
    t.equal(requests(f).filter(item => item.to === 'b').length, 1, 'initial request missed the offline peer')
    advance(f, 20)
    f.restart('b')
    online = true
    advance(f, 24)
    t.equal(a.state, 'candidate', 'the candidate is still waiting for its first retry')
    t.equal(a.executor.timers.get(a.electionTimer).due, deadline)
    advance(f, 1)
    t.equal(a.state, 'leader', 'the first periodic retry reaches the newly started peer')
    t.equal(a.term, term, 'no new election term was needed')
    t.equal(a.now, 45, 'election completes before the original election deadline')
    t.ok(requests(f).every(item => item.message.cid === cid && item.message.term === term),
      'discovery and retransmission preserve the election identity')
    t.notOk(a.executor.timers.has(a.voteTimer), 'winning cancels vote retries')
    const count = requests(f).length
    advance(f, 90)
    t.equal(requests(f).length, count, 'leadership sends no further vote requests')
    t.equal(a.fatalError, null)
  } finally { f.close() }
  t.end()
})

for (const loss of ['request', 'vote', 'nonce']) {
  test(`vote retransmission recovers a lost ${loss} without advancing the term`, t => {
    const f = engines()
    try {
      let dropped = false
      f.drop = ({ from, to, message }) => {
        if (from === 'c' || to === 'c') return true
        const match = loss === 'request'
          ? from === 'a' && to === 'b' && message.type === 'vote_request' && message.toNonce !== null
          : from === 'b' && to === 'a' && message.type === loss
        if (!dropped && match) { dropped = true; return true }
        return false
      }
      f.input('a', engine => engine.voteSelf())
      f.flush()
      const a = f.nodes.get('a').engine
      const cid = a.voteCid
      const term = a.term
      t.ok(dropped)
      t.equal(a.state, 'candidate')
      advance(f, 45)
      t.equal(a.state, 'leader')
      t.equal(a.term, term)
      t.equal(a.voteCid, cid)
      t.equal(f.nodes.get('b').proc.store.log.elec.votedFor, 'a', 'retries preserve the same granted vote')
    } finally { f.close() }
    t.end()
  })
}

test('delayed and duplicate election votes remain bound to the original candidate request', t => {
  const f = engines({}, ['a', 'b', 'c', 'd', 'e'])
  try {
    const held = []
    f.drop = item => {
      if (item.to === 'a' && item.message.type === 'vote') { held.push(item); return true }
      return false
    }
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const a = f.nodes.get('a').engine
    const deadline = a.executor.timers.get(a.electionTimer).due
    const b = held.find(item => item.from === 'b')
    const c = held.find(item => item.from === 'c')
    advance(f, 90)
    t.equal(a.executor.timers.get(a.electionTimer).due, deadline, 'retries never extend the election deadline')
    t.equal(a.state, 'candidate')
    t.ok(requests(f).every(item => item.message.cid === b.message.cid && item.message.term === b.message.term))
    for (let i = 0; i < 2; i++) f.input('a', engine => engine.receive(b.from, b.message))
    t.equal(a.votes.size, 2, 'a repeated reply still contributes only one peer vote')
    t.equal(a.state, 'candidate', 'self and one peer cannot win a five-member election')
    f.input('a', engine => engine.receive(c.from, c.message))
    f.flush()
    t.equal(a.state, 'leader', 'original replies remain usable after retransmissions')
    t.notOk(a.executor.timers.has(a.voteTimer))
  } finally { f.close() }
  t.end()
})

test('lost vote replies do not postpone the next election or retain the previous retry timer', t => {
  const f = engines()
  try {
    const held = []
    f.drop = item => {
      if (item.to === 'a' && item.message.type === 'vote') { held.push(item); return true }
      return false
    }
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const a = f.nodes.get('a').engine
    const cid = a.voteCid
    const term = a.term
    const retryTimer = a.voteTimer
    const deadline = a.executor.timers.get(a.electionTimer).due
    advance(f, deadline)
    t.equal(a.term, term + 1n, 'the original election deadline starts the next term')
    t.notEqual(a.voteCid, cid, 'a new election gets a new CID')
    t.notOk(a.executor.timers.has(retryTimer), 'the previous election resend timer was retired')
    const oldReply = held[0]
    f.input('a', engine => engine.receive(oldReply.from, oldReply.message))
    t.equal(a.votes.size, 1, 'the prior term reply cannot count in the next election')
    const count = requests(f).filter(item => item.message.cid === cid).length
    advance(f, 45)
    t.equal(requests(f).filter(item => item.message.cid === cid).length, count,
      'the old request is not retransmitted after the term changes')
    t.ok(requests(f).some(item => item.message.cid === a.voteCid))
    t.equal(a.fatalError, null, 'fresh candidates may retry failed elections')
  } finally { f.close() }
  t.end()
})

for (const exit of ['follower', 'stop', 'fatal']) {
  test(`vote retransmission stops on ${exit}`, t => {
    const f = engines()
    try {
      f.drop = () => true
      f.input('a', engine => engine.voteSelf())
      f.flush()
      const a = f.nodes.get('a').engine
      const timer = a.voteTimer
      const count = requests(f).length
      f.input('a', engine => {
        if (exit === 'follower') engine.advanceTerm(engine.term + 1n)
        else if (exit === 'stop') engine.stop()
        else engine.fatal(new Err.ErrorWithCode('test failure', Err.RAFT_ILLEGAL))
      })
      t.notOk(a.executor.timers.has(timer))
      advance(f, 90)
      t.equal(requests(f).length, count, 'retired election emits no vote requests')
    } finally { f.close() }
    t.end()
  })
}
