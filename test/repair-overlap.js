import test from 'tape'
import { cluster, until } from './helper.js'
import { decodeFrame } from '../src/wire.js'

for (const operation of ['read', 'release']) {
  test(`repair RAM ${operation} shares a local delivery with synchronous guest execution`, async t => {
    let leaderId
    let targetId
    let heldPeer
    let peerReleased = false
    let batchLocals = false
    const heldLocal = []
    const c = cluster({
      opts: { electionTimeout: 500, appendTimeout: 2000, applyTimeout: 3000 },
      transport({ from, to, message, deliver }) {
        const wanted = operation === 'read'
          ? message.type === 'repair_read' && message.source === 'ram'
          : message.type === 'repair_installed'
        if (from === targetId && to === leaderId && wanted && !peerReleased) {
          heldPeer ??= deliver
          return false
        }
      },
      local({ id, from, to, frame, deliver }) {
        if (!batchLocals || id !== leaderId || from !== 'gate' || to !== 'apply') return
        const decoded = decodeFrame(frame)
        const message = decoded.message ?? decoded
        if (message.type === 'execute' || message.type === `repair_ram_${operation}`) {
          heldLocal.push({ type: message.type, deliver })
          return false
        }
      },
    })
    try {
      await c.open()
      const leader = c.leader()
      leaderId = leader.id
      await until(() => c.nodes.get(leaderId).procA.engine.admitted.size === 3)
      targetId = c.ids.find(id => id !== leaderId)
      await leader.append(Buffer.from([7]))
      await c.settled()
      const target = await c.restart(targetId)
      await until(() => heldPeer, 'target transfer request held')
      batchLocals = true
      const append = leader.append(Buffer.from([2]))
      append.catch(() => {})
      await until(() => heldLocal.some(item => item.type === 'execute'), 'donor execution frame held')
      peerReleased = true
      heldPeer()
      await until(() => heldLocal.length === 2, 'both local frames buffered')
      t.deepEqual(heldLocal.map(item => item.type), ['execute', `repair_ram_${operation}`])
      // Ordered streams may deliver several buffered frames before microtasks run.
      batchLocals = false
      for (const item of heldLocal) item.deliver()
      t.equal((await append)[2].readUInt32LE(), 9, 'the donor command succeeds')
      await until(() => target.procA.engine.repairTarget.completed, 'target installation confirmed')
      await c.settled()
      for (const node of c.nodes.values()) {
        t.equal(node.apply.guest.snapshot().readUInt32LE(), 9, 'repair and catch-up preserve current RAM')
      }
      t.equal(c.nodes.get(leaderId).apply._snapshot, null, 'completion releases the donor snapshot')
      t.ok(leader.isOpen)
      t.deepEqual(c.errors, [])
    } finally { await c.close() }
    t.end()
  })
}
