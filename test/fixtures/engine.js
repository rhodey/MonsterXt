import { ProtocolStore } from '../../src/storage.js'
import { Executor } from '../../src/executor.js'
import { Random } from '../../src/random.js'
import { RepairEngine } from '../../src/repair/repair-engine.js'
import { RepairDb1 } from '../../src/repair/repair-db1.js'
import * as util from '../../src/util.js'
import * as utilm from '../../src/utilm.js'

function engines(options = {}, ids = ['a', 'b', 'c']) {
  const nodes = new Map()
  const queue = []
  const history = []
  const diagnostics = []
  const restarts = new Map()
  let time = 0
  const fixture = { nodes, queue, history, diagnostics, drop: () => false }
  const moduleHash = util.hash(Buffer.from('mock module'))
  function make(id) {
    const memory = Buffer.alloc(4)
    const store = new ProtocolStore()
    store.open()
    const proc = {
      id,
      nodes: ids,
      store,
      executor: new Executor(),
      random: new Random(Buffer.alloc(16, id.charCodeAt(0))),
      output(to, message) {
        queue.push({ from: id, to, message })
      },
      queueLocalEvent(type, error) {
        diagnostics.push({ id, type, error })
      }
    }
    proc._repair1 = new RepairDb1(proc)
    const engine = new RepairEngine(proc, {
      electionTimeout: 150,
      appendTimeout: 1000,
      repairTimeout: 3000,
      ...options
    })
    const node = { proc, engine, memory, calls: [], results: [], pins: new Map() }
    nodes.set(id, node)
    input(node, () => engine.start({ moduleHash, ramHash: util.hash(memory) }))
    return node
  }
  function input(node, action) {
    if (node.engine.fatalError) return
    node.engine.tickCount++
    node.proc.store.db.exec('BEGIN IMMEDIATE')
    try {
      node.proc.executor.run(time, action)
      node.proc.store.db.exec('COMMIT')
      node.engine.afterCommit()
    } catch (error) {
      if (node.proc.store.db.isTransaction) node.proc.store.db.exec('ROLLBACK')
      throw error
    }
  }
  function apply(node, message) {
    const engine = node.engine
    const reply = {
      type: 'ack',
      cid: message.cid,
      tickCount: message.tickCount,
      run: message.run,
      seq: message.seq
    }
    if (message.type === 'execute') {
      const outcomes = []
      for (const bytes of message.items) {
        node.calls.push({ seq: message.seq, bytes })
        node.memory.writeUInt32LE(
          (node.memory.readUInt32LE() + (bytes.length ? bytes.readUInt32LE() : 0)) >>> 0
        )
        outcomes.push([0, Buffer.from(node.memory)])
      }
      const ramHash = util.hash(node.memory)
      reply.ramHash = ramHash
      reply.moduleHash = moduleHash
      reply.outcomes = outcomes
      reply.receipt = {
        seq: message.seq,
        entry_hash: message.entryHash,
        local_digest: utilm.digestCmd(message.run, message.seq, moduleHash, ramHash, outcomes)
      }
      input(node, () => engine.receiveApply(reply))
    } else if (message.type === 'repair_ram_pin') {
      const image = Buffer.from(node.memory)
      node.pins.set(message.seq, image)
      Object.assign(reply, { ramHash: util.hash(image), moduleHash, size: image.length })
      input(node, () => engine.receiveRepairRamPinResult(reply))
    } else if (message.type === 'repair_ram_stage') {
      if (message.offset === 0) node.staged = []
      node.staged.push(Buffer.from(message.data))
      Object.assign(reply, { offset: message.offset, size: message.data.length })
      input(node, () => engine.repairTarget.onRamStaged(reply))
    } else if (message.type === 'repair_ram_release') {
      node.pins.delete(message.seq)
      input(node, () => engine.receiveRepairRamReleaseResult(reply))
    } else if (message.type === 'repair_ram_read') {
      Object.assign(reply, {
        offset: message.offset,
        data: node.pins.get(message.seq).subarray(message.offset, message.offset + message.length)
      })
      input(node, () => engine.receiveRepairRamReadResult(reply))
    } else throw new Error(`unknown Apply type ${message.type}`)
  }
  fixture.input = (id, action) => input(nodes.get(id), () => action(nodes.get(id).engine))
  fixture.flush = () => {
    let limit = 5000
    while (queue.length) {
      if (--limit === 0) throw new Error('engine output loop')
      const item = queue.shift()
      history.push(item)
      if (fixture.drop(item)) continue
      const node = nodes.get(item.from)
      if (item.to === 'gate') {
        node.results.push(item.message)
        if (item.message.type === 'repair_install') {
          const msg = item.message
          const target = node.engine.repairTarget.active
          node.proc.store.install(Buffer.concat(target.db1), msg.run, msg.seq, msg.db1Hash)
          target.db1 = []
          Buffer.concat(node.staged ?? []).copy(node.memory)
          node.staged = null
          node.engine.reloadInstalled(msg.run, msg.seq)
          input(node, () =>
            node.engine.repairTarget.onInstalled({
              cid: msg.cid, run: msg.run, seq: msg.seq,
              moduleHash: node.engine.wasmId.moduleHash,
              ramHash: util.hash(node.memory),
            })
          )
        }
      } else if (item.to === 'apply') apply(node, item.message)
      else {
        const recipient = nodes.get(item.to)
        input(recipient, () => recipient.engine.receive(item.from, item.message))
      }
    }
  }
  fixture.tick = (amount = 10) => {
    time += amount
    for (const node of nodes.values()) input(node, () => {})
    fixture.flush()
  }
  fixture.until = (condition, limit = 1000) => {
    for (let i = 0; i < limit && !condition(); i++) fixture.tick()
    if (!condition())
      throw new Error(
        `condition timeout ${JSON.stringify([...nodes].map(([id, n]) => [id, n.engine.state, n.engine.ready, n.engine.fatalError?.message]))}`
      )
  }
  fixture.leader = () =>
    [...nodes.values()].find((node) => node.engine.state === 'leader' && !node.engine.fatalError)
  fixture.submit = (id, values) => {
    const items = values.map((value) => {
      const b = Buffer.alloc(4)
      b.writeUInt32LE(value)
      return b
    })
    input(nodes.get(id), () => nodes.get(id).engine.submit('request'.repeat(5), items))
    fixture.flush()
  }
  fixture.restart = (id) => {
    const old = nodes.get(id)
    old.engine.stop()
    old.proc.store.close()
    const incarnation = (restarts.get(id) ?? 1) + 1
    restarts.set(id, incarnation)
    const node = make(id)
    const seed = Buffer.alloc(16, id.charCodeAt(0))
    seed[0] = (seed[0] + incarnation) & 0xff
    node.proc.random = node.engine.random = new Random(seed)
    node.engine.nextCid = BigInt(node.proc.random.int(1, 0xffffffff))
    return node
  }
  fixture.close = () => {
    for (const node of nodes.values()) {
      node.engine.stop()
      node.proc.store.close()
    }
  }
  for (const id of ids) make(id)
  return fixture
}
export { engines }
