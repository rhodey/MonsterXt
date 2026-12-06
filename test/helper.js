import { Gate } from '../src/gate.js'
import { MonsterProc } from '../src/proc.js'
import { MonsterApply } from '../src/apply.js'
import { decodePeerFrame } from './fixtures/peer-frame.js'
import { hash } from '../src/util.js'

const roles = ['procA', 'procB']
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

async function until(check, message = 'condition', timeout = 5_000) {
  const end = Date.now() + timeout
  while (Date.now() < end) {
    const value = check()
    if (value) { return value }
    await pause(5)
  }
  throw new Error(`timed out waiting for ${message}`)
}

function counterGuest() {
  const ram = Buffer.alloc(8)
  return {
    init() { ram.fill(0) },
    step(buffer, seq, idx) {
      if (seq === 1n && idx === 0) { ram.fill(0) }
      const increment = buffer.length >= 4 ? buffer.readUInt32LE(0) : buffer[0] ?? 0
      const value = (ram.readUInt32LE(0) + increment) >>> 0
      ram.writeUInt32LE(value, 0)
      ram.writeUInt32LE(ram.readUInt32LE(4) + 1, 4)
      return Buffer.from(ram.subarray(0, 4))
    },
    snapshot() { return Buffer.from(ram) },
    swap(image) { image.copy(ram) },
  }
}

function cluster(options = {}) {
  const ids = options.ids ?? ['a', 'b', 'c']
  const nodes = new Map()
  const history = []
  const errors = []
  const warnings = []
  const events = []
  const calls = []
  const blocked = new Set()
  const timers = new Set()
  let stopped = false
  const schedule = (fn, ms) => {
    if (!ms) { return fn() }
    const timer = setTimeout(() => { timers.delete(timer); fn() }, ms)
    timers.add(timer)
  }
  const settings = {
    electionTimeout: 150, appendTimeout: 1_000,
    tickInterval: 5, localTimeout: 60_000,
    repairTimeout: 5_000, keepTarget: 0,
    ...options.opts,
  }

  function makeNode(id) {
    const members = {}
    const nodeSettings = { ...settings, ...options.nodeOpts?.[id] }
    const localSend = (from) => (to, frame) => {
      if (stopped) { return }
      const receiver = members[to]
      const deliver = () => receiver?.onReceive(frame, from)
      if (options.local?.({ id, from, to, frame, deliver, members }) === false) { return }
      return schedule(deliver, options.localDelay ?? 0)
    }
    const send = (to, frame) => {
      if (stopped || blocked.has(id) || blocked.has(to)) { return }
      const decoded = decodePeerFrame(frame)
      history.push({ from: id, to, message: decoded.message, frame })
      const receiver = nodes.get(to)?.gate
      const deliver = () => receiver?.onReceive(frame)
      if (options.transport?.({ from: id, to, frame, message: decoded.message, deliver }) === false) { return }
      return schedule(deliver, options.delay ?? 0)
    }
    members.gate = new Gate(id, ids, send, localSend('gate'), nodeSettings)
    for (const role of roles) {
      members[role] = new MonsterProc(role, id, ids, localSend(role), nodeSettings)
    }
    const createGuest = () => {
      const guest = options.createGuest ? options.createGuest(id) : counterGuest()
      return {
        init: () => guest.init(),
        step: (buffer, seq, idx) => {
          calls.push({ id, buffer, seq, idx })
          return guest.step(buffer, seq, idx)
        },
        snapshot: () => guest.snapshot(),
        swap: (image) => guest.swap(image),
      }
    }
    members.apply = new MonsterApply(id, localSend('apply'), options.wasm ?? createGuest, {
      moduleHash: options.moduleHash ?? hash(Buffer.from('test counter guest')),
    })
    for (const [role, member] of Object.entries(members)) {
      member.on('error', (error) => errors.push({ id, role, error }))
      member.on('warn', (error) => warnings.push({ id, role, error }))
      if (role === 'gate') {
        for (const type of ['cmd', 'sync', 'change']) {
          member.on(type, (event) => events.push({ id, type, event }))
        }
      }
    }
    nodes.set(id, members)
    return members
  }
  ids.forEach(makeNode)
  const gates = () => [...nodes.values()].map((node) => node.gate)
  const leader = (excluding = []) => gates().find((gate) => {
    const engine = nodes.get(gate.id).procA.engine
    return !excluding.includes(gate.id) && gate.isOpen && gate.state === 'leader' &&
      engine.ready && engine.admitted.size >= engine.quorum
  })
  const open = async () => {
    await Promise.all(gates().map((gate) => gate.open()))
    await until(() => leader(), 'ready leader')
    await until(() => [...nodes.values()].every((node) =>
      node.procA.engine.appliedSeq >= 0n), 'setup on all nodes')
  }
  const settled = async () => {
    await until(() => [...nodes.values()].filter((node) => node.gate.isOpen).every((node) =>
      roles.every((role) => node[role].engine.pendingApply === null &&
        node[role].engine.pendingCommand === null &&
        node[role].engine.appliedSeq === node[role].engine.commitSeq)), 'settled command protocol')
  }
  const stopNode = async (id) => {
    const node = nodes.get(id)
    await node.gate.close().catch(() => {})
    for (const role of roles) { node[role].close() }
    await node.apply.close()
  }
  const restart = async (id) => {
    await stopNode(id)
    const node = makeNode(id)
    await node.gate.open()
    return node
  }
  const close = async () => {
    await Promise.all(ids.map(stopNode))
    stopped = true
    for (const timer of timers) { clearTimeout(timer) }
    timers.clear()
  }
  return {
    ids, nodes, settings, history, errors, warnings, events, calls, blocked,
    gates, leader, makeNode, open, settled, close, stopNode, restart,
  }
}

export { cluster, until, pause, roles, counterGuest }
