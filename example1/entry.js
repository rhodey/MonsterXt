import { readFileSync } from 'node:fs'
import { Gate, MonsterProc, MonsterApply } from '../src/index.js'

const wasm = readFileSync(new URL('../target/step.wasm', import.meta.url))
const nodeIds = ['1', '2', '3']
const nodesById = new Map()

function createNode(id) {
  const send = (to, frame) => {
    return nodesById.get(to).onReceive(frame)
  }

  const local = new Map()
  const localSend = (from) => (to, frame) => {
    return local.get(to).onReceive(frame, from)
  }

  const gate = new Gate(id, nodeIds, send, localSend('gate'))
  local.set('gate', gate)
  for (const role of ['procA', 'procB']) {
    local.set(role, new MonsterProc(role, id, nodeIds, localSend(role)))
  }
  local.set('apply', new MonsterApply(id, localSend('apply'), wasm))

  for (const [role, component] of local) {
    component.on('error', (err) => console.error(`${id}/${role}`, err))
  }

  nodesById.set(id, gate)
  return gate
}

const nodes = nodeIds.map(createNode)
try {
  await Promise.all(nodes.map((node) => node.open()))
  await Promise.all(nodes.map((node) => node.awaitLeader()))
  const leader = nodes.find((node) => node.state === 'leader')

  for (const sample of [1n, 2n]) {
    const input = Buffer.alloc(8)
    input.writeBigUInt64LE(sample)
    const [run, seq, value] = await leader.append(input)
    console.log(run, seq, value.readBigUInt64LE()) // 1n, then 3n
  }
} finally {
  await Promise.all(nodes.map((node) => node.close()))
}
