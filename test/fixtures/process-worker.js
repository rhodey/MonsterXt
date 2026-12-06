import { readFileSync } from 'node:fs'
import { MonsterProc, MonsterApply, udxClient } from '../../src/index.js'

const [role, id, socketPath, wasmPath] = process.argv.slice(2)
const connection = await udxClient(socketPath)
const localSend = (to, frame) => {
  if (to !== 'gate') { throw new Error('unexpected local destination') }
  connection.write(frame)
}
const component = role === 'apply'
  ? new MonsterApply(id, localSend, readFileSync(wasmPath))
  : new MonsterProc(role, id, ['a', 'b', 'c'], localSend, {
    electionTimeout: 500, appendTimeout: 3_000, localTimeout: 3_000,
    repairTimeout: 10_000, repairPages: 8,
  })
let exiting = false
component.on('error', () => {
  if (!exiting) {
    exiting = true
    setTimeout(() => process.exit(1), 100)
  }
})
connection.on('data', frame => component.onReceive(frame, 'gate'))
connection.on('error', () => process.exit(1))
connection.on('close', () => process.exit(0))
