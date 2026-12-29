import { readFileSync } from 'node:fs'
import { MonsterApply, udxClient } from '../src/index.js'

const [id, socketPath, wasmPath] = process.argv.slice(3)
const socket = await udxClient(socketPath)
const localSend = (to, frame) => {
  if (to !== 'gate') { throw new Error(`unexpected local destination: ${to}`) }
  socket.write(frame)
}

const proc = new MonsterApply(id, localSend, readFileSync(wasmPath))
proc.on('error', (err) => {
  console.error(`${id}/apply`, err.message, err)
  process.exit(1)
})
socket.on('data', (frame) => proc.onReceive(frame, 'gate'))
socket.on('error', (err) => {
  console.error(`${id}/apply/socket`, err.message, err)
  process.exit(1)
})
socket.on('close', () => process.exit(1))
