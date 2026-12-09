import { SQLiteLog } from '../../src/log.js'

const toBuf = (value) => value === null ? null : Buffer.from(JSON.stringify(value))
const toEntry = (value, term = 1n) => ({
  term,
  entry: Buffer.isBuffer(value) ? value : Buffer.from(value),
})

function logFixture(t, name, opts={}) {
  const logs = []
  const create = () => {
    const log = new SQLiteLog(opts)
    logs.push(log)
    return log
  }
  t.teardown(() => logs.forEach((log) => log.close()))
  return { create }
}

export { logFixture, toBuf, toEntry }
