import { readFileSync } from 'node:fs'
import test from 'tape'
import * as wirePeer from '../src/wire-peer.js'
import { CMD_CHK_BYTES, raftSchemas } from '../src/util.js'

const sequences = new Set(['term', 'seq', 'cmdSeq', 'seqP', 'commitSeq', 'logSeq'])
const large = Buffer.alloc(32 * 1024, 0x5a)
const digest = Buffer.alloc(16, 0xee)
const fixture = JSON.parse(readFileSync(new URL('./fixtures/peer-rpcs.json', import.meta.url), 'utf8'),
  (key, value, context) => {
    if (sequences.has(key) && typeof value === 'number') return BigInt(context.source)
    if (value === 'DIGEST') return [...digest]
    if (value === '$large') return [...large]
    return value
  })

function asFixture(value) {
  if (Buffer.isBuffer(value)) return [...value]
  if (Array.isArray(value)) return value.map(asFixture)
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, field]) => [key, asFixture(field)]))
  }
  return value
}

test('cluster RPCs read protobuf frames captured from Node and Rust', t => {
  for (const { message, body } of fixture.cases) {
    // The capture uses the default digest width.
    if (CMD_CHK_BYTES !== digest.length && (message.digest || message.db1Hash || message.checkpointDigest)) continue
    const header = message.toNonce === null ? fixture.discoveryHeader : fixture.header
    const payload = Buffer.from(header + body.replace('$large', large.toString('hex')), 'hex')
    const expected = { to: fixture.to, message: { ...fixture.peer, ...message } }
    const decoded = wirePeer.decodePeer(payload)
    t.deepEqual(asFixture(decoded), expected, message.type)
    t.deepEqual(wirePeer.decodePeer(wirePeer.encodePeer(decoded)), decoded, message.type + ' round trip')
  }
  t.end()
})

test('a stale append can trigger nonce discovery even if its body is incomplete', t => {
  const payload = Buffer.from(fixture.header + '3a00', 'hex') // empty Append
  const { message } = wirePeer.decodePeer(payload, 'e'.repeat(32))
  t.deepEqual(message, { ...fixture.peer, type: 'append' })
  t.notOk(raftSchemas.append.safeParse(wirePeer.decodePeer(payload, fixture.peer.toNonce).message).success)
  t.end()
})

test('peer frames accept reordered protobuf fields and require a 16-byte CID', t => {
  const { body } = fixture.cases[0]
  const reordered = Buffer.from(body + fixture.header, 'hex')
  const standard = Buffer.from(fixture.header + body, 'hex')
  t.deepEqual(wirePeer.decodePeer(reordered), wirePeer.decodePeer(standard))
  // A later occurrence of the singular CID field overrides the original.
  t.throws(() => wirePeer.decodePeer(Buffer.concat([standard, Buffer.from([0x1a, 1, 0xaa])])))
  t.end()
})
