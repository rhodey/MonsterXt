import { readFileSync } from 'node:fs'
import test from 'tape'
import { create, toBinary } from '@bufbuild/protobuf'
import { GatePeerSchema } from '../src/proto/peer_pb.js'
import * as Err from '../src/error.js'
import * as wirePeer from '../src/wire-peer.js'

const bigints = new Set(['cid', 'term', 'termP', 'seq', 'cmdSeq', 'seqP', 'commitSeq', 'logSeq'])
const large = Buffer.alloc(32 * 1024, 0x5a)
const digest = Buffer.alloc(16, 0xee)
const fixture = JSON.parse(readFileSync(new URL('./fixtures/peer-rpcs.json', import.meta.url), 'utf8'),
  (key, value, context) => {
    if (bigints.has(key) && typeof value === 'number') return BigInt(context.source)
    if (value === 'DIGEST') return [...digest]
    if (value === '$large') return [...large]
    return value
  })
import { CMD_CHK_BYTES } from '../src/util.js'

function asFixture(value) {
  if (Buffer.isBuffer(value)) return [...value]
  if (Array.isArray(value)) return value.map(asFixture)
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, field]) => [key, asFixture(field)]))
  }
  return value
}

test('cluster RPCs read protobuf frames captured from Node and Rust', t => {
  for (const { message, body, oneWay } of fixture.cases) {
    // The capture uses the default digest width.
    if (CMD_CHK_BYTES !== digest.length && (message.digest || message.db1Hash || message.checkpointDigest)) continue
    const header = oneWay ? fixture.oneWayHeader : fixture.header
    const base = oneWay ? fixture.oneWayPeer : fixture.peer
    const payload = Buffer.from(header + body.replace('$large', large.toString('hex')), 'hex')
    const expected = { to: fixture.to, message: { ...base, ...message } }
    const decoded = wirePeer.decodePeer(payload)
    t.deepEqual(asFixture(decoded), expected, message.type)
    t.deepEqual(wirePeer.decodePeer(wirePeer.encodePeer(decoded)), decoded, message.type + ' round trip')
  }
  t.end()
})

test('peer frames accept reordered protobuf fields and reject zero cid or run', t => {
  const { body } = fixture.cases[0]
  const reordered = Buffer.from(body + fixture.header, 'hex')
  const standard = Buffer.from(fixture.header + body, 'hex')
  t.deepEqual(wirePeer.decodePeer(reordered), wirePeer.decodePeer(standard))
  // A later occurrence of singular cid=0 overrides the original and must be rejected.
  t.throws(() => wirePeer.decodePeer(Buffer.concat([standard, Buffer.from([0x18, 0x00])])))
  // A later occurrence of singular run=0 overrides the original and must be rejected.
  t.throws(() => wirePeer.decodePeer(Buffer.concat([standard, Buffer.from([0x21, 0, 0, 0, 0, 0, 0, 0, 0])])))
  t.end()
})

test('wire-peer rejects empty envelope names, corrupt destination bytes, and missing gate timestamps', t => {
  const validMsg = { type: 'ack', from: 'a', cid: 1n, run: '0000000000000001', term: 1n }
  t.throws(() => wirePeer.encodePeer({ to: '', message: validMsg }),
    (err) => err.code === Err.RPC_ILLEGAL)
  t.throws(() => wirePeer.encodePeer({ to: 'b', message: { ...validMsg, from: '' } }),
    (err) => err.code === Err.RPC_ILLEGAL)

  const validGate = { type: 'sample', from: 'a', run: '0000000000000001', timestamp: 1n, data: Buffer.from([1]) }
  t.throws(() => wirePeer.encodeGatePeer({ to: '', message: validGate }),
    (err) => err.code === Err.RPC_ILLEGAL)
  t.throws(() => wirePeer.encodeGatePeer({ to: 'b', message: { ...validGate, from: '' } }),
    (err) => err.code === Err.RPC_ILLEGAL)

  t.throws(() => wirePeer.peerDestination(Buffer.from([0x0a, 0xff])),
    (err) => err.code === Err.RPC_ILLEGAL)

  const raw = create(GatePeerSchema, { to: 'a', from: 'b', run: 1n, body: { case: 'sample', value: { data: new Uint8Array([1, 2]) } } })
  const payload = Buffer.concat([Buffer.from([0x01]), Buffer.from(toBinary(GatePeerSchema, raw))])
  t.throws(() => wirePeer.decodeGatePeer(payload),
    (err) => err.code === Err.RPC_ILLEGAL, 'sample missing required timestamp')

  t.throws(() => wirePeer.encodePeer({ to: 'a', message: { type: 'clock_req', from: 'b', run: '0000000000000001', t1: 1n, dissent: 2 } }),
    (err) => err.code === Err.RPC_ILLEGAL, 'clock_req rejects out-of-range dissent')
  t.end()
})
