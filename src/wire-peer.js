import { create, fromBinary, toBinary } from '@bufbuild/protobuf'
import { BinaryReader } from '@bufbuild/protobuf/wire'
import { PeerSchema, GatePeerSchema } from './proto/peer_pb.js'
import * as Err from './error.js'
import { asBuffer } from './util.js'

const bodyCases = new Map(PeerSchema.oneofs[0].fields.map(field => [field.name, field.localName]))
const gateBodyCases = new Map(GatePeerSchema.oneofs[0].fields.map(field => [field.name, field.localName]))
const GATE_PEER_PREFIX = 0x01

function illegal(message) {
  throw new Err.ErrorWithCode(message, Err.RPC_ILLEGAL)
}

function idBytes(id) {
  if (typeof id !== 'string' || !/^[0-9a-f]{32}$/.test(id)) illegal('invalid peer ID')
  return Buffer.from(id, 'hex')
}

function idHex(bytes) {
  if (bytes.length !== 16) illegal('invalid peer ID length')
  return asBuffer(bytes).toString('hex')
}

function bodyName(message) {
  if (message.type !== 'ack') return message.type
  if (message.ready === true && message.checkpointDigest !== undefined) return 'repair_inventory_ack'
  if (message.pages !== undefined) return 'repair_pages_ack'
  if (message.data !== undefined) return 'repair_ram_ack'
  if (message.results !== undefined) return 'cmd_ack'
  if (message.ready !== undefined) return 'append_ack'
  if (message.seq !== undefined) return 'repair_installed_ack'
  return 'ack'
}

function encodePeer({ to, message }) {
  const name = bodyName(message)
  const bodyCase = bodyCases.get(name)
  if (!bodyCase) illegal('unknown peer RPC')
  let value = message
  if (name === 'nonce' && message.requestedNonce != null) {
    value = { ...message, requestedNonce: idBytes(message.requestedNonce) }
  } else if (name === 'append' && message.data) {
    value = { ...message, data: message.data.map(record => record.entry) }
  } else if (name === 'cmd_ack') {
    value = { ...message, results: message.results.map(([, bytes]) => bytes) }
  }

  const peer = create(PeerSchema, {
    to, from: message.from, cid: idBytes(message.cid), memberNonce: idBytes(message.memberNonce),
    toNonce: message.toNonce == null ? undefined : idBytes(message.toNonce),
    run: message.run == null ? undefined : idBytes(message.run),
    body: { case: bodyCase, value },
  })
  return asBuffer(toBinary(PeerSchema, peer))
}

// Both Procs use the same generator, which writes field 1 (to) first.
// Gate only reads the destination of its own agreed payloads.
function peerDestination(payload) {
  if (payload[0] !== 0x0a) return null
  const reader = new BinaryReader(payload)
  reader.tag()
  return reader.string()
}

function isGatePeer(payload) {
  return Buffer.isBuffer(payload) && payload.length > 0 && payload[0] === GATE_PEER_PREFIX
}

function encodeGatePeer({ to, message }) {
  const bodyCase = gateBodyCases.get(message.type)
  if (!bodyCase) illegal('unknown gate peer RPC')
  let value = message
  if (message.type === 'clock_req' || message.type === 'clock_res') {
    value = { ...message, cid: idBytes(message.cid) }
  }
  const peer = create(GatePeerSchema, {
    to, from: message.from, run: idBytes(message.run),
    body: { case: bodyCase, value },
  })
  const encoded = toBinary(GatePeerSchema, peer)
  const payload = Buffer.allocUnsafe(encoded.length + 1)
  payload[0] = GATE_PEER_PREFIX
  payload.set(encoded, 1)
  return payload
}

function decodeGatePeer(payload) {
  if (!isGatePeer(payload)) illegal('invalid gate peer prefix')
  let peer
  try { peer = fromBinary(GatePeerSchema, payload.subarray(1), { readUnknownFields: false }) }
  catch (error) { throw Err.wrapError(error, Err.FRAME_CORRUPT, 'gate peer message decode ') }
  const { to, from, body } = peer
  if (!to || !from || !body.case) illegal('invalid gate peer envelope')
  const type = GatePeerSchema.field[body.case].name
  const message = { type, from, run: idHex(peer.run) }
  const { $typeName, ...fields } = body.value
  if (type === 'clock_req' || type === 'clock_res') {
    fields.cid = idHex(fields.cid)
  } else if (type === 'sample') {
    fields.data = asBuffer(fields.data)
  }
  return { to, message: Object.assign(message, fields) }
}

function safeNumber(value) {
  const n = Number(value)
  if (!Number.isSafeInteger(n)) illegal('peer integer exceeds Number range')
  return n
}

function decodePeer(payload, currentMemberNonce) {
  let peer
  try { peer = fromBinary(PeerSchema, payload, { readUnknownFields: false }) }
  catch (error) { throw Err.wrapError(error, Err.FRAME_CORRUPT, 'peer message decode ') }
  const { to, from, body } = peer
  if (!to || !from || !body.case) illegal('invalid peer envelope')
  const name = PeerSchema.field[body.case].name
  const type = name.endsWith('_ack') ? 'ack' : name
  const message = {
    type, from, cid: idHex(peer.cid), memberNonce: idHex(peer.memberNonce),
    toNonce: Object.hasOwn(peer, 'toNonce') ? idHex(peer.toNonce) : null,
    run: Object.hasOwn(peer, 'run') ? idHex(peer.run) : null,
  }
  if (currentMemberNonce !== undefined && (message.toNonce !== currentMemberNonce || type === 'nonce_request')) {
    return { to, message }
  }

  // The engine uses Buffers for opaque fields and Numbers for sizes and offsets.
  const { $typeName, ...fields } = body.value
  for (const [key, value] of Object.entries(fields)) {
    if (value instanceof Uint8Array) fields[key] = asBuffer(value)
    else if (Array.isArray(value)) fields[key] = value.map(asBuffer)
    else if (typeof value === 'bigint' && ['code', 'start', 'count', 'ramSize', 'repairPages'].includes(key)) {
      fields[key] = safeNumber(value)
    }
  }
  if (type === 'nonce') fields.requestedNonce = fields.requestedNonce ? idHex(fields.requestedNonce) : null
  if (type === 'append') {
    if (fields.data.length) fields.data = fields.data.map(entry => ({ entry }))
    else delete fields.data
  }
  if (name === 'cmd_ack') fields.results = fields.results.map(bytes => [0, bytes])
  if (name === 'repair_inventory_ack') fields.ready = true
  if (name === 'append_ack' || type === 'repair_status' || type === 'repair_cancel') fields.seq ??= null
  if (type === 'err') {
    fields.code ??= null
    fields.sqlCode ??= null
  }
  return { to, message: Object.assign(message, fields) }
}

export { encodePeer, decodePeer, peerDestination, isGatePeer, encodeGatePeer, decodeGatePeer }
