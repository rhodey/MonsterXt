import { create, fromBinary, toBinary } from '@bufbuild/protobuf'
import { BinaryReader } from '@bufbuild/protobuf/wire'
import { PeerSchema, GatePeerSchema } from './proto/peer_pb.js'
import * as Err from './error.js'
import { asBuffer, FRAME_CHK_BYTES, isRun, isCid } from './util.js'
import { maxFrameBytes } from './wire.js'

const bodyCases = new Map(PeerSchema.oneofs[0].fields.map(field => [field.name, field.localName]))
const gateBodyCases = new Map(GatePeerSchema.oneofs[0].fields.map(field => [field.name, field.localName]))
const GATE_PEER_PREFIX = 0x01
const REPAIR_NONCE_TYPES = new Set([
  'repair_request',
  'repair_status',
  'repair_read',
  'repair_installed',
  'repair_cancel',
])

function illegal(message) {
  throw new Err.ErrorWithCode(message, Err.RPC_ILLEGAL)
}

function checkPeerLength(length) {
  if (length === 0 || length > maxFrameBytes() - FRAME_CHK_BYTES) {
    throw new Err.ErrorWithCode('peer payload length is illegal', Err.FRAME_CORRUPT)
  }
}

function nonce64ToBigInt(id) {
  if (!isRun(id)) illegal('invalid peer nonce')
  return BigInt(`0x${id}`)
}

function bigIntToNonce64(value) {
  if (typeof value !== 'bigint' || value === 0n) illegal('invalid peer nonce')
  return value.toString(16).padStart(16, '0')
}

function rpcCid(value) {
  if (!isCid(value)) illegal('invalid peer cid')
  return value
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
  if (typeof to !== 'string' || to.length === 0 ||
      typeof message?.from !== 'string' || message.from.length === 0) {
    illegal('invalid peer envelope')
  }
  const name = bodyName(message)
  const bodyCase = bodyCases.get(name)
  if (!bodyCase) illegal('unknown peer RPC')
  let value = message
  if (name === 'append' && message.data) {
    value = { ...message, data: message.data.map(record => ({ term: record.term, entry: record.entry })) }
  } else if (name === 'cmd_ack') {
    value = { ...message, results: message.results.map(([, bytes]) => bytes) }
  } else if (REPAIR_NONCE_TYPES.has(name) && message.repairNonce != null) {
    value = { ...message, repairNonce: nonce64ToBigInt(message.repairNonce) }
  } else if (name === 'clock_req') {
    if (typeof message.t1 !== 'bigint') illegal('clock_req t1 is illegal')
    const dissent = message.dissent ?? 0
    if (dissent !== -1 && dissent !== 0 && dissent !== 1) illegal('clock_req dissent is illegal')
    value = dissent === 0 ? { t1: message.t1 } : { t1: message.t1, dissent }
  } else if (name === 'clock_res') {
    if (typeof message.t1 !== 'bigint' || typeof message.t2 !== 'bigint' || typeof message.t3 !== 'bigint') {
      illegal('clock_res timestamps are illegal')
    }
  }

  const peer = create(PeerSchema, {
    to,
    from: message.from,
    cid: message.cid === undefined ? undefined : rpcCid(message.cid),
    run: message.run == null ? undefined : nonce64ToBigInt(message.run),
    body: { case: bodyCase, value },
  })
  const payload = asBuffer(toBinary(PeerSchema, peer))
  checkPeerLength(payload.length)
  return payload
}

// Both Procs use the same generator, which writes field 1 (to) first.
// Gate only reads the destination of its own agreed payloads.
function peerDestination(payload) {
  if (payload[0] !== 0x0a) return null
  try {
    const reader = new BinaryReader(payload)
    reader.tag()
    return reader.string()
  } catch {
    illegal('invalid peer destination')
  }
}

function isGatePeer(payload) {
  return Buffer.isBuffer(payload) && payload.length > 0 && payload[0] === GATE_PEER_PREFIX
}

function encodeGatePeer({ to, message }) {
  if (typeof to !== 'string' || to.length === 0 ||
      typeof message?.from !== 'string' || message.from.length === 0) {
    illegal('invalid gate peer envelope')
  }
  const bodyCase = gateBodyCases.get(message.type)
  if (!bodyCase) illegal('unknown gate peer RPC')
  const peer = create(GatePeerSchema, {
    to,
    from: message.from,
    run: nonce64ToBigInt(message.run),
    body: { case: bodyCase, value: message },
  })
  const encoded = toBinary(GatePeerSchema, peer)
  checkPeerLength(encoded.length + 1)
  const payload = Buffer.allocUnsafe(encoded.length + 1)
  payload[0] = GATE_PEER_PREFIX
  payload.set(encoded, 1)
  return payload
}

function decodeGatePeer(payload) {
  if (!isGatePeer(payload)) illegal('invalid gate peer prefix')
  checkPeerLength(payload.length)
  let peer
  try { peer = fromBinary(GatePeerSchema, payload.subarray(1), { readUnknownFields: false }) }
  catch (error) { throw Err.wrapError(error, Err.FRAME_CORRUPT, 'gate peer message decode ') }
  const { to, from, body } = peer
  if (!to || !from || !body.case) illegal('invalid gate peer envelope')
  const type = GatePeerSchema.field[body.case].name
  const message = { type, from, run: bigIntToNonce64(peer.run) }
  const { $typeName, ...fields } = body.value
  if (type === 'sample') {
    if (typeof fields.timestamp !== 'bigint') illegal('sample timestamp is illegal')
    fields.data = asBuffer(fields.data)
  } else {
    illegal('unknown gate peer RPC')
  }
  return { to, message: Object.assign(message, fields) }
}

function safeNumber(value) {
  const n = Number(value)
  if (!Number.isSafeInteger(n)) illegal('peer integer exceeds Number range')
  return n
}

function decodePeer(payload) {
  if (!Buffer.isBuffer(payload) && !(payload instanceof Uint8Array)) {
    throw new Err.ErrorWithCode('peer payload length is illegal', Err.FRAME_CORRUPT)
  }
  checkPeerLength(payload.length)
  let peer
  try { peer = fromBinary(PeerSchema, payload, { readUnknownFields: false }) }
  catch (error) { throw Err.wrapError(error, Err.FRAME_CORRUPT, 'peer message decode ') }
  const { to, from, body } = peer
  if (!to || !from || !body.case) illegal('invalid peer envelope')
  const name = PeerSchema.field[body.case].name
  const type = name.endsWith('_ack') ? 'ack' : name
  const message = {
    type,
    from,
    run: Object.hasOwn(peer, 'run') ? bigIntToNonce64(peer.run) : null,
  }
  if (Object.hasOwn(peer, 'cid')) {
    message.cid = rpcCid(peer.cid)
  }

  // The engine uses Buffers for opaque fields and Numbers for sizes and offsets.
  const { $typeName, ...fields } = body.value
  for (const [key, value] of Object.entries(fields)) {
    if (value instanceof Uint8Array) fields[key] = asBuffer(value)
    else if (Array.isArray(value)) fields[key] = value.map(v => v instanceof Uint8Array ? asBuffer(v) : v)
    else if (typeof value === 'bigint' && ['code', 'start', 'count', 'ramSize', 'repairPages'].includes(key)) {
      fields[key] = safeNumber(value)
    }
  }
  if (REPAIR_NONCE_TYPES.has(name) && Object.hasOwn(fields, 'repairNonce')) {
    fields.repairNonce = bigIntToNonce64(fields.repairNonce)
  }
  if (type === 'append') {
    if (fields.data.length) {
      fields.data = fields.data.map(item => ({ term: item.term, entry: asBuffer(item.entry) }))
    } else {
      delete fields.data
    }
  }
  if (name === 'cmd_ack') fields.results = fields.results.map(bytes => [0, bytes])
  if (name === 'repair_inventory_ack') fields.ready = true
  if (name === 'append_ack' || type === 'repair_status' || type === 'repair_cancel') fields.seq ??= null
  if (type === 'err') {
    fields.code ??= null
    fields.sqlCode ??= null
  }
  if (name === 'clock_req') {
    if (typeof fields.t1 !== 'bigint') illegal('clock_req t1 is illegal')
    fields.dissent ??= 0
    if (fields.dissent !== -1 && fields.dissent !== 0 && fields.dissent !== 1) {
      illegal('clock_req dissent is illegal')
    }
  } else if (name === 'clock_res') {
    if (typeof fields.t1 !== 'bigint' || typeof fields.t2 !== 'bigint' || typeof fields.t3 !== 'bigint') {
      illegal('clock_res timestamps are illegal')
    }
  }
  return { to, message: Object.assign(message, fields) }
}

export { encodePeer, decodePeer, peerDestination, isGatePeer, encodeGatePeer, decodeGatePeer }
