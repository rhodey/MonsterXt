import { Packr, Unpackr } from 'msgpackr'
import { RESERVE_START_SPACE } from 'msgpackr/pack'
import * as Err from './error.js'
import { FRAME_CHK_BYTES, hash, envPositiveInt } from './util.js'

const MAX_FRAME_BYTES = 64 * 1024 * 1024
const MAX_SLAB_BYTES = 64 * 1024
const RESET_SLAB = Buffer.allocUnsafeSlow(8 * 1024)

function maxFrameBytes() {
  const limit = envPositiveInt('XT_MAX_FRAME_BYTES', MAX_FRAME_BYTES)
  if (limit <= 16 || limit > 0xffff_ffff) {
    throw new Err.ErrorWithCode('XT_MAX_FRAME_BYTES is illegal', Err.ARGUMENT_ILLEGAL)
  }
  return limit
}

const encoder = new Packr({ useRecords: false, sequential: false })
const decoder = new Unpackr({ useRecords: false, int64AsType: 'bigint' })
const copyDecoder = new Unpackr({ useRecords: false, int64AsType: 'bigint', copyBuffers: true })

const errorFromWire = (value) => Err.wrapError(value)

function errorToWire(error, includeStack = true) {
  const err = Err.wrapError(error)
  const value = { message: err.message, code: err.code, sqlCode: err.sqlCode }
  if (includeStack && typeof err.stack === 'string') { value.stack = err.stack }
  return value
}

function detachEncoded(packed, limit) {
  const oversizeSlab = packed.buffer.byteLength > MAX_SLAB_BYTES
  if (oversizeSlab) {
    encoder.useBuffer(RESET_SLAB)
    encoder.position = RESET_SLAB.length
  }
  if (packed.length === 0 || packed.length > limit) {
    throw new Err.ErrorWithCode('message exceeds frame limit', Err.FRAME_CORRUPT)
  }
  if (oversizeSlab && packed.buffer.byteLength > packed.length * 2) {
    return Buffer.from(packed)
  }
  return packed
}

const checksum = (payload) => hash(payload).subarray(0, FRAME_CHK_BYTES)
function encodePayload(value) {
  const limit = maxFrameBytes() - FRAME_CHK_BYTES
  return detachEncoded(encoder.pack(value), limit)
}

function decodePayload(payload) {
  try {
    const limit = maxFrameBytes() - FRAME_CHK_BYTES
    if (!Buffer.isBuffer(payload)) { throw new Error('payload must be Buffer') }
    if (payload.length === 0 || payload.length > limit) {
      throw new Error('payload length is illegal')
    }
    return (payload.buffer.byteLength > MAX_SLAB_BYTES ? copyDecoder : decoder).unpack(payload)
  } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    throw Err.wrapError(err, Err.FRAME_CORRUPT, 'message decode ')
  }
}

function framePayload(payload, hash) {
  const limit = maxFrameBytes() - FRAME_CHK_BYTES
  if (!Buffer.isBuffer(payload) || payload.length === 0 || payload.length > limit) {
    throw new Err.ErrorWithCode('frame length is illegal', Err.FRAME_CORRUPT)
  }
  if (!Buffer.isBuffer(hash) || hash.length !== FRAME_CHK_BYTES) {
    throw new Err.ErrorWithCode('frame checksum length is illegal', Err.FRAME_CORRUPT)
  }
  return Buffer.concat([hash, payload])
}

function encodeFrame(value) {
  const limit = maxFrameBytes()
  // Encode directly after the space reserved for the checksum.
  const frame = detachEncoded(encoder.pack(value, RESERVE_START_SPACE | FRAME_CHK_BYTES), limit)
  checksum(frame.subarray(FRAME_CHK_BYTES)).copy(frame, 0)
  return frame
}

function verifyFrame(frame) {
  const limit = maxFrameBytes()
  if (!Buffer.isBuffer(frame) || frame.length <= FRAME_CHK_BYTES) {
    throw new Err.ErrorWithCode('frame is incomplete', Err.FRAME_CORRUPT)
  }
  if (frame.length > limit) {
    throw new Err.ErrorWithCode('frame exceeds maximum length', Err.FRAME_CORRUPT)
  }
  const payload = frame.subarray(FRAME_CHK_BYTES)
  if (!checksum(payload).equals(frame.subarray(0, FRAME_CHK_BYTES))) {
    throw new Err.ErrorWithCode('frame checksum differs', Err.FRAME_CORRUPT)
  }
  return payload
}

const decodeFrame = (frame) => decodePayload(verifyFrame(frame))

export {
  MAX_FRAME_BYTES, maxFrameBytes,
  encodePayload, decodePayload, checksum, framePayload,
  encodeFrame, verifyFrame, decodeFrame, errorToWire, errorFromWire,
}
