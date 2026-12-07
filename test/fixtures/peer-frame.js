import * as wirePeer from '../../src/wire-peer.js'
import { checksum, framePayload, verifyFrame } from '../../src/wire.js'

export function decodePeerFrame(frame) {
  const payload = verifyFrame(frame)
  return wirePeer.isGatePeer(payload) ? wirePeer.decodeGatePeer(payload) : wirePeer.decodePeer(payload)
}
export function encodePeerFrame(envelope) {
  const payload = wirePeer.encodePeer(envelope)
  return framePayload(payload, checksum(payload))
}
