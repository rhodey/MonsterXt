import * as wirePeer from '../../src/wire-peer.js'
import { checksum, framePayload, verifyFrame } from '../../src/wire.js'

export const decodePeerFrame = frame => wirePeer.decodePeer(verifyFrame(frame))
export function encodePeerFrame(envelope) {
  const payload = wirePeer.encodePeer(envelope)
  return framePayload(payload, checksum(payload))
}
