# Wire encoding

Function notes for [src/wire.js](../src/wire.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `errorToWire`

Produces transportable error details with optional stack information.

### findings

no findings

## `encodePayload`

Encodes a value as an independently decodable MessagePack payload.

### findings

no findings

## `decodePayload`

Decodes a Buffer payload or reports frame corruption.

### findings

- **Accepted limitation (JS only): `msgpackr` does not enforce an explicit nesting limit or pre-check container lengths.**
  MessagePack in MonsterXt is used only for local IPC frames and local DB1 log entries (peer RPCs use protobuf), and the Rust runtime (`rmp_serde`) enforces `MAX_DEPTH` and caps container pre-allocation natively.

## `framePayload`

Packages encoded payload bytes with the supplied checksum.

### findings

no findings

## `encodeFrame`

Encodes a value as a checksummed frame.

### findings

no findings

## `verifyFrame`

Returns the payload after checking frame completeness and integrity.

### findings

no findings
