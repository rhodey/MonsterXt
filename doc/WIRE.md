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

no findings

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
