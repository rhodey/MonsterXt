# Cluster RPCs

[peer.proto](../src/proto/peer.proto) defines the `Peer` envelope for protocol RPCs and the separate `GatePeer` envelope for Gate-only run clock and sample traffic, shared by Node and Rust. The public API uses hex for generated IDs. `Peer` carries an optional monotonic `uint64` `cid` (omitted on one-way messages) and an 8-byte `fixed64` `run` (and `repair_nonce` on repair control messages); `GatePeer` carries an 8-byte `fixed64` `run` and correlates clock replies by `t1`. Log entries, command results, sample payloads, and repair data travel as opaque bytes.

After editing the schema, run `npm install` and `npm run generate:peer` from the repository root. The Rust generator must be on PATH and can be installed with `cargo install --locked --version 0.5.0 protoc-gen-prost`. Both generated files are checked in.

## `bodyName` and `encodePeer`

Encode a named engine message and its destination, choosing the reply body that carries the ACK's fields.

### findings

no findings

## `peerDestination`

Reads the destination of an agreed peer payload for Gate to forward.

### findings

- Gate reads field 1 first on locally generated output. Both local Procs run the same encoder.

## `isGatePeer`, `encodeGatePeer`, and `decodeGatePeer`

Distinguish, encode, and decode Gate-only `GatePeer` payloads (`clock_req`, `clock_res`, `sample`) prefixed with a leading `0x01` byte under the transport checksum. Because protobuf field number `0` is illegal, no valid `Peer` payload can begin with `0x01`.

### findings

no findings

## `decodePeer`

Restores a named engine message, including exact sequences and binary results.

### findings

no findings
