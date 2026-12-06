# Cluster RPCs

[peer.proto](../src/proto/peer.proto) defines the peer envelope and its RPC bodies for Node and Rust. The public API uses hex for generated IDs. The peer envelope carries their 16 bytes. Log entries, command results, and repair data travel as opaque bytes.

After editing the schema, run `npm install` and `npm run generate:peer` from the repository root. The Rust generator must be on PATH and can be installed with `cargo install --locked --version 0.5.0 protoc-gen-prost`. Both generated files are checked in.

## `bodyName` and `encodePeer`

Encode a named engine message and its destination, choosing the reply body that carries the ACK's fields.

### findings

no findings

## `peerDestination`

Reads the destination of an agreed peer payload for Gate to forward.

### findings

- Gate reads field 1 first on locally generated output. Both local Procs run the same encoder.

## `decodePeer`

Restores a named engine message, including exact sequences and binary results. Stale recipient nonces supply only the header used by discovery.

### findings

no findings
