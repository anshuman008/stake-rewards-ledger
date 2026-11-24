The two protobuf schemas are vendored unmodified from the Apache-2.0 licensed
`yellowstone-grpc-proto` crate version **14.0.1**, matching the pinned Rust client 17.0.0
and the observed server schema (including bank IDs).
Repository: https://github.com/rpcpool/yellowstone-grpc

They generate only a reflection descriptor at build time. Typed gRPC code comes from the published
crate. Reflection encodes bytes as base64, all 64-bit integers as strings, enums as numbers and
field names as camelCase, matching the stopgap Node recorder. Unknown server extensions beyond
this schema are not decoded; the shared fields consumed by the pipeline are covered by tests.
