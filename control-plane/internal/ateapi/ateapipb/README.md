# ateapi schema and Go bindings

`ateapi.proto` is vendored verbatim from [`warjiang/substrate@4f693f2`](https://github.com/warjiang/substrate/tree/4f693f2487c0612da31091a2305800df316ee2d9/api/ateapi/v1).
The generated Go bindings use the v1.1.0 wire-compatible RPC subset from
`go.ate.dev/substrate/api/ateapi/v1`. P3a uses those RPCs on both platforms.
Whole-message protobuf cloning and binary marshaling preserve fork fields that
are unknown to the v1.1.0 bindings.

Set `SUBSTRATE_IMAGE_VOLUME_SWAP=enabled` on the control plane only when all
configured ate-api endpoints support the fork's suspended image volume update.
The default, including an unrecognized value, preserves v1.1.0 behavior.
Configuration is read at client construction. Template materialization also
requires the caller to supply an explicit profile or registration opt-in.
