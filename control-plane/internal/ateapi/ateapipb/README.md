# ateapi generated code

Vendored verbatim from `go.ate.dev/substrate` tag `v1.1.0`, path
`api/ateapi/v1/` (`ateapi.proto`, `ateapi.pb.go`, `ateapi_grpc.pb.go`,
`source.go`). Do not edit these generated files by hand.

## P3a fork compatibility review (#176)

The [fork branch proto at `4f693f2`](https://github.com/warjiang/substrate/blob/4f693f2487c0612da31091a2305800df316ee2d9/api/ateapi/v1/ateapi.proto)
differs from the vendored v1.1.0 schema. The template, update, suspend and
revert RPC signatures are unchanged. The fork adds
`ACTOR_METADATA_FIELD_ACTIVATION_UID` for system-info volumes, `EgressRule.tcp`
and external-volume reference policy APIs. Both the enum and the egress field
can appear within an `ActorTemplate`. Dropping fork-only fields from a clone
can change the template's behavior.

The [fork verification report](https://github.com/ai-hermes/vela/pull/195#issuecomment-8225647767)
identifies `v1.2.0-imgvol.1` as an image tag. The fork has no matching Git tag,
so the branch comparison alone does not establish the image's source revision.
The `Control` service in both schemas lacks a version RPC. P3a needs an
image-to-source revision and a trusted version source for each configured
ate-api endpoint before enabling the gate.
