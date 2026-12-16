# Pinned upstream adapter

`pi-durable-pg-0.1.0.tgz` is built, without source changes, from
`ai-hermes/pi-lessons`, commit
`9bd5fcaffc528a5f2651fff2738d4868612b5c8f`, directory `apps/pg-storage`.
This includes the lease release / owner fencing ABA fix.

Build: `npm run build` followed by `npm pack --pack-destination <this directory>`,
using the upstream development dependencies. The root `package-lock.json`
records the packaged artifact integrity and runtime dependency versions.
The tarball includes upstream source maps and migrations. It is a generated
vendored dependency, not a fork or a replacement implementation.

Upgrade deliberately: review the new commit, rebuild the artifact, refresh the
lockfile, and rerun the real-PG tests. Do not silently track upstream main.
