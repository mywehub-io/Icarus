# Integration guide

Icarus no longer holds a runner, a client or the embedded runtime. They moved into Elysium after v0.40.0
(`elysium/internal/transport/runner`, `elysium/internal/transport/client`, `elysium/internal/engine/...`,
`elysium/internal/nodes/embedded/...`), and Elysium is the only service that runs nodes. v0.40.0 is the last
tag that has them; see the [README](../README.md#execution-lives-in-elysium) for where each package went.

A service integrates with Icarus through the packages that stay:

- [pkg/message](../pkg/message/README.md): the workflow message, embedded nodes, results, and the JetStream
  message service.
- `pkg/execspec/flatoutput`: read one node's output out of a unit's flat output (`ExtractNodeData`), or every
  node's (`PriorOutputsFromFlat`).
- [pkg/storage](../pkg/storage/README.md), `pkg/fileref`, `pkg/filestore`: blob storage and file references.
- [pkg/schema](../pkg/schema/README.md): JSON, CSV and HL7 v2 schema validation.
- [pkg/errors](../pkg/errors/README.md): typed errors and their gRPC codes.
