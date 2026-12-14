# Configuration reference

The runner's environment variables (`ICARUS_RUNNER_WORKERS`, `ICARUS_RUNNER_WORKER_MULTIPLIER`,
`ICARUS_RUNNER_STALL_TIMEOUT`), the client, the runner options and `TracingConfig` moved into Elysium with the
runner after v0.40.0 (`elysium/internal/transport/runner`, `elysium/internal/transport/client`). This page
covers the packages Icarus keeps.

## Blob storage

| Constructor parameter | Description |
|---|---|
| `connectionString` | Azure Blob Storage connection string (shared key) |
| `containerName` | Container for result uploads |
| `logger` | Required `*zap.Logger` |

For local development with Azurite, use an `http://` endpoint in the connection string.
The client detects `http://` and sets `InsecureAllowCredentialWithHTTP`.

## Schema engine (`pkg/schema`)

No environment variables. All configuration is passed via `ProcessOptions`:

| Option | Type | Default |
|---|---|---|
| `ApplyDefaults` | `bool` | `false` |
| `StructureData` | `bool` | `false` |
| `CollectAllErrors` | `bool` | `false` — stops at first error |
| `CodeSeverityOverrides` | `map[string]Severity` | `nil` |
