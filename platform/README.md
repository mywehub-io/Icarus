# Icarus platform packages

`github.com/wehubfusion/Icarus/platform/...` is the shared library WeHub services use to:

- publish audit events to a NATS JetStream stream, one event per API call; and
- create Iris jobs with their resource lease, and publish the jobs' updates.
- ask Cerberus for the job and maintenance passports a service sends when no person's request is
  behind its call.

The packages are part of the root Icarus module and ship in its `vX.Y.Z` releases. Until
Icarus v0.40.0 they were a nested module with its own `platform/vX.Y.Z` tags (the last is
`platform/v0.2.0`). A service that required `github.com/wehubfusion/Icarus/platform` drops that
requirement when it moves to v0.40.0 or later; with both required, the build fails with
"ambiguous import". The import paths are unchanged.

## Packages

| Package | What it does |
| --- | --- |
| `audit` | `Emitter`: builds, limits and publishes audit events, with a bounded retry queue, producer heartbeats and OTel metrics; `Publish` returns the stream's answer for a caller with its own outbox. `Collector`: the request-scoped record handlers fill with `RecordDecision`, `SetJobID`, `SetResource`, `SetAttr` and `SetReason`. |
| `audit/auditpb` | Go code for the audit event proto (`proto/audit/v1/audit.proto`). |
| `audit/grpcaudit` | `UnaryServerInterceptor`, the hook at the gRPC API layer, plus `EntryMarker` and `HeaderMatcher` for the gRPC-Gateway and `Classify`. |
| `audit/grpcaudit/grpcaudittest` | `AssertAllClassified`, for a test in each service that fails when an RPC is unclassified. |
| `audit/httpaudit` | The same rules as `net/http` middleware, for a service that does not serve gRPC. |
| `jobs` | `Coordinator`: creates a job and its lease in Iris (`Begin`), then publishes running, progress and terminal updates (`Op`), with stateless `PublishStatus` and `Renew` for Temporal activities. With `Options.Passports` set it runs jobs under passports: `Begin` sends the person's request passport and fails closed, `Renew` sends the job passport, and `JobPassport` and `OutgoingContext` give the job's work its passport. |
| `jobs/iriswire` | Go code for a copy of the Iris messages the client needs (`proto/iriswire/v1/iriswire.proto`), under a separate proto package so it never collides with a service's own generated Iris code. |
| `passports` | `Client`: asks Cerberus for a job passport (`Job`) while the service executes an Iris job, or a maintenance passport (`Maintenance`) for housekeeping, and reuses each until half its lifetime has passed. The call carries no token: Cerberus names the caller by its mesh identity. |
| `passports/cerberuswire` | Go code for a copy of the Cerberus passport messages (`proto/cerberuswire/v1/cerberuswire.proto`), under a separate proto package for the same reason as `jobs/iriswire`. |

## What gets audited

The interceptor builds at most one event per call, after the handler returns:

- A call refused with `PermissionDenied` or `Unauthenticated` (HTTP 401 or 403) is always
  recorded, at any hop, as a `DENIAL`. It goes to the organisation's chain only when the caller
  named a valid organisation id and at least one authorisation check granted something;
  otherwise it goes to the platform chain with the claimed id in `attrs`, at most once a minute
  per claimed organisation, source address and method.
- Any other failed call follows the same rule, so a forged `X-Client-Id` on a call that fails
  before any check can neither land in nor flood that organisation's chain. A call that succeeded
  is recorded against the organisation it named.
- A write at an entry is recorded as a `WRITE`, waiting for the stream's acknowledgement.
- A sensitive read at an entry is recorded as a `SENSITIVE_READ`, asynchronously.
- Anything else, including a write one service makes on another, is not recorded.

A method is a read when its `google.api.http` binding is GET, and a write for any other binding
or none, unless the service's override table says otherwise. A call is an entry when it carries
this process's gateway marker (`EntryMarker`) or when the last `x-forwarded-client-cert` element
names one of the configured entry principals.

Put the interceptor first in the chain so it sees the authentication interceptor's refusals, and
put `grpcaudit.IdentityRecorder` straight after the authentication interceptor: its callback runs
on the context authentication built, so it can use the service's own auth getters, and it records
the caller in the request's collector. `Config.Identity` is only the fallback for calls where
nothing was recorded (authentication refused them), so it may read only the incoming metadata. An
HTTP service records the caller from its own auth middleware with `audit.SetIdentity`. The gateway must
reach the gRPC server through a client connection, not `Register...HandlerServer`, or no
interceptor runs for REST calls.

## Rules

Tests in this directory (`module_test.go`) enforce each of these.

- **Nothing else from Icarus.** The platform packages import no other Icarus package, not even
  in tests, so a service links only what it uses. The job contract constants are copied into
  `jobs`, with golden tests.
- **No environment variables.** The library reads none: every setting (stream and subject names,
  timeouts, queue sizes, entry principals) is an option the service passes from its own config.
- **A short dependency list.** The packages import only from the modules listed in
  `module_test.go`; `nats-server` and `testify` stay in tests.
- **Nothing sensitive.** Icarus is public through the Go module proxy, so it holds no
  secrets, hostnames or environment values. Services pass their own service token, and the
  request passport they received, through `jobs.TokenSource`.
- **No stream ownership.** Neither the audit emitter nor the jobs coordinator creates or updates
  a stream. A missing stream is a publish failure, counted and logged.

## Generated code

The protos repo is the source of truth for both proto files here:

- `proto/audit/v1/audit.proto` is a verbatim copy of `services/audit/v1/audit.proto`.
- `proto/iriswire/v1/iriswire.proto` copies the Iris messages from `services/iris/iris.proto` and
  `services/iris/events.proto` with identical field names, numbers and types. A test in `jobs`
  checks every field against a table copied from those files.

To regenerate after changing either file (needs `protoc` and `protoc-gen-go` on `PATH`):

```sh
make proto
```

Commit the generated code with the proto change.

## Development

```sh
go test ./...
go vet ./...
make fmt   # fails if gofmt would change anything
```

Tests run an embedded NATS server with JetStream and an in-memory gRPC server; they need no
external services.

## Releases

The packages are released with the rest of Icarus, on its `vX.Y.Z` tags; record changes in the
root `CHANGELOG.md`. `platform/CHANGELOG.md` keeps the history of the two nested-module versions.
