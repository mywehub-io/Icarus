# Changelog

All notable changes to the Icarus SDK are documented here.

## Tagging convention

Each entry is tagged `` `public:` `` or `` `internal:` ``:

- `` `public:` `` — customer- or developer-visible change: new API surface, breaking
  removals, observable behaviour changes. Include in external release notes.
- `` `internal:` `` — infrastructure or implementation detail: dependency bumps,
  internal telemetry, private type additions. Omit from external release notes.

## [Unreleased]

### Added: small run files in Azure Table Storage

- `public:` `storage.AccountConfig.SmallFiles` keeps the files of a run of up to 64 KB in a table of the same
  account: `off` (the default, nothing changes), `read` (saves blobs, reads both) or `on`. Paths, URLs and
  the client's methods stay the same. Give every reader `read` before any writer gets `on`. See
  [pkg/storage/README.md](pkg/storage/README.md#small-run-files-in-a-table).
- `public:` With `on`, the table and blob storage stand in for each other: a save that one has not confirmed
  after 250 ms, or refuses, also goes to the other (up to 704 KB from blob storage to the table), and a
  read that the table does not answer tries blob storage and asks the table again.
- `public:` `storage.Account.SmallFiles` lists and deletes files in the table, for a service that cleans up.
- `public:` With `on`, `AzureBlobClient.CopyFromURL` returns `ErrCopyNotStarted` for a run file of up to 64 KB.
- `public:` Spans and log lines of run files carry `blob.store` when the setting is `read` or `on`.
- `internal:` `aztables` v1.4.1 is a direct dependency.

### Changed: one limit on the connections to a storage account

- `public:` The blob clients of a process open at most 256 connections to one storage account and keep
  all of them for reuse; a request past that waits for one. Before, 64 were kept and any number could be
  open, so a burst past 64 closed connections and opened them again, one TLS handshake each.
- `public:` **Breaking:** `storage.MaxConnsPerStorageHost` replaces `storage.MaxIdleConnsPerStorageHost`.
  Background storage work should size itself as a share of it.

### Fixed: a caller could choose the source address in its audit records

- `public:` An audit record's source address is `X-Envoy-External-Address`, which the gateway sets, or
  the TCP peer. `X-Forwarded-For` is never read. Before, its last public entry was used when the
  gateway saw a private address, and a caller can write that entry. The limit on repeated denial
  records, which counts per source address, follows the same rule.
- `public:` **Breaking:** `grpcaudit.CallerSourceIP` no longer takes the `X-Forwarded-For` value:
  `CallerSourceIP(envoyExternal, peer)`.
- `public:` `grpcaudit.HeaderMatcher` drops a client-sent `Grpc-Metadata-X-Envoy-External-Address` and
  `Grpc-Metadata-X-Forwarded-For`, as it does the mesh identity and entry marker. The plain headers
  pass as before.
- The gateway must itself ignore a caller's `X-Forwarded-For` (Istio `numTrustedProxies: 0` where no
  proxy is in front of it), or the header it sets is still the caller's choice.

### Checkpoints can list a node by its output document

- `public:` `segment.CheckpointFormatDocuments` (2), `DoneNode.Document` and `DoneNode.Fired`: a checkpoint
  pointer can name a node's output document instead of a second copy of its output.
- `public:` `segment.Dispatch.CheckpointDocuments`: Zeus sets it when every live pod of the runner lists
  format 2. A pod or a dispatch without it works as before.

### Changed: less CPU and memory for JSON, archives, schemas and HL7 rules

Output bytes, results and error texts are the same as before.

- `public:` `jsonnum.Marshal` (new) returns what `json.Marshal` returns, without its reflection for the
  values `jsonnum.Unmarshal` gives. Any other value goes to `json.Marshal`.
- `public:` `cel.ReusableIterator` and `cel.Binding` (new, optional): a `ScopeIterator` that has them
  lets `Engine.EvaluateRules` keep its CEL programs between instances and messages instead of making
  them for each. `celhl7.HL7ScopeIterator` has them. Other iterators work as before.
- `internal:` `internal/plainjson` reads and writes JSON made only of maps, lists, strings, numbers,
  booleans and nulls. Input it does not take, and every error, goes to `encoding/json`.
- `internal:` `archive` reads its manifest once, finds entries by an index, reads a stored entry into
  one buffer, and writes the same bytes with fewer copies.
- `internal:` `schema/json` writes out a value's path only for an error, and checks dates, emails, URIs
  and UUIDs without regular expressions.
- `internal:` `schema.Engine` keeps compiled CSV schemas as it does JSON ones, and `schema/csv` keeps a
  column's compiled pattern between batches.
- `internal:` `schema/hl7` works out what matching and validating need when a schema is parsed, and not
  for each message, and allocates a message's parts together. No message content is kept.
- `internal:` `flatoutput` and `paths` copy less.

### Blob reads and buffered files cost less memory

- `internal:` `storage` reads a response into a buffer of the length it states, so a large range is
  no longer copied through growing buffers.
- `internal:` `DownloadRange`, `DownloadFromURL` and `BlobSize` reuse the client's own request
  pipeline for a blob of its configured container, instead of building one for every request. Any
  other URL is handled as before.
- `internal:` `filestore.WriteBehind` buffers a file in chunks. A file written in several pieces is
  not copied as it grows and holds about its own size, not up to twice it. Its upload reaches the
  wrapped store's `Writer` as several writes.

### Added: blob storage with an Entra credential

- `public:` `workloadidentity` (new): `NewCredential` returns the Azure SDK credential of a pod's AKS
  workload identity. The client ID and tenant ID are explicit, or empty to use the identity the pod's
  service account is annotated with.
- `public:` `storage.NewAzureBlobClientWithCredential` returns an `AzureBlobClient` that signs in with
  an Entra credential instead of the account key. It never creates its container, and it returns
  `ErrForeignBlobURL` for a blob URL that is not on its own account, so a token is only ever sent
  there. `NewAzureBlobClient` behaves as before.
- `public:` `storage.OpenAccount` picks the login from one `AccountConfig` (`key`, the default, or
  `entra`) and makes `AzureBlobClient`s and Azure SDK clients that share its credential.
- `internal:` `pgentra` builds its credential with `workloadidentity`. Its API is unchanged;
  `pgentra.ErrNoTokenFile` is now `workloadidentity.ErrNoTokenFile`, and its text names that package.

### Changed: a job is begun from a staff passport too

- `public:` Under passports, `Coordinator.Begin` sends Iris the token `Options.RequestPassport`
  returns when it is a request passport or a staff passport (`ptype: staff`). Any other token
  (a job or maintenance passport, an Entra token, none) is still refused with `ErrNoPassport`
  before Iris is called. Iris decides which jobs a staff passport creates; today only Styx's
  terminology server delete, for Apollo's staff delete.


### Added: the WeHub Cloud runner's run passports

- `public:` `passport.Config` has `CloudRunner`. On, a run passport whose `runner` is the nil UUID
  (the WeHub Cloud runner) is accepted; every other rule still applies. Off (the default), it is
  refused as before. A service sets it from the switch that reads the Cloud runner's certificate.

### Added: Postgres logins with an Entra token

- `public:` `pgentra` (new): `New` returns a `TokenSource` for a pod's AKS workload identity, and
  `Token` returns the Microsoft Entra access token a service sends as its password to Azure Database
  for PostgreSQL. A pgx pool calls it in `BeforeConnect`. The client ID and tenant ID are explicit,
  so a service account already annotated with another identity can use a second one for Postgres.
  `FromCredential` wraps any other credential.
- `internal:` `azidentity` v1.13.1 is a direct dependency; `azcore` moves to v1.20.0.

## [0.47.0] — 2026-12-11

### Changed: messages say "inline node"

- `public:` `Message.ValidateEmbeddedNodes` words its errors "inline node ..." (for example
  `inline node <id> missing PluginType`), the platform's one term for a node that runs in its segment's
  process. The type `EmbeddedNode`, the field `Message.EmbeddedNodes`, its JSON name `embeddedNodes` and
  the helper methods keep their names: runners on older images read them.

### Fixed: a flat key's array index is bounded

- `public:` `flatoutput.ExtractNodeData`: an array index above `MaxArrayIndex` (ten million), or with
  more digits than an int holds, is skipped like any other malformed index. Before, the reader
  allocated an array up to the index, and a 20-digit index panicked (`makeslice: len out of range`).
  The node's other keys are read as before.

## [0.46.0] — 2026-12-10

### Removed: the flat-output event reader

- `public:` **Breaking.** `flatoutput.EventFired`, `flatoutput.EventValue` and `flatoutput.IsBranchPort`
  are removed. No dispatcher reads an event port from a flat output any more: a segment's status rows
  carry its typed event values (`segment.NodeStatusRow.Events`). `flatoutput.ExtractNodeData` and
  `PriorOutputsFromFlat` stay.

### Removed: archive v1; archive v2 holds every flat key

- `public:` `archive`: archive v1 is no longer written or read. `Build`, `WriteDocument`, `Manifest`,
  `FormatVersion`, `Reference`, `MaxReferenceHops`, `ReservedPrefix`, `Reader.IsArray` and
  `Reader.Version` are removed; `Reader.ManifestV2` returns the manifest alone. `NewReader` refuses an
  archive v1 (a version 1 manifest, or none) with `ErrV1`.
- `public:` `archive`: a v2 key entry, `k/<nodeId>/<hash>`, holds a flat key no port path names (a value
  written per iteration, a node's whole value as one key, a field name the path text cannot write back),
  the key verbatim in its manifest entry (`PortEntry.Key`). The reader serves it under its key.
  `KeyEntryName`, `FlatKeyPort`, `KindOf`, `FlatEntries`, `StreamWriter.AddKey` and `StreamWriter.Add`
  are new; `BuildFlat` writes a whole flat document as archive v2 in memory.

### Fixed: a taken condition branch fires whatever it carries

- `public:` `flatoutput.EventFired`: a condition branch port (`/true`, `/false`) fires when the branch
  carries any value but null, so a true branch carrying `""`, `false`, `0` or `{}` is fired. Other ports
  keep the rule "absent, null, false and the empty string are not fired".
- `public:` `flatoutput.EventValue` (new) returns the value read at an event port and whether it
  fired; `flatoutput.IsBranchPort` (new) names the two branch ports.

### Fixed: a flat path over 1,000 characters is no longer dropped

- `public:` `flatoutput.ExtractNodeData` and `PriorOutputsFromFlat` keep a field whose flat path is over
  1,000 characters; before, `setValueWithIndices` returned without writing it.

### Fixed: a BYTE field accepts a files list

`pkg/schema/json`: a BYTE value may be a `{files:[...]}` list of file references, the form a BYTE
mapping delivers for several files (Olympus `elysium/internal/plugins/shared/files.go`, `TrustedFiles`);
its length is the files' total size. Before, only a single file reference passed, so a schema with a BYTE
field fed by an SFTP or Blob download of several files refused the run with TYPE_MISMATCH. It had stayed
hidden behind ANY, which Olympus stops offering (Olympus `docs/operations/any-type-migration.md`).

### Added: the plan v3 contract packages and message fields

- `public:` New packages under `pkg/execspec` (Olympus `docs/architecture/shared-contracts.md`, "Plan v3 contract"), the
  shapes Zeus and Elysium share for plan v3:
  - `plan`: `SegmentPlan`, `Segment`, `BoundaryRead`, `BoundaryOutput`, `Node`, `Mapping`, `ConnectionRef`,
    `ConnectorStepInfo`, `Loop`, `FormatSegments = 3`; `Canonical` and `Hash` (`"sha256:"` + hex of the
    canonical JSON, `PlanHash` excluded).
  - `segment`: `Dispatch`, `NodeStatusRow`, `EventValue`, `Capability`, and the codes
    `SEGMENT_PLAN_UNSUPPORTED`, `SEGMENT_RUNNER_INCAPABLE`, `PLAN_INVARIANT_BROKEN`, `PLAN_FORMAT_UNSUPPORTED`.
  - `paths`: compiled mapping paths, `Parse` of today's text, `Format`/`String` back to it, `Get` and `Set`
    for paths without an Each step.
  - `traits`: `Traits` and `For(pluginType, action, settings, rules)`, with the side-effect table by plugin,
    action and HTTP method.
  - `rules`: `RuleSet` with a strict YAML `Parse`, `Validate` (`SEGMENT_RULES_INVALID`) and `Hash`.
- `public:` `message.Message.Segment` (`segment`, set only on a plan v3 dispatch) and
  `message.ResultMessage` `segment_id`, `plan_hash`, `archive_format`, `nodes`, `resumed_from_seq`,
  `entry_input_bytes`, all omitted when unset. A v2 message and result marshal byte for byte as before
  (`pkg/message/testdata/golden`).
- `public:` `flatoutput.EventFired(flat, nodeID, endpoint)`: whether a node's event port fired in a flat
  output, by plan v2's rule (Zeus's gate), so a segment's status rows answer as the flat keys do.
- `public:` `message.Message.SegmentRows`: the status rows a segment's processor adds to its result; the
  result service copies them, with the segment id, plan hash and archive format, into
  `ResultMessage.nodes`.
- `public:` `message.CapabilitiesBucketConfig`: the `RUNNER_CAPABILITIES` KV bucket's configuration.
- `internal:` `gopkg.in/yaml.v3` is now a direct requirement.

### Removed: the execution packages moved into Elysium

- `public:` **Breaking.** `pkg/embedded` (the runtime and every embedded processor), `pkg/runner` (with
  `pkg/runner/argus`), `pkg/client`, `pkg/resolver` and `pkg/records`, with `internal/nats`,
  `internal/tracing`, `examples/runner` and `examples/runner-with-tracing`, are removed. They live in Olympus
  under `elysium/internal/{engine,nodes/embedded,transport,resolve/resolver,records}`, unchanged apart from
  import paths. **Every tag cut before this release has them** (v0.40.0 to v0.45.0 among them); a module pinned to one keeps building.
- `public:` Zeus reads a unit's flat output through `pkg/execspec/flatoutput` (below), not the resolver.
- `internal:` goja, Argus and the OTLP trace exporter are no longer requirements of the module. The
  conformance tests of the moved packages (`tests/{client,error,integration,message_service,message,runner,
  nats_mock,tracing}_test.go`, `tests/embedded_helpers.go`) moved with them; `tests/azurite_blob_test.go` keeps
  its storage tests and loses only the resolver round trip.

### Added: `execspec/flatoutput`

- `internal:` New package `pkg/execspec/flatoutput` (`ExtractNodeData`, `PriorOutputsFromFlat`): the
  reader of the flat unit output format, moved unchanged out of `pkg/resolver`, whose
  `ExtractNodeDataFromFlatOutput` and `BuildPriorUnitOutputsFromFlat` keep their signatures and call it.
  Zeus reads event values through it once the resolver moves to Elysium.

### Changed: numbers are read exactly

- `public:` New package `jsonnum`: `Unmarshal`, `Normalise` and `Float64`. A decoded JSON number is a
  `float64` when `json.Marshal` prints that float64 back as the same text, otherwise a `json.Number`
  holding the original text (`9007199254740993`, `7.50`, `0.1000000000000000055511`).
- `public:` `archive.Reader.Flat`, the records reader, and JSON Parse and JSON Produce (object,
  root-array and streamed paths) decode with that rule, so such numbers reach the next node and the
  output file with the text that was written. Most numbers keep their `float64` type.
- `public:` Schema validation, `uniqueItems` and Simple Condition still judge a number as the
  `float64` it equals, so no verdict changes. A JS Runner receives each number as a `float64`, as
  before. The records reader no longer turns large integers into `int64`: they are `json.Number`.

### Fixed: a late claim write no longer replaces a newer execution's claim

- `public:` Every write of a unit's `EXECUTION_HEARTBEATS` entry after the claim (the refresh,
  `retrying`, `done`) is conditional on the revision this delivery wrote: a write over another
  execution's claim is refused, logged (`Claim write refused: the unit's claim belongs to another
  execution`) and counted through the optional `ClaimObserver` on the `UnitObserver`.
- `public:` The claim is refreshed until the result is reported, not only while `Process` runs, so
  a slow report no longer lets another delivery take the claim and run the unit again.

### Added: ambiguous output key names are logged and counted

- `public:` `runtime.FindAmbiguousKeys` returns each field name in an output that a path cannot
  tell apart from nesting (it contains `/`, `[` or `]`, starts with `$`, or is empty), with its
  path in today's written form, walking objects and list items and never a file reference.
- `public:` The embedded runtime logs `output key ambiguous` (warn; `workflow_id`, `run_id`,
  `node_id`, `plugin`, `field_path`, never the value) for such a name in an embedded node's output,
  once per field path per node per unit, and in the unit's own output before it is flattened. A
  host counts them through `runtime.SetAmbiguousOutputKeyHook`; `runtime.ReportAmbiguousOutputKeys`
  does the same for output a host flattens itself. Outputs and results are unchanged.

### Added: staff passports

- `public:` `pkg/passport` reads staff passports (`TypeStaff`, `ptype` `staff`), which Cerberus
  issues at the admin gateway to a person who holds a staff role at the cluster scope: `uid` must
  be a UUID, `svc` is required, `actor` must be `person`, and `org` is refused. `AppOnly` is false.
  `Organization` returns the header for a staff passport, as for a maintenance passport, and
  Cerberus counts only the person's cluster-scope roles in that organisation. Before this a service
  refused a staff passport as malformed.

### Added: runner certificates

- `public:` A new package, `pkg/svid`. `FromEnv(ctx, prefix, opts)` reads a switch
  (`<prefix>ENABLED`) and, when it is on, loads the Runner's SPIFFE client certificate from Key
  Vault (secret `svid--pem`, in the NATS credentials vault by default) or from a file. `Parse`
  refuses a PEM that is not the certificate, the runner CA and a matching PKCS #8 key, or whose
  certificate does not carry one `spiffe://<trust domain>/runner/<id>` URI, allow client
  authentication, or verify against the CA beside it. `Source.Run` reads it again every 5 minutes
  and keeps the last good certificate while a read fails. `Source.TLSConfig()` presents the current
  certificate on every handshake through `GetClientCertificate`, and fails the handshake once the
  certificate held has expired. With the switch off `FromEnv` returns nil and nothing changes.
- `public:` `pkg/svid` also has `DeploymentHeader` (`x-wehub-deployment-id`), `WithDeployment`, gRPC
  client interceptors and an HTTP round tripper that send it on calls whose context carries a
  deployment id.
- `public:` `pkg/passport` reads run passports (`TypeRun`, `ptype` `run`), which Cerberus issues a
  Runner at the internal gateway: `runner`, `dep` and `refs` are required, `org` must be a UUID,
  `sub` must equal `dep`, and `uid` and `actor` are refused. `Identity` gains `Runner`, `Deployment`
  and `References`, and `Identity.ReferencesResource(type, id)`. Before this a service refused a run
  passport as malformed.

### Added: passports client

- `public:` A new package, `platform/passports`. `Client.Job(ctx, jobID)` asks Cerberus for a job
  passport (`cerberus.PassportService/IssueJobPassport`) while the service executes an Iris job;
  `Client.Maintenance(ctx, purpose)` asks for a maintenance passport. The call carries no token and
  no X-Client-Id, because Cerberus names the caller by its mesh identity. A passport is reused
  until half its lifetime has passed, concurrent callers share one call, and expired passports are
  dropped. When Cerberus cannot be reached (`Unavailable`, `DeadlineExceeded`) the passport issued
  earlier is sent while it has at least two minutes left; a refusal, such as a finished job, never
  falls back. `NewClient(nil, ...)` returns `ErrDisabled` from every call, so a service can wire
  it before Cerberus is configured.
- `internal:` `platform/passports/cerberuswire`: the Cerberus passport messages under package
  `wehub.platform.cerberuswire.v1`, called by full method name, with a test that fails on drift
  from the Cerberus protos.

### Added: jobs run under passports

- `public:` `platform/jobs` can run jobs under passports. Set `Options.Passports` (a
  `*passports.Client`, or anything with `Enabled` and `Job`) and `Options.RequestPassport` (the
  bearer of the request `Begin` serves). `Begin` then sends Iris the person's request passport, with
  no service token and no X-Client-Id, and refuses with `ErrNoPassport` without calling Iris when
  the bearer is not a request passport. It fails closed whatever `Spec.FailClosed` says, because
  work with no job has no job passport. `Renew` sends the job's passport. The new
  `Coordinator.JobPassport(ctx, ref)` and `Coordinator.OutgoingContext(ctx, ref)` give the job's
  work its passport, in place of the person's token or the service's own; with none to be had they
  return `ErrNoPassport`, keeping Cerberus's gRPC status, and the work must not go ahead.
  `PassportsEnabled` reports which mode the coordinator is in.
- `public:` With `Options.Passports` nil, or a passports client made with no Cerberus connection,
  nothing changes: every Iris call carries the service token and X-Client-Id as before,
  `JobPassport` returns `ErrPassportsOff`, and `OutgoingContext` returns the context unchanged.

### Fixed: HTTP Client refuses IPv6 addresses that carry an IPv4 one

- `public:` The HTTP Client egress policy (`pkg/embedded/processors/httpclient/egress.go` in v0.43.1;
  after the move above it is Olympus `elysium/internal/nodes/embedded/httpclient/egress.go`, which
  carries the same fix) judges a
  NAT64 address (`64:ff9b::/96`) by the IPv4 address in its last 32 bits, and refuses local-use
  NAT64 (`64:ff9b:1::/48`), 6to4 (`2002::/16`) and Teredo (`2001::/32`) outright, as
  `translated IPv4`, on every port. Go classifies these as ordinary global addresses, so
  `64:ff9b::a9fe:a9fe`, the metadata endpoint in NAT64 form, passed the link-local check and on a
  NAT64 network reached 169.254.169.254; it is now refused as `link-local`. The NAT64 form of a
  public or private address is allowed, so IPv6-only networks with DNS64 keep working. The loopback
  port exception never applies through NAT64. The OAuth2 sign-in uses the same policy. Refusals
  are not retried. Elysium's MLLP Send node and nyx-agent's TCP tester apply the same rules.

### Added: service-account passports

- `public:` `pkg/passport` reads a request passport's `actor` claim: `person` (the default, so
  passports issued without it read as before) or `service_account`, an organisation's service
  account signed in with an app-only Entra token. `Identity.Actor` holds it, and `Identity.AppOnly`
  is true for a service account, as it is for an Entra app-only token. An unknown actor, or an
  actor on a job or maintenance passport, is refused (`ErrMalformed`). A service on an older
  version ignores the claim and reads a service account as a person, so upgrade services before
  Cerberus issues service-account passports.

### Added: passport claims

- `public:` A new package, `pkg/passport`. `Config.Identity` reads the caller from the claims of a
  token the sidecar has already verified, either a Cerberus passport (`ptype` request, job or
  maintenance) or an Entra access token. It returns one `Identity`: user id, organisation, name,
  email, passport type, job and purpose. `Organization` returns the passport's organisation and
  refuses an `X-Client-Id` that names another one. A token that claims to be a passport is never
  read as an Entra token, so a passport can't pass as a call that names no person. Entra tokens
  read as before (`oid`, the email rules, app-only detection). It imports only the standard
  library. See `pkg/passport/README.md`.

### Changed: no message content in Sentry

- `public:` `NewInternalError` sends Sentry the code and the metadata only
  (`MetaData: <metadata>\nCode: <code>`). The message and the cause's text, which can quote the
  workflow message the error happened on, no longer leave the process; they stay on the returned
  `AppError`. A Sentry issue that showed `Message: ... Code: ... Error: ...` now shows the code,
  and its stack trace (with `sentryscrub.ClientOptions`) says where it was raised.
- `public:` A new package, `pkg/sentryscrub`: services pass `ClientOptions` to `sentry.Init`,
  and its `Scrub` hook removes error text, requests, users, breadcrumbs and extra data from every
  event, including the old `Message: ... Error: ...` format of earlier Icarus versions. It imports
  only sentry-go. See `pkg/sentryscrub/README.md`.

### Changed: the platform packages are part of this module

- `public:` `github.com/wehubfusion/Icarus/platform/...`, the library WeHub services use to
  publish audit events and to create and update Iris jobs, is part of the root module and
  released on its `vX.Y.Z` tags, from v0.40.0. It was a nested module with its own tags,
  `platform/v0.1.0` and `platform/v0.2.0`; those stay published, and no further `platform/` tags
  are made. A service that required `github.com/wehubfusion/Icarus/platform` drops that
  requirement when it moves to v0.40.0: with both, the build fails with "ambiguous import". The
  import paths are unchanged. See `platform/README.md`, and `platform/CHANGELOG.md` for the two
  nested versions.
- `internal:` The platform packages still import nothing else from Icarus, and only from the
  modules `platform/module_test.go` allows.
- `internal:` `google.golang.org/protobuf` v1.36.11, the version the platform packages were
  built and tested with.

### Added: HTTP Client signs in with OAuth2

A connection with `auth_type` `oauth2` (Nyx's HTTP schema) no longer needs a token pasted into it:
the node gets one itself (`pkg/embedded/processors/httpclient/oauth2.go`).

- `public:` `auth_type` `oauth2` signs in at `oauth2_token_url` with `oauth2_grant` `password`
  (`oauth2_username`, `oauth2_password`) or `client_credentials` (`oauth2_client_secret`), with
  `oauth2_client_id` and an optional `oauth2_scope`, and sends the access token as
  `Authorization: Bearer`. A field the grant needs, if missing, fails the node with a config error
  naming it. No other grant, no refresh token and no signed client assertion.
- `public:` The token is kept per process, keyed by the connection and a hash of every sign-in
  value, until a tenth of its life before it expires (at most a minute; 300 seconds when the answer
  has no `expires_in`). Concurrent steps needing the same token sign in once.
- `public:` A 401 to a kept token drops it, signs in again and sends the request once more, the
  `payload` file opened again. A 401 to a token fetched for that request is returned as the status.
- `public:` A refused sign-in fails the node with an `*httpclient.OAuthError` that names the token
  URL's host, the status and the OAuth2 error code, never a secret, the token or the provider's
  description. A token endpoint that does not answer, or answers 5xx or 429, is `Transient()`.
- `public:` The sign-in goes through the same egress policy as the request, follows no redirect and
  times out after 30 seconds.
- `internal:` `applyAuth` takes the context and connection id and returns the token it used; the
  static credentials moved to `applyStaticAuth`. `Process` sends through `send`, which opens the
  payload for each attempt.

### Added: the runner refuses server answers stored in its work stream or heartbeat bucket

NATS does not check the reply subject of a request, so another customer's runner can make the
JetStream server publish an answer (a direct get, a publish ack, an API response) to one of this
runner's subjects, where a stream stores it as a unit of work or a heartbeat entry.

- `public:` `message.IsReflection(subject string, h nats.Header, data []byte) (bool, string)`
  reports whether a message is such an answer, and why: a `Nats-Subject` value that differs from
  the subject, a `Status` header, `Nats-Stream` without `Nats-Subject`, or a body that is a
  JetStream API response or publish ack.
- `public:` The runner terminates a delivered unit that `message.IsReflection` reports, or whose
  subject is outside its consumer's filter, before reading it: it is never run, retried or
  answered with a result, and a warning names the subject, stream and reason. A delivery from
  another stream or consumer is not processed or acknowledged.
- `public:` The runner reads `EXECUTION_HEARTBEATS` entries with a direct get by subject
  (`$JS.API.DIRECT.GET.KV_EXECUTION_HEARTBEATS.$KV.EXECUTION_HEARTBEATS.<key>`) instead of the KV
  API, so it can see their headers. A scoped runner needs permission to send it for its own keys
  (`...<runner id>.>`); without it a claim times out and the unit waits. A reflected entry is
  treated as absent: its contents are not read, and the claim or hand-off writes over it on its
  revision. A bucket that answers no direct gets is read through the KV API, without the check.
- `internal:` A hand-off copy no longer carries a `Status` header, and `Nats-` headers are
  dropped in any case, so the copy's own delivery is not refused.
- `internal:` `github.com/nats-io/nats-server/v2` v2.11.8 is a test dependency, for tests that run
  the refusals against an embedded server.

### Added: runner scope, verify-only and extra NATS options

All three are off unless a caller turns them on, so existing callers are unchanged. They prepare
customer runners for NATS operator mode, where a runner may use only subjects carrying its own id
and may not create or change streams.

- `public:` `Client.SetRunnerScope(runnerID)`: results are published to
  `<result subject>.<runnerID>`, and `EXECUTION_HEARTBEATS` keys become
  `<runnerID>.<workflow>.<run>.<node>`. A results stream this client creates also listens on
  `<result subject>.*`. Zeus must read both forms before a runner turns this on.
- `public:` `Client.SetVerifyOnly(true)`: the client only looks streams and the heartbeat bucket up.
  It never creates them or changes their size cap. A missing work stream returns
  `message.ErrVerifyOnlyStreamMissing` (which also matches `jetstream.ErrStreamNotFound`), and the
  runner waits and retries until the platform creates it. Durable consumers are still created.
- `public:` `Client.SetNATSOptions(opts...)`: extra nats.go options, applied after Icarus's own, for
  credentials (`nats.UserJWT`), an inbox prefix and an error handler. Takes effect on the next
  `Connect`.

### Fewer blob round trips: one GET per small archive, once per unit, nothing for an unread file, and a larger connection pool

- `internal:` A result archive of 64 KiB or less is downloaded with one GET and read in memory,
  whichever entries the unit needs. Opening it over ranged reads cost two to four GETs: the
  end-of-directory record, the central directory, the 64 KiB window behind the manifest (which
  already held the whole file), and on a whole-file plan a second download of the same file.
  Larger archives keep the ranged path.
- `internal:` The runner gives each unit's context a `storage.UnitCache`. The resolver keeps every
  archive of 64 KiB or less it downloads there, so a unit that reads the same archive twice (its
  input, then its embedded nodes' prior unit outputs) sends one GET. The cache lives as long as
  the unit, and a result archive never changes while a later unit reads it.
- `internal:` A run file opened and closed without a read sends no request. `storage.RangeReader`
  (behind `filestore` `Open`) starts its first ranged GET on the first `Read`, not on open, so a
  plugin that opens a file only to learn it is one (xlsx, sftp) no longer sends a GET of up to
  8 MiB that it then cancels. A `Read` after such a `Close` returns an error.
- `internal:` Every blob client in a process (the service client and the per-URL clients built
  for ranged reads) shares one HTTP client that keeps 64 idle connections per storage host.
  azcore's default keeps 10, so on a busy pod most calls past the tenth opened a new TLS
  connection and dropped it after use. The other transport settings, HTTP/2 ping included, stay
  azcore's defaults.

### HTTP Client sends every credential on its connection, and can take a path from input

- `public:` With the URL from the connection, the HTTP Client sends the credential for the
  connection's `auth_type`: `bearer` (`bearer_token`), `basic` (`basic_username`,
  `basic_password`) and `apikey` (`api_key_value` in the header `api_key_header`). Before, only
  `bearer` was sent, and a `basic` or `apikey` connection ran unauthenticated with no error.
- `public:` The connection's `custom_headers` (a JSON object of header names to values) are sent
  too. Order: the connection's custom headers, then the node's headers, then the credential, so a
  node header can replace a custom header but never the credential.
- `public:` An `auth_type` whose credential is missing, an unknown `auth_type`, an invalid API key
  header name or `custom_headers` that are not a JSON object of strings is a config error, and no
  request is sent. This includes `bearer` with an empty `bearer_token`, which used to send no
  `Authorization`.
- `public:` A `bearer_token`, `api_key_value` or custom header value with a line break or control
  character in it, most often a secret pasted with a newline at its end, is a config error naming
  the field. Before, it failed as a transport error (`request failed: … invalid header field
  value`) that named only the header.
- `public:` A redirect that leaves the connection's scheme and host drops every header the
  connection set, `Authorization` included. Go itself keeps `Authorization` within a domain and
  never drops an API key or custom header.
- `public:` A request that carries a body no longer follows redirects. The node reports the 3xx
  status: following would have sent a GET without the body (301, 302, 303), or could not resend a
  streamed body (307, 308).
- `public:` New setting `connection_method`: the method with the URL from the connection. Empty
  falls back to the connection's own method, as before. `method` is still read only for a URL from
  config or input.
- `public:` New setting `path_from_input`: appends the input `path` to the connection's URL, after
  any `connection_path`. The path is refused if it names a scheme or host, holds user information,
  a fragment, a backslash or whitespace, or climbs out with `..`, with `%2F` and `%5C` read as
  separators for that check (`SYN%2F1` is accepted, `a%2F..%2Fadmin` is not). It needs
  `url.source=connection`. A `path` that is not text is refused as such. The error never quotes
  the path.

### HTTP Client sends the payload's content type

- `public:` With no `Content-Type` header from config or input, the HTTP Client node sends a
  payload file as the type it was written with (`FileRef.ContentType`), else the type its file
  name or path implies. A header set on the node still wins. A file whose only known type is
  `application/octet-stream` is still sent with no `Content-Type`, and `GET` and `HEAD` send none.

### Error and validation messages no longer quote submitted values

Validation results, node errors and parse errors reach logs, spans and Sentry, so they name the
rule a value broke and never the value. Consumers that match the old text by string need
updating; the `Code` values are unchanged.

- `public:` JSON and CSV validation: `ENUM_MISMATCH` is `value not in allowed values [..]`,
  `MIN_VALUE` / `MAX_VALUE` are `value is less than minimum N` / `value exceeds maximum N`. An
  out-of-range number in streamed input gives its length.
- `public:` HL7: the date, time and timestamp range checks name the component (`invalid day for
  month in date`), and `segment too short` gives the length. The CEL helpers `toNumber`, `toDTM`,
  `matchesPattern` and `validateAs` no longer quote a field value, and quote their location
  argument only when it is an HL7 location.
- `public:` simple condition: a non-numeric string in a numeric comparison is reported by length,
  without the `strconv` error.
- `public:` HTTP client: a failed request names only the scheme and host (the `*url.Error` is
  kept, with its URL cut to them); an unparseable URL is reported as `invalid URL` with no cause.
- `public:` JavaScript: an exception's text (`TypeError: msg`) is cut to 120 runes and marked
  `... (truncated)`; goja's position suffix (` at script.js:L:C(pc)`) is kept unchanged. The full
  `*goja.Exception` stays reachable as `ExecutionError.Err`.
- `public:` strings `uri_decode`: a bad escape is not quoted, and the error wraps no cause.

### `Timeout` error type

- `public:` `errors.Timeout` and `errors.NewTimeoutError`. `ToGRPCError` maps `Timeout` to
  `codes.DeadlineExceeded`; `NewTimeoutError` does not capture to Sentry. Appended to `ErrorType`,
  so existing numbers are unchanged.
- `public:` `message.IsTransientError` treats a `Timeout` `AppError` as transient.

### Breaking: inline data is removed (raw payloads hard cut)

A byte value is always a file reference and every unit result is a blob. Nothing is deprecated
in place; the inline path is gone. Upgrading needs the consumers and producers of a stream to
move together, and in-flight runs, the dead-letter stream and the JetStream backlog to be drained
first.

- `public:` `message.Payload.InlineData`, `GetInlineData` and `HasInlineData` are removed.
  `Message.WithPayload()` takes no argument.
- `public:` `message.ResultMessage.InlineResult`, `WithInlineResult` and `HasInlineResult` are
  removed. `ReportSuccess` requires `Payload.BlobReference` and refuses a result without one.
- `public:` `message.BlobReference.SizeBytes` is `int64`.
- `public:` `resolver.NewService(blobClient)` no longer takes an inline threshold;
  `DefaultMaxInlineBytes` and `Service.MaxInlineBytes` are removed. `ResolveInput`,
  `ResolveMappedInput` and `ResolveMappedInputWithConsumerGraph` lose their `inline` argument.
- `public:` `Service.CreateResult` always writes an archive and returns only a `BlobReference`
  (`Result.InlineData` and `Result.UsedBlob` are removed); a nil blob client is an error, and the
  payload must be a flat `nodeId-/path` document.
- `public:` Removed: `Service.CreateResultStream`, `LocateEntry`, `EntryLocator`,
  `StreamDestination`, `RangeSource`, `archive.StreamedValue`, `archive.BuildOpaque`,
  `archive.BuildPayload`, `archive.Reader.IsRaw`, `Raw` and `Payload`, the opaque (raw) archive
  kind, `resolver.ResultLocation.HasInlineData` and `InlineData`, and
  `BuildPriorUnitOutputsFromConsumerGraph`. `Service.PriorUnitOutputs` replaces the last: it
  reads the result blobs that hold the named nodes.
- `public:` Embedded processors no longer read or write base64: a byte input must be a file
  reference and a byte output is a file. `ProcessInput.MaybeFileOutput` is removed.

### Fixed

- `public:` An unclassified error is permanent again. v0.28.0 retried every error that was not
  an `*AppError` of a non-Internal type, so a deterministic failure (an Error node, an invalid
  expression, a missing input) waited about two minutes of retries before it was reported.
  `IsTransientError` now retries only what is marked or recognised as transient, looking through
  the whole error chain: an error implementing `TransientClassifier`, an `*AppError` of type
  `Internal`, or a failure reaching a dependency (a network timeout, a refused, reset or
  unreachable connection, a DNS failure, gRPC `Unavailable`, `ResourceExhausted` or
  `DeadlineExceeded`, or an Azure 408, 429 or 5xx). A wrapped `*AppError` is now classified by its
  type rather than treated as transient.
- `public:` A unit that outruns `processTimeout` is reported at once instead of retried.
- `public:` JS Runner: a one-line statement such as `throw new Error("x");` or `while (…) {…}`
  runs as written. It was auto-returned as an expression and failed with a `SyntaxError` without
  running. A one-line expression is still returned.
- `public:` JS Runner: the script timeout applies, and its default is 1 minute (was 5s). It was
  multiplied by a millisecond a second time, so a script ran until the runner's `processTimeout`
  instead. A script that times out or is cancelled is now interrupted; before, its goroutine kept
  running after the node had failed.

### Added

- `public:` `message.TransientClassifier`, for an error to say whether retrying it can succeed
  without changing its type or text.

## [0.28.0] — 2026-10-04

### Changed

- `public:` The runner fetches only as many messages as it has idle workers (capped at
  `batchSize`) instead of consuming into a buffered job queue. `Config.QueueSize` is ignored.
  Messages waiting for a worker stay undelivered, so they no longer use delivery attempts or
  ack deadlines, and other replicas can take them.
- `public:` A transient processing error with delivery attempts left is retried with backoff
  (`NakWithDelay` 5 s, 15 s, 30 s, 60 s) and not reported. The last attempt reports it once,
  not retryable, and terminates the message. `ProcessFailureObserver` runs only for a reported
  failure.
- `public:` `EXECUTION_HEARTBEATS` entries carry a `state` (`running`, `retrying`, `done`) and
  `retry_at`. A retry, a dead pod's unit (no write for 60 s) or a new dispatch takes the claim
  over with a revision-checked update; a delivery that finds the unit running elsewhere is nak'd
  with a 30 s delay; a duplicate of a completed execution is terminated.
- `public:` `ReportSuccess` no longer publishes a failed result or naks when the result cannot
  be published. It returns an error wrapping `message.ErrResultNotPublished` and leaves the
  message unsettled; if the result was published but the ack failed, the error wraps
  `message.ErrAckAfterPublish`. The runner retries an unpublished result like a transient
  failure and marks a published one done.
- `public:` A unit cancelled by runner shutdown is nak'd for immediate redelivery and not
  reported, unless it was on its last attempt. A message picked up after shutdown began is
  nak'd instead of waiting out its ack deadline.

### Added

- `public:` `message.ErrResultNotPublished`, `message.ErrAckAfterPublish`,
  `message.ReportErrorOption`, `message.WithAttempt`, `message.FinalAttempt`,
  `message.IsTransientError`, `Message.NakWithDelay` and `ResultMessage.Attempt`.

### Fixed

- `public:` Transient failures were never retried: the failed result reached the result
  consumer on the first attempt, and every redelivery found the unit's claim still held and was
  nak'd at once, using up `MaxDeliver` within milliseconds.

## [0.27.0] — 2026-10-02

Releases 0.22.0 to 0.26.0 have no entries here; see their tags.

### Added

- `public:` `archive.Reader.EntryRange(key)` returns a STORED entry's byte offset and
  length within the blob, so a consumer can stream one value with ranged GETs.
- `public:` `archive.WriteDocument(w, flat, streamed)` writes a document archive to an
  `io.Writer`, encoding `StreamedValue` byte values to base64 JSON strings while copying.
  The output is byte-identical to `Build` for the same data; `Build` now delegates to it.
- `public:` `storage.NewRangeReader` streams a blob byte range as an `io.Reader` in
  sequential chunks (default 8 MiB) with one chunk of read-ahead. A short or failed range,
  or a cancelled context, is an error, never a clean EOF.
- `public:` `resolver.Service.CreateResultStream` is `CreateResult` for documents whose
  large values are on disk: same inline-or-blob decision, path and archive bytes, with the
  blob branch encoded straight into `UploadStream`.
- `public:` `resolver.Service.LocateEntry` reports when a unit's resolved input would be a
  single archive entry placed at `/payload`, and where that entry is, so the unit can
  stream it instead of receiving it resolved. It declines every other mapping shape.
- `public:` `resolver.Service.MaxInlineBytes` and `RangeSource` accessors.

### Changed

- `internal:` `CreateResult`'s blob path and metadata construction moved into a helper
  shared with `CreateResultStream`. The path and metadata are unchanged.

## [0.21.0] — 2026-08-10

### Fixed

- `public:` Runner Consume supervision now restarts when `ConsumeContext.Closed`
  fires without an ErrHandler callback (e.g. consumer deleted), matching the old
  pull loop's continuous retry behaviour. Latest consume errors are retained so a
  fatal error is not dropped after a transient heartbeat miss.
- `public:` Consume ErrHandler no longer treats `!IsConnected` as fatal — during
  nats auto-reconnect, heartbeat misses are left to the library; only
  `isFatalConsumeError` (e.g. connection closed, consumer deleted) tears down Consume.
- `internal:` `Client.Connect` no longer nils `Messages` mid-reconnect; the new
  service is swapped in only after it is ready so concurrent `Report*` / `GetConsumer`
  calls cannot hit a nil pointer (stale service may still return transport errors).

### Changed (breaking)

- `public:` **Migration to the new `nats.go/jetstream` API**: `pkg/client`,
  `pkg/message`, and `pkg/runner` now use the modern `nats.go/jetstream` package
  instead of the legacy `nats.JetStreamContext` pull API.
  - `Client.JetStream()` returns `jetstream.JetStream` (was `nats.JetStreamContext`);
    derive a legacy context from `Client.Connection().JetStream()` if still needed.
  - `Message` wraps `jetstream.Msg`; `GetNATSMsg()` → `GetJetStreamMsg()`; new
    `FromJetStreamMsg` constructor.
  - `ReportSuccess` / `ReportError` accept `jetstream.Msg` instead of `*nats.Msg`.
  - `EnsureStream` / `EnsureConsumer` take `context.Context`; still create-only
    (existing streams/durables are never modified).
  - New `MessageService.GetConsumer(ctx, stream, consumer)` returning
    `jetstream.Consumer`.
  - Runner replaces the per-batch `PullSubscribe`/`Fetch` loop with a supervised
    `consumer.Consume(cb, jetstream.PullMaxMessages(batchSize))` loop; worker pool,
    backpressure, ack/nak classification, metadata keys, and shutdown-drain
    semantics are unchanged. Reconnects during consumption are healed natively by
    the `jetstream` library.
  - `NewClientWithJSContext` takes the new `message.JSContext` test-seam interface.
  - Stream/consumer configurations, result subject composition, and the
    `Message`/`ResultMessage` JSON contracts are byte-identical to v0.20.x.
  See [docs/upgrade-guide.md](docs/upgrade-guide.md) for the migration guide.

### Removed (breaking)

- `public:` `MessageService.Publish` and `MessageService.PullMessages` — publishing
  uses `Client.JetStream().Publish`; consumption uses `GetConsumer` + `Consume` or
  `pkg/runner`.
- `public:` `NATSMsg` wrapper and the `pkg/message` middleware framework
  (`Handler`, `HandlerFunc`, `MiddlewareFunc`, chain helpers).
- `public:` `Client.Ping`, `Client.Stats`, and `ConnectionStats`.
- `internal:` `internal/nats.WaitForConnection`.

### Kept for compatibility

- `public:` `FromNATSMsg` and `ResultMessageFromNATSMsg` remain for plain `*nats.Msg`
  consumers (used by Zeus).

## [0.10.0] — 2026-05-07

### Changed

- `public:` **Embedded node error handling**: failures in individual nodes within an
  execution unit now propagate correctly through the runner's `ProcessFailureObserver`
  path. The embedded `NodeFailureError` type carries `NodeID`, `PluginType`, and a
  `Permanent bool` flag. (`pkg/embedded/runtime/node_failure_error.go`)

## [0.9.0] — 2026-05-03

### Changed

- `public:` **CSV column ordering**: columns are now ordered by the `position` field in
  the schema definition, giving callers explicit control over column order in CSV output.
- `internal:` Argus dependency updated to `v0.3.4`.

## [0.8.0] — 2026-04-23

### Added

- `public:` `ProcessOptions.CodeSeverityOverrides map[string]Severity` — override
  per-code severity for any format (`json`, `csv`, `hl7`). Use `SeverityDrop` to
  suppress a code entirely.
- `public:` HL7 processor: specific codes now default to WARNING instead of ERROR where
  appropriate (e.g. optional-segment absence, truncation markers, version mismatches).

### Removed (breaking)

- `public:` `ValidationMode` / `StrictValidation` from `ProcessOptions` — replaced by
  `CodeSeverityOverrides`. Callers that relied on `ValidationMode: strict` must switch
  to overriding specific codes to `SeverityError`.

## [0.7.0] — 2026-04-15

### Added

- `internal:` CEL engine updated to `google/cel-go v0.28.0`.
- `public:` `EvalError.RuleSeverity` field: runtime errors during rule evaluation now
  carry the rule-configured severity so they can be bucketed correctly.
- `public:` `ManualInput` embedded processor: supports `"event"` data type; JSON values
  are unmarshalled from the raw literal without double-encoding.
  (`pkg/embedded/processors/`)

### Fixed

- `internal:` HL7 header validator: nil-safe version comparison and truncation marker
  handling.
- `public:` `SimpleCondition` default assertion failure message now includes `ErrorPath`
  for actionable diagnostics.

## [0.6.0] — 2026-03-31

### Added

- `internal:` Runner logs structured INFO at message pull, dispatch, and completion:
  `workflow_id`, `run_id`, `execution_id`, `node_id`, `jetstream_deliver_count`,
  `queue_wait_ms` (time between `PullMessages` and `processMessage`).
- `internal:` `MetaIcarusEnqueueUnixMs` metadata key set by the runner when a message
  enters the job queue; enables queue-wait telemetry.
  (`pkg/message/message.go:20`)

## [0.5.0] — 2026-02-16

### Added

- `internal:` Argus SDK integration:
  `pkg/embedded/runtime/argus_lifecycle_emitter.go` emits `node.started` and
  `node.ended` Argus events for embedded nodes.
- `internal:` Argus dependency (`github.com/wehubfusion/Argus`) added to `go.mod`.

### Changed

- `public:` `ProcessFailureObserver` now receives the original `*message.Message` (not
  just the error) so observers can include node IDs and execution IDs in Argus emission.

## [0.4.0] — 2026-02-05

### Added

- `public:` `SourceSectionId` on `FieldMapping`: `"default"` selects normal output;
  `"pluginError"` selects the error-event path for downstream error handlers.
- `public:` `PriorUnitOutputs` support in embedded processor for chaining multiple
  execution units.
- `internal:` Nested array iteration: `ArrayPathSegment` and `IterationStack` for
  deeply nested field-mapping traversal. (`pkg/embedded/runtime/subflow.go`)

### Changed

- `public:` `FieldMapping.IsEventTrigger bool` added for conditional-execution event
  triggers.

## [0.3.0] — 2026-01-07

### Added

- `public:` `ConsumerGraph` in `pkg/resolver` for multi-source blob download when a
  node consumes outputs from multiple upstream nodes.
- `public:` JSON processor: auto-unwrapping of arrays at root level; array handling in
  JS runner.

## [0.2.0] — 2025-12-xx

### Added

- `public:` `pkg/runner`: `ProcessFailureObserver` callback; `Config` with `WorkerCount`
  and `QueueSize`; env-driven concurrency via `ICARUS_RUNNER_WORKERS` and
  `ICARUS_RUNNER_WORKER_MULTIPLIER`.
- `public:` `pkg/storage`: `DownloadFromURL` for cross-container blob downloads.
- `internal:` OpenTelemetry tracing integrated into runner via `TracingConfig`.

## [0.1.0] — initial release

- `public:` `pkg/client`, `pkg/runner`, `pkg/message`, `pkg/resolver`, `pkg/storage`,
  `pkg/errors`
- `public:` `pkg/schema` (JSON, CSV, HL7), `pkg/cel`, `pkg/embedded`
- `public:` `tests/` with mock JetStream and integration test helpers
