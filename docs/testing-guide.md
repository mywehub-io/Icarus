# Testing guide

## Running the tests

```bash
go test ./...
```

All packages include unit tests. Integration tests that require NATS or Azure Blob can
be run with the services started locally (see below).

## Testing with Azurite (local Azure Blob Storage)

```bash
docker run -p 10000:10000 mcr.microsoft.com/azure-storage/azurite azurite-blob --blobHost 0.0.0.0
```

```go
connStr := "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;" +
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KbiE9mZbM9w==;" +
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1"

blob, _ := storage.NewAzureBlobClient(connStr, "results", zap.NewNop())
c.SetBlobStorage(blob)
```

Small run files (`AccountConfig.SmallFiles`) also need Azurite's table service. `TestSmallFilesOnAService` covers
them, and removes the container and table it makes:

```bash
docker run --network host -e AZURITE_ACCOUNTS=dev:a2V5 mcr.microsoft.com/azure-storage/azurite \
  azurite --inMemoryPersistence --skipApiVersionCheck
ICARUS_TEST_STORAGE='AccountName=dev;AccountKey=a2V5;BlobEndpoint=http://127.0.0.1:10000/dev;TableEndpoint=http://127.0.0.1:10002/dev' \
  go test ./pkg/storage -run OnAService
```

## Testing the schema engine

The schema engine has no external dependencies:

```go
engine := schema.NewEngine()

result, err := engine.ProcessWithSchema(
    []byte(`{"name": "Alice"}`),
    []byte(`{"type": "object", "properties": {"name": {"type": "string"}}}`),
    schema.ProcessOptions{CollectAllErrors: true},
)
assert.True(t, result.Valid)
assert.Empty(t, result.Errors)
```

## Runnable examples

[`examples/schema-engine/`](../examples/schema-engine/main.go) runs a JSON schema validation with a custom
severity override and a CEL rule:

```bash
cd examples/schema-engine
go run main.go
```

The runner examples left with the runner after v0.40.0; Elysium's `cmd/runner` is the runner now, and its
tests (including the conformance tests that were `tests/` here) live under `elysium/internal/transport/`.
