# pkg/storage

Azure Blob Storage client for large Icarus result payloads.

## `BlobStorageClient` interface

```go
type BlobStorageClient interface {
    UploadResult(ctx context.Context, blobPath string, data []byte, metadata map[string]string) (string, error)
    DownloadResult(ctx context.Context, blobURL string) ([]byte, error)
    DownloadFromURL(ctx context.Context, blobURL string) ([]byte, error)
}
```

| Method | When to use |
|---|---|
| `UploadResult` | Upload a node result to the configured container |
| `DownloadResult` | Download a blob from a URL within the configured container |
| `DownloadFromURL` | Download a blob from any URL within the same storage account but a different container (e.g. blobs produced by Elysium) |

Use `DownloadFromURL` when the blob URL points to a container other than the one the client
was created with. The method derives the container name from the URL and uses the client's own
credential.

## `AzureBlobClient`

```go
func NewAzureBlobClient(connectionString, containerName string, logger *zap.Logger) (*AzureBlobClient, error)
```

Shared-key credential client. Supports `http://` endpoints (Azurite) for local development.
The container is created lazily on the first upload.

```go
cred, err := workloadidentity.NewCredential(workloadidentity.Options{ClientID: clientID, TenantID: tenantID})
client, err := storage.NewAzureBlobClientWithCredential("https://<account>.blob.core.windows.net", container, cred, logger)
```

Microsoft Entra client, with no account key. It differs from the shared-key one in three ways:

- The identity needs a blob data role on the container (Storage Blob Data Contributor to read, write
  and delete).
- The container must exist. The client never creates it.
- `DownloadFromURL`, `DownloadRange` and `BlobSize` return `ErrForeignBlobURL` for a URL that is not
  `https` on the client's own account. A token travels in the request, so it must never go to a host
  a message chose.

## `Account`

```go
account, err := storage.OpenAccount(storage.AccountConfig{
	Auth:             cfg.Storage.Auth, // "key" (default) or "entra"
	ConnectionString: cfg.Storage.ConnectionString,
	AccountURL:       cfg.Storage.AccountURL,
	ClientID:         cfg.Storage.Entra.ClientID,
	TenantID:         cfg.Storage.Entra.TenantID,
})
client, err := account.Container("elysium", logger) // *AzureBlobClient
sdk, err := account.Client()                        // *azblob.Client
```

The choice between the two clients above, made in one place. Services configure storage through it.
An unknown `Auth` is an error, never a fallback to the key. A service whose storage is optional tests
`AccountConfig.Configured()`, not the connection string.

## `RangeReader`

```go
func NewRangeReader(ctx context.Context, src RangeDownloader, blobURL string, offset, length, chunk int64) (*RangeReader, error)
```

Streams `[offset, offset+length)` of a blob as an `io.Reader` through sequential ranged
GETs of `chunk` bytes (default `DefaultRangeChunkBytes`, 8 MiB), fetching one chunk ahead.
Memory is bounded at about three chunks. A short range, a failed GET or a cancelled context
surfaces as an error, never as a clean EOF. Always call `Close`. Use it for one long
sequential read; `BlobReaderAt` suits archive/zip's scattered small reads.
(`pkg/storage/range_reader.go`)

## Blob path convention

Icarus stores results under:

```
results/{executionID}/{nodeID}
```

The exact path is built by the `MessageService` or the calling service using `ResultMeta`
from `pkg/resolver`.

## Injecting into the client

```go
blob, err := storage.NewAzureBlobClient(connStr, "results", logger)
c.SetBlobStorage(blob)
```

This propagates the client into `MessageService` for large result uploads. Payloads above
the inline threshold (500 KB per `pkg/resolver.DefaultMaxInlineBytes`) are automatically
uploaded and replaced with a `BlobReference` in the result message.
