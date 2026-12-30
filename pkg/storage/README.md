# pkg/storage

Azure Blob Storage client for large Icarus result payloads, and for the files of a run.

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
	SmallFiles:       cfg.Storage.SmallFiles, // "off" (default), "read" or "on"
})
client, err := account.Container("elysium", logger) // *AzureBlobClient
sdk, err := account.Client()                        // *azblob.Client
```

The choice between the two clients above, made in one place. Services configure storage through it.
An unknown `Auth` is an error, never a fallback to the key. A service whose storage is optional tests
`AccountConfig.Configured()`, not the connection string.

## Small run files in a table

Azure charges a blob write by the request, whatever its size, and most files of a run are a few KB.
`AccountConfig.SmallFiles` keeps them in Azure Table Storage in the same account, where a write costs a
small fraction of that. Paths, blob URLs and the client's methods stay the same.

| `SmallFiles` | Saves | Reads and deletes |
|---|---|---|
| `off` (default) | blob storage | blob storage |
| `read` | blob storage | both |
| `on` | the table for a file of up to 64 KB, blob storage for a larger one | both |

**Rollout:** give every process that reads or deletes run files `read` before any process gets `on`. After
that, `read` is always a safe step back, and `off` is not: a process that is off does not see files in the
table.

**What it covers:** paths `results/{workflow}/{run}/...` in the client's own container, with ids of letters,
digits, `-` and `.`. Any other file is a blob, as is one whose name does not fit a row key (512 characters,
with each character other than letters, digits, `.`, `_`, `-` and `/` counting as three or more).

**Each store stands in for the other.** Both can stall for seconds while the service moves data between its
servers. A request that has no answer after 250 ms, or fails, also goes to the other store. The first store to
confirm a save ends the wait. A read uses the blob only if the table has no row, fails, or is silent for a
second, because the blob can be the older copy:

| Request | First | Then |
|---|---|---|
| Save, up to 64 KB | table | blob storage |
| Save, up to 704 KB | blob storage | table |
| Save, larger | blob storage | nothing: a row cannot hold it |
| Read | table | blob storage, and the table again |

A read asks the table again after 250 ms, 750 ms, 1.75 s and 3.75 s: during a stall, requests the service
already has can hang for seconds while new ones are answered at once. A save is not repeated, because one that
hangs could still land on top of a later one.

A file is reported missing only when both stores say so, with the blob service's own 404; a table that did not
answer is an error.

**Under load** the second requests must not make things worse:

- A stall is often of a few key ranges, so each of the 16 has its own limits: 16 saves and 24 reads at once in a
  process, and 128 saves in all. Saves past them wait and share requests. A range that has all 16 under way and
  answers none sends the next files straight to blob storage, as does a queue of 32 MB.
- When most requests are slow, the process is short of CPU or the whole service is slow, and the 250 ms grow to
  three times what a typical request takes, up to 2 s.
- A request nobody waits for any more may finish within a second. Cancelling it would close its connection, and
  opening new ones is what a busy process can afford least.

What this cannot hide: a small file is usually only in the table, so it cannot be read while its key range
answers nothing; and when both stores stall at once, a save waits for the first of them to answer.

**One path, two stores.** A row is the newest copy of its file, so reads ask the table first. A path can be
saved twice, when a step is redelivered: a file saved as a blob is reported as saved once no older row is left
at its path. `small_files.go` has the rules and the gaps they leave when the table fails or stays silent.

**Batches.** A save waits up to 1 ms for others of the same run and goes with them in one request, in the order
they were made. `UploadResult` and `UploadStream` return once the service has confirmed the file, as before.

**Needs:** the table `runfiles{container}` (letters and digits only, so `elysium` gives `runfileselysium`). With
the account key it is created before the first save. With Entra it must exist, and the identity needs Storage
Table Data Contributor on it. The endpoint is the connection string's `TableEndpoint`, or the blob endpoint with
`blob` replaced by `table`.

**`CopyFromURL`** returns `ErrCopyNotStarted` for a run file of up to 64 KB when `on`: the service cannot copy
into a table, so the caller streams it. A signed blob URL likewise does not reach a file in the table.

**Cleaning up.** `Account.SmallFiles(container, logger)` lists workflows, runs and files in the table and deletes a
run's rows. It never touches blob storage, which may hold other files of the same run and copies of these.

Spans and log lines carry `blob.store`, `table` or `blob`, for the store that served the request.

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
