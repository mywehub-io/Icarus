package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"
)

// defaultContentType is what a blob whose path says nothing about its format gets.
const defaultContentType = "application/json"

func contentTypeOrDefault(ct string) string {
	if strings.TrimSpace(ct) == "" {
		return defaultContentType
	}
	return ct
}

// contentTypeForPath derives the stored content type from the blob path's extension.
//
// UploadResult takes no content type and cannot be given one without changing an interface
// Zeus also implements against, so the path is what it has to go on. That is enough: every
// result blob is now an archive and ends ".zip", while the consumer-graph offload — the one
// caller of UploadResult outside this package — writes ".json". Without this a container
// full of ZIP files would report itself as JSON to anything reading the header, which is
// exactly the kind of quiet mislabelling that sends a later reader down the wrong path.
func contentTypeForPath(blobPath string) string {
	switch strings.ToLower(path.Ext(blobPath)) {
	case ".zip":
		return "application/zip"
	case ".json":
		return "application/json"
	default:
		return defaultContentType
	}
}

func metadataPointers(metadata map[string]string) map[string]*string {
	if len(metadata) == 0 {
		return nil
	}
	out := make(map[string]*string, len(metadata))
	for k, v := range metadata {
		out[k] = to.Ptr(v)
	}
	return out
}

// countingReader tallies bytes passing through a stream so a streamed upload can
// report a size it never held in memory.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// BlobStorageClient interface for storing large workflow results
type BlobStorageClient interface {
	UploadResult(ctx context.Context, blobPath string, data []byte, metadata map[string]string) (string, error)
	DownloadResult(ctx context.Context, blobURL string) ([]byte, error)
	// DownloadFromURL downloads a blob from any URL within the same storage account
	// using the client's own credential. Unlike DownloadResult, the container name is
	// derived from the URL, not from the configured container. This is the correct method
	// to use when downloading blobs produced by other services (e.g. Elysium) that share
	// the same storage account but write to a different container.
	DownloadFromURL(ctx context.Context, blobURL string) ([]byte, error)

	// DownloadRange returns the bytes [offset, offset+count) of the blob at blobURL.
	// A count of zero reads from offset to the end of the blob.
	//
	// This is the primitive every partial read rests on. Paired with NewBlobReaderAt it
	// lets archive/zip locate and serve individual entries, so a consumer can move only
	// the fields it was mapped to rather than the whole payload.
	DownloadRange(ctx context.Context, blobURL string, offset, count int64) ([]byte, error)

	// UploadStream uploads from body without materialising it, for writers that produce
	// output incrementally. An empty contentType defaults to application/json, matching
	// UploadResult.
	UploadStream(ctx context.Context, blobPath string, body io.Reader, contentType string, metadata map[string]string) (string, error)

	// BlobSize returns the blob's exact length without transferring its contents.
	//
	// Opening an archive over ranged reads needs the total size up front. The result
	// message's BlobReference carries one, but the resolver reads from the consumer
	// graph, whose RequiredBlobFile records only a URL and the nodes inside it — so on
	// this path the size has to be asked for. It is one small request per source file,
	// not per key, which is what keeps it worth paying against downloading the whole
	// object.
	BlobSize(ctx context.Context, blobURL string) (int64, error)
}

// AzureBlobClient implements BlobStorageClient for Azure Blob Storage, with the account's shared
// key (NewAzureBlobClient, which also targets local Azurite instances over HTTP) or with a Microsoft
// Entra credential (NewAzureBlobClientWithCredential).
type AzureBlobClient struct {
	client        *azblob.Client
	serviceURL    string
	containerName string
	logger        *zap.Logger

	// Exactly one is set: how a client for a single blob URL signs in.
	sharedKey *azblob.SharedKeyCredential
	token     azcore.TokenCredential

	// small keeps the container's small run files, and is nil when every file is a blob.
	small *smallFiles

	// initMu guards containerInit. One client is shared across concurrently executing
	// units, so the unsynchronised check-and-set this replaced was a genuine data race
	// on every upload, not merely a theoretical one. A client with an Entra credential starts
	// with containerInit set: it never creates its container.
	initMu        sync.Mutex
	containerInit bool
}

// NewAzureBlobClient creates a new Azure Blob storage client from a standard connection string.
func NewAzureBlobClient(connectionString, containerName string, logger *zap.Logger) (*AzureBlobClient, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}
	if connectionString == "" {
		return nil, fmt.Errorf("connection string is required")
	}
	if containerName == "" {
		return nil, fmt.Errorf("container name is required")
	}

	params := parseConnectionString(connectionString)
	accountName := params["AccountName"]
	accountKey := params["AccountKey"]
	serviceURL := params["BlobEndpoint"]
	if accountName == "" || accountKey == "" {
		return nil, fmt.Errorf("account name and key are required in the connection string")
	}
	if serviceURL == "" {
		serviceURL = fmt.Sprintf("https://%s.blob.core.windows.net", accountName)
	}

	credential, err := azblob.NewSharedKeyCredential(accountName, accountKey)
	if err != nil {
		return nil, fmt.Errorf("failed to create shared key credential: %w", err)
	}

	clientOpts := &azblob.ClientOptions{
		ClientOptions: clientOptions(strings.HasPrefix(strings.ToLower(serviceURL), "http://")),
	}

	client, err := azblob.NewClientWithSharedKeyCredential(serviceURL, credential, clientOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to create blob client: %w", err)
	}

	return &AzureBlobClient{
		client:        client,
		serviceURL:    strings.TrimRight(serviceURL, "/"),
		containerName: containerName,
		sharedKey:     credential,
		logger:        logger,
	}, nil
}

// NewAzureBlobClientWithCredential creates a client that signs in with a Microsoft Entra credential,
// such as a workload identity (pkg/workloadidentity), and holds no account key. accountURL is the
// account's blob endpoint, https://<account>.blob.core.windows.net.
//
// The credential needs a blob data role on the container, which must exist: infrastructure code
// creates it, and the client never does. Methods that take a blob URL refuse one that is not on
// accountURL's host, before sending anything (see blobClientForURL).
func NewAzureBlobClientWithCredential(accountURL, containerName string, cred azcore.TokenCredential, logger *zap.Logger) (*AzureBlobClient, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}
	if cred == nil {
		return nil, fmt.Errorf("credential is required")
	}
	if containerName == "" {
		return nil, fmt.Errorf("container name is required")
	}
	serviceURL, err := normaliseAccountURL(accountURL)
	if err != nil {
		return nil, err
	}

	client, err := azblob.NewClient(serviceURL, cred, &azblob.ClientOptions{ClientOptions: clientOptions(false)})
	if err != nil {
		return nil, fmt.Errorf("failed to create blob client: %w", err)
	}
	return &AzureBlobClient{
		client:        client,
		serviceURL:    serviceURL,
		containerName: containerName,
		token:         cred,
		logger:        logger,
		containerInit: true,
	}, nil
}

// normaliseAccountURL accepts https://<host>[:<port>][/] and returns it without the final slash.
func normaliseAccountURL(accountURL string) (string, error) {
	raw := strings.TrimSpace(accountURL)
	if raw == "" {
		return "", fmt.Errorf("account URL is required")
	}
	// The refusal never repeats the value, nor url.Parse's error, which quotes it: a connection string
	// set here by mistake would put its key in the log.
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Host == "" || u.User != nil ||
		strings.Trim(u.Path, "/") != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("account URL must be https://<account host>, with no path, query or user")
	}
	return "https://" + u.Host, nil
}

// UploadResult uploads data to the configured container.
func (a *AzureBlobClient) UploadResult(ctx context.Context, blobPath string, data []byte, metadata map[string]string) (string, error) {
	ctx, op := a.startOp(ctx, spanBlobPut, logInfo, attribute.String("blob.path", blobPath))
	op.bytes(len(data))

	if key, ok := a.runFile(blobPath); ok {
		store, err := a.small.saveFile(ctx, key, data, true, func(ctx context.Context, data []byte) error {
			return a.uploadBlob(ctx, blobPath, data, contentTypeForPath(blobPath), metadata)
		})
		op.attr(attribute.String("blob.store", store))
		op.finish(err)
		if err != nil {
			return "", err
		}
		return a.URLFor(blobPath), nil
	}

	err := a.uploadBlob(ctx, blobPath, data, contentTypeForPath(blobPath), metadata)
	op.finish(err)
	if err != nil {
		return "", err
	}
	return a.URLFor(blobPath), nil
}

// uploadBlob stores data as a blob of the configured container.
func (a *AzureBlobClient) uploadBlob(ctx context.Context, blobPath string, data []byte, contentType string, metadata map[string]string) error {
	if err := a.ensureContainer(ctx); err != nil {
		return err
	}
	blobClient := a.client.ServiceClient().NewContainerClient(a.containerName).NewBlockBlobClient(blobPath)
	_, err := blobClient.UploadBuffer(ctx, data, &azblob.UploadBufferOptions{
		Metadata:    metadataPointers(metadata),
		HTTPHeaders: &blob.HTTPHeaders{BlobContentType: to.Ptr(contentType)},
	})
	if err != nil {
		return fmt.Errorf("blob upload failed: %w", err)
	}
	return nil
}

// UploadStream uploads from body without buffering the whole payload in memory.
//
// UploadBuffer requires the caller to hold every byte at once, which is the write-side
// half of the memory problem this package's ranged reads address on the read side.
//
// With SmallFilesOn the first 704 KB of a run's file are read before anything is sent: only a file
// that ends within them can go to the table.
func (a *AzureBlobClient) UploadStream(ctx context.Context, blobPath string, body io.Reader, contentType string, metadata map[string]string) (string, error) {
	if body == nil {
		return "", fmt.Errorf("body is required")
	}

	contentType = contentTypeOrDefault(contentType)
	ctx, op := a.startOp(ctx, spanBlobPut, logInfo,
		attribute.String("blob.path", blobPath),
		attribute.String("blob.content_type", contentType),
		attribute.Bool("blob.streamed", true),
	)

	key, isRunFile := a.runFile(blobPath)
	if isRunFile && a.small.save {
		head, err := io.ReadAll(io.LimitReader(body, maxRowBytes+1))
		if err != nil {
			op.bytes(len(head))
			op.finish(err)
			return "", fmt.Errorf("blob stream upload failed: %w", err)
		}
		if len(head) <= maxRowBytes {
			op.bytes(len(head))
			store, err := a.small.saveFile(ctx, key, head, false, func(ctx context.Context, data []byte) error {
				return a.uploadBlob(ctx, blobPath, data, contentType, metadata)
			})
			op.attr(attribute.String("blob.store", store))
			op.finish(err)
			if err != nil {
				return "", err
			}
			return a.URLFor(blobPath), nil
		}
		body = io.MultiReader(bytes.NewReader(head), body)
	}

	if err := a.ensureContainer(ctx); err != nil {
		op.finish(err)
		return "", err
	}

	containerClient := a.client.ServiceClient().NewContainerClient(a.containerName)
	blobClient := containerClient.NewBlockBlobClient(blobPath)

	// Count what actually went to the wire. Without this the span for a streamed
	// upload would carry no size at all, since the caller never knew one.
	counter := &countingReader{r: body}

	upload := func() error {
		_, err := blobClient.UploadStream(ctx, counter, &azblob.UploadStreamOptions{
			Metadata: metadataPointers(metadata),
			HTTPHeaders: &blob.HTTPHeaders{
				BlobContentType: to.Ptr(contentType),
			},
		})
		return err
	}
	var err error
	if isRunFile {
		err = a.small.saveBlob(ctx, key, upload)
	} else {
		err = upload()
	}
	op.bytes(int(counter.n))
	if err != nil {
		op.finish(err)
		return "", fmt.Errorf("blob stream upload failed: %w", err)
	}

	op.finish(nil)
	return blobClient.URL(), nil
}

// DownloadRange returns the bytes [offset, offset+count) of the blob at blobURL.
// A count of zero reads from offset to the end of the blob.
func (a *AzureBlobClient) DownloadRange(ctx context.Context, blobURL string, offset, count int64) ([]byte, error) {
	if blobURL == "" {
		return nil, fmt.Errorf("blob URL is required")
	}
	if offset < 0 {
		return nil, fmt.Errorf("offset must not be negative, got %d", offset)
	}
	if count < 0 {
		return nil, fmt.Errorf("count must not be negative, got %d", count)
	}

	ctx, op := a.startOp(ctx, spanBlobGetRange, logDebug,
		attribute.Int64("blob.range_offset", offset),
		attribute.Int64("blob.range_count", count),
	)

	var (
		data []byte
		err  error
	)
	if key, ok := a.runFileURL(blobURL); ok {
		var store string
		data, store, err = readFile(ctx, a.small, key,
			func(file []byte) ([]byte, error) { return cut(file, offset, count) },
			func(ctx context.Context) ([]byte, error) { return a.readBlobRange(ctx, blobURL, offset, count) })
		op.attr(attribute.String("blob.store", store))
	} else {
		data, err = a.readBlobRange(ctx, blobURL, offset, count)
	}
	if err != nil {
		op.finish(err)
		return nil, err
	}
	op.bytes(len(data))
	op.finish(nil)
	return data, nil
}

func (a *AzureBlobClient) readBlobRange(ctx context.Context, blobURL string, offset, count int64) ([]byte, error) {
	blobClient, err := a.blobClientForURL(blobURL)
	if err != nil {
		return nil, err
	}
	resp, err := blobClient.DownloadStream(ctx, &azblob.DownloadStreamOptions{
		Range: blob.HTTPRange{Offset: offset, Count: count},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to download blob range: %w", err)
	}
	defer resp.Body.Close()

	data, err := readBody(resp.Body, resp.ContentLength)
	if err != nil {
		return nil, fmt.Errorf("failed to read blob range: %w", err)
	}
	return data, nil
}

// DownloadResult downloads blob contents from the configured container.
func (a *AzureBlobClient) DownloadResult(ctx context.Context, reference string) ([]byte, error) {
	ctx, op := a.startOp(ctx, spanBlobGet, logInfo, attribute.Bool("blob.whole_object", true))

	blobPath, err := a.extractBlobPath(reference)
	if err != nil {
		op.finish(err)
		return nil, err
	}
	op.attr(attribute.String("blob.path", blobPath))

	containerClient := a.client.ServiceClient().NewContainerClient(a.containerName)
	blobClient := containerClient.NewBlobClient(blobPath)

	key, isRunFile := a.runFile(blobPath)
	data, err := a.downloadFile(ctx, op, key, isRunFile, blobClient)
	if err != nil {
		op.finish(err)
		return nil, err
	}

	op.bytes(len(data))
	op.finish(nil)
	return data, nil
}

// DownloadFromURL downloads a blob identified by its full URL using the client's own
// credential. It creates a blob-level client directly from the URL so it works with
// any container in the same storage account, not just the configured container.
func (a *AzureBlobClient) DownloadFromURL(ctx context.Context, blobURL string) ([]byte, error) {
	if blobURL == "" {
		return nil, fmt.Errorf("blob URL is required")
	}

	ctx, op := a.startOp(ctx, spanBlobGet, logInfo, attribute.Bool("blob.whole_object", true))

	blobClient, err := a.blobClientForURL(blobURL)
	if err != nil {
		op.finish(err)
		return nil, err
	}

	key, isRunFile := a.runFileURL(blobURL)
	data, err := a.downloadFile(ctx, op, key, isRunFile, blobClient)
	if err != nil {
		op.finish(err)
		return nil, err
	}

	op.bytes(len(data))
	op.finish(nil)
	return data, nil
}

// downloadFile reads a whole file: from its blob, or for a run's file from the store that holds it.
func (a *AzureBlobClient) downloadFile(ctx context.Context, op *blobOp, key rowKey, isRunFile bool, blobClient *blob.Client) ([]byte, error) {
	if !isRunFile {
		return downloadAll(ctx, blobClient)
	}
	data, store, err := readFile(ctx, a.small, key,
		func(file []byte) ([]byte, error) { return file, nil },
		func(ctx context.Context) ([]byte, error) { return downloadAll(ctx, blobClient) })
	op.attr(attribute.String("blob.store", store))
	return data, err
}

// BlobSize returns the blob's exact length via a properties request, transferring none
// of its contents.
func (a *AzureBlobClient) BlobSize(ctx context.Context, blobURL string) (int64, error) {
	if blobURL == "" {
		return 0, fmt.Errorf("blob URL is required")
	}

	ctx, op := a.startOp(ctx, spanBlobProperties, logDebug)

	blobClient, err := a.blobClientForURL(blobURL)
	if err != nil {
		op.finish(err)
		return 0, err
	}
	fromBlob := func(ctx context.Context) (int64, error) {
		props, err := blobClient.GetProperties(ctx, nil)
		if err != nil {
			return 0, fmt.Errorf("failed to read blob properties: %w", err)
		}
		if props.ContentLength == nil {
			return 0, fmt.Errorf("blob properties carried no content length")
		}
		return *props.ContentLength, nil
	}

	var size int64
	if key, ok := a.runFileURL(blobURL); ok {
		var store string
		size, store, err = readFile(ctx, a.small, key,
			func(file []byte) (int64, error) { return int64(len(file)), nil }, fromBlob)
		op.attr(attribute.String("blob.store", store))
	} else {
		size, err = fromBlob(ctx)
	}
	if err != nil {
		op.finish(err)
		return 0, err
	}
	op.attr(attribute.Int64("blob.size_bytes", size))
	op.finish(nil)
	return size, nil
}

// runFile returns the row of a path in the configured container. ok is false when the file can only be
// a blob: it is no run's file, or the account keeps every file in blob storage.
func (a *AzureBlobClient) runFile(blobPath string) (key rowKey, ok bool) {
	if a.small == nil {
		return rowKey{}, false
	}
	return runFileKey(blobPath)
}

// runFileURL is runFile for a URL. A URL in another container is always a blob.
func (a *AzureBlobClient) runFileURL(blobURL string) (key rowKey, ok bool) {
	prefix := a.serviceURL + "/" + a.containerName + "/"
	if a.small == nil || len(blobURL) <= len(prefix) || !strings.EqualFold(blobURL[:len(prefix)], prefix) {
		return rowKey{}, false
	}
	name, _, _ := strings.Cut(blobURL[len(prefix):], "?")
	name, err := url.PathUnescape(name)
	if err != nil {
		return rowKey{}, false
	}
	return runFileKey(name)
}

// ErrForeignBlobURL is returned by a client with an Entra credential for a blob URL that is not on
// its own storage account.
var ErrForeignBlobURL = errors.New("blob URL is not on this client's storage account")

// blobClientForURL builds a blob-level client for any URL in the same storage account.
// Shared by DownloadFromURL, DownloadRange and BlobSize so the HTTP/Azurite carve-out lives once.
//
// With an Entra credential the URL must be on the client's own account. Blob URLs arrive in
// messages, and unlike a shared key, which only signs a request, a token is sent in it: whatever
// host the URL names would receive a token good for everything the identity can reach.
func (a *AzureBlobClient) blobClientForURL(blobURL string) (*blob.Client, error) {
	if c := a.ownBlobClient(blobURL); c != nil {
		return c, nil
	}
	var (
		blobClient *blob.Client
		err        error
	)
	if a.token != nil {
		if err := a.requireOwnAccount(blobURL); err != nil {
			return nil, err
		}
		blobClient, err = blob.NewClient(blobURL, a.token, &blob.ClientOptions{ClientOptions: clientOptions(false)})
	} else {
		blobClient, err = blob.NewClientWithSharedKeyCredential(blobURL, a.sharedKey, &blob.ClientOptions{
			ClientOptions: clientOptions(strings.HasPrefix(strings.ToLower(a.serviceURL), "http://")),
		})
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create blob client for URL: %w", err)
	}
	return blobClient, nil
}

// ownBlobClient is the client for a URL in the configured container, sharing this client's pipeline
// and credential instead of building new ones for every read. It returns nil unless its URL is
// blobURL to the byte, so any other URL, one with a query included, is handled as given.
func (a *AzureBlobClient) ownBlobClient(blobURL string) *blob.Client {
	rest, ok := strings.CutPrefix(blobURL, a.serviceURL+"/"+a.containerName+"/")
	if !ok || rest == "" || strings.ContainsAny(rest, "?#") {
		return nil
	}
	name, err := url.PathUnescape(rest)
	if err != nil {
		return nil
	}
	c := a.client.ServiceClient().NewContainerClient(a.containerName).NewBlobClient(name)
	if c.URL() != blobURL {
		return nil
	}
	return c
}

// requireOwnAccount refuses any URL but an https one on the client's account host. The error does
// not repeat the URL, which may carry a SAS.
func (a *AzureBlobClient) requireOwnAccount(blobURL string) error {
	u, err := url.Parse(blobURL)
	if err != nil {
		return fmt.Errorf("%w: it does not parse", ErrForeignBlobURL)
	}
	if !strings.EqualFold(u.Scheme, "https") || u.User != nil ||
		!strings.EqualFold("https://"+u.Host, a.serviceURL) {
		return fmt.Errorf("%w: scheme %q, host %q", ErrForeignBlobURL, u.Scheme, u.Host)
	}
	return nil
}

// readBody is io.ReadAll into a buffer of the response's own length, when it states one, so a large
// range is not copied into ever larger buffers.
func readBody(body io.Reader, length *int64) ([]byte, error) {
	if length == nil || *length <= 0 {
		return io.ReadAll(body)
	}
	buf := bytes.NewBuffer(make([]byte, 0, *length+bytes.MinRead)) // MinRead: room to see the end
	_, err := buf.ReadFrom(body)
	return buf.Bytes(), err
}

func downloadAll(ctx context.Context, blobClient *blob.Client) ([]byte, error) {
	resp, err := blobClient.DownloadStream(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to download blob: %w", err)
	}
	defer resp.Body.Close()

	data, err := readBody(resp.Body, resp.ContentLength)
	if err != nil {
		return nil, fmt.Errorf("failed to read blob data: %w", err)
	}
	return data, nil
}

// ensureContainer creates the configured container once per client.
//
// The lock is held across the create call deliberately: concurrent first uploads then
// wait for one creation rather than each issuing their own and racing to set the flag.
// After initialisation this is an uncontended lock and unlock per upload.
func (a *AzureBlobClient) ensureContainer(ctx context.Context) error {
	a.initMu.Lock()
	defer a.initMu.Unlock()

	if a.containerInit {
		return nil
	}

	_, err := a.client.CreateContainer(ctx, a.containerName, nil)
	if err != nil {
		var respErr *azcore.ResponseError
		if strings.Contains(strings.ToLower(err.Error()), "containeralreadyexists") {
			a.containerInit = true
			return nil
		}
		if errors.As(err, &respErr) {
			if respErr.ErrorCode == "ContainerAlreadyExists" {
				a.containerInit = true
				return nil
			}
		}
		return fmt.Errorf("failed to ensure container: %w", err)
	}

	a.containerInit = true
	return nil
}

func parseConnectionString(connectionString string) map[string]string {
	parts := strings.Split(connectionString, ";")
	params := make(map[string]string, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idx := strings.Index(part, "=")
		if idx <= 0 {
			continue
		}
		key := part[:idx]
		value := part[idx+1:]
		params[key] = value
	}
	return params
}

func (a *AzureBlobClient) extractBlobPath(reference string) (string, error) {
	ref := strings.TrimSpace(reference)
	if ref == "" {
		return "", fmt.Errorf("blob reference is required")
	}

	lowerSvc := strings.ToLower(a.serviceURL)
	lowerRef := strings.ToLower(ref)
	if strings.HasPrefix(lowerRef, lowerSvc) {
		ref = ref[len(a.serviceURL):]
	}

	if idx := strings.Index(ref, "?"); idx != -1 {
		ref = ref[:idx]
	}

	ref = strings.TrimSpace(ref)
	decodedRef, err := url.PathUnescape(ref)
	if err == nil && decodedRef != "" {
		ref = decodedRef
	}

	u, err := url.Parse(ref)
	if err == nil && u.Host != "" {
		ref = u.Path
	}

	ref = strings.TrimPrefix(ref, "/")
	ref = strings.TrimPrefix(ref, a.containerName+"/")

	if ref == "" {
		return "", fmt.Errorf("blob path is empty")
	}

	return ref, nil
}

// URLFor returns the URL of blobPath in the configured container, escaped as the SDK escapes
// it, so a path can be handed to DownloadRange and BlobSize, which take URLs.
func (a *AzureBlobClient) URLFor(blobPath string) string {
	return a.client.ServiceClient().NewContainerClient(a.containerName).NewBlockBlobClient(blobPath).URL()
}

// DeleteBlob deletes blobPath from the configured container. A blob that does not exist is not
// an error: the caller wants it gone, and it is.
func (a *AzureBlobClient) DeleteBlob(ctx context.Context, blobPath string) error {
	ctx, op := a.startOp(ctx, spanBlobDelete, logInfo, attribute.String("blob.path", blobPath))
	deleteBlob := func() error {
		_, err := a.client.DeleteBlob(ctx, a.containerName, blobPath, nil)
		if hasStatus(err, http.StatusNotFound) {
			return nil
		}
		return err
	}
	var err error
	if key, ok := a.runFile(blobPath); ok {
		err = a.small.remove(ctx, key, deleteBlob) // either store may hold the file, and both may
	} else {
		err = deleteBlob()
	}
	if err != nil {
		op.finish(err)
		return fmt.Errorf("blob delete failed: %w", err)
	}
	op.finish(nil)
	return nil
}
