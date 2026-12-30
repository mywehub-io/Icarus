package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/data/aztables"
)

// rowTable is the part of a table smallFiles uses. azureTable implements it; tests use one in memory.
type rowTable interface {
	// save stores 1 to maxBatchRows rows of one partition, whole or not at all.
	save(ctx context.Context, entities [][]byte) error
	// get returns nil, without an error, when there is no such row.
	get(ctx context.Context, key rowKey) (*fileRow, error)
	// remove deletes the row if it still has etag. A row that is already gone is not an error;
	// one that has another etag is errRowChanged.
	remove(ctx context.Context, key rowKey, etag azcore.ETag) error
	// removeAll deletes up to maxBatchRows rows of one partition, whole or not at all.
	removeAll(ctx context.Context, keys []rowKey) error
	// list calls fn for the rows filter selects, in key order and without their content, until fn
	// returns false. pageSize 0 is the service's own.
	list(ctx context.Context, filter string, pageSize int32, fn func(rowInfo) (bool, error)) error
}

var errRowChanged = errors.New("the row was replaced")

// fileRow is a file read from the table.
type fileRow struct {
	data     []byte
	saved    int64 // when the save of this copy began, by its writer's clock, in Unix nanoseconds
	modified time.Time
	etag     azcore.ETag
}

// rowInfo is a listed row.
type rowInfo struct {
	key      rowKey
	size     int64
	modified time.Time
}

// A row's properties: its size, when its save began, and its content in pieces of SmallFileMaxBytes
// (D, D1, D2, ...).
const (
	propSize  = "S"
	propSaved = "T"
	propData  = "D"
)

func dataProperty(i int) string {
	if i == 0 {
		return propData
	}
	return propData + strconv.Itoa(i)
}

// encodeRow writes the JSON the service takes. The keys need no escaping (runFileKey).
func encodeRow(key rowKey, data []byte, saved time.Time) []byte {
	b := make([]byte, 0, base64.StdEncoding.EncodedLen(len(data))+len(key.partition)+len(key.row)+160+48*(len(data)/SmallFileMaxBytes))
	b = fmt.Appendf(b, `{"PartitionKey":"%s","RowKey":"%s","%s":%d,"%s@odata.type":"Edm.Int64","%s":"%d"`,
		key.partition, key.row, propSize, len(data), propSaved, propSaved, saved.UnixNano())
	for i := 0; i == 0 || len(data) > 0; i++ {
		part := data[:min(len(data), SmallFileMaxBytes)]
		data = data[len(part):]
		name := dataProperty(i)
		b = fmt.Appendf(b, `,"%s@odata.type":"Edm.Binary","%s":"`, name, name)
		b = base64.StdEncoding.AppendEncode(b, part)
		b = append(b, '"')
	}
	return append(b, '}')
}

func decodeRow(entity []byte) (*fileRow, error) {
	var props map[string]json.RawMessage
	if err := json.Unmarshal(entity, &props); err != nil {
		return nil, fmt.Errorf("the row is not JSON")
	}
	var (
		row   fileRow
		size  int
		saved string
	)
	if json.Unmarshal(props[propSize], &size) != nil || json.Unmarshal(props[propSaved], &saved) != nil {
		return nil, fmt.Errorf("the row is not a run file")
	}
	row.saved, _ = strconv.ParseInt(saved, 10, 64)
	_ = json.Unmarshal(props["Timestamp"], &row.modified)
	for i := 0; ; i++ {
		raw, ok := props[dataProperty(i)]
		if !ok {
			break
		}
		var part []byte
		if err := json.Unmarshal(raw, &part); err != nil {
			return nil, fmt.Errorf("the row's content is not base64")
		}
		if i == 0 {
			row.data = part
		} else {
			row.data = append(row.data, part...)
		}
	}
	if len(row.data) != size {
		return nil, fmt.Errorf("the row holds %d bytes of a %d byte file", len(row.data), size)
	}
	return &row, nil
}

// azureTable is rowTable on Azure Table Storage.
type azureTable struct {
	client *aztables.Client

	// create is set with a shared key: the table is then created before the first save, as a container
	// is. With an Entra credential infrastructure code creates it.
	create  bool
	initMu  sync.Mutex
	created bool
}

// tableHTTPClient is the one HTTP client every table client in the process uses.
var tableHTTPClient = newTableHTTPClient()

// newTableHTTPClient is the blob clients' HTTP client with connections of its own that acknowledge
// what they receive at once (acknowledgeAtOnce).
func newTableHTTPClient() *http.Client {
	client := newSharedHTTPClient()
	transport := client.Transport.(*http.Transport)
	transport.DialContext = acknowledgeAtOnce(transport.DialContext)
	return client
}

func tableClientOptions(insecureHTTP bool) *aztables.ClientOptions {
	return &aztables.ClientOptions{ClientOptions: azcore.ClientOptions{
		Transport:                       tableHTTPClient,
		InsecureAllowCredentialWithHTTP: insecureHTTP,
		// Tries go on in the background once blob storage has the file.
		Retry:            policy.RetryOptions{MaxRetries: 3, RetryDelay: 200 * time.Millisecond, TryTimeout: storeTimeout / 2},
		PerRetryPolicies: []policy.Policy{batchStatus{}},
	}}
}

// tableName names a container's table. Table names take letters and digits only.
func tableName(container string) string {
	name := []byte("runfiles")
	for i := 0; i < len(container); i++ {
		if alphanumeric(container[i]) {
			name = append(name, container[i])
		}
	}
	return strings.ToLower(string(name[:min(len(name), 63)]))
}

// tableEndpoint is the account's table endpoint: the connection string's TableEndpoint, or the blob
// endpoint's host with "blob" replaced.
func tableEndpoint(fromConnectionString, blobEndpoint string) (string, error) {
	if e := strings.TrimRight(strings.TrimSpace(fromConnectionString), "/"); e != "" {
		return e, nil
	}
	u, err := url.Parse(blobEndpoint)
	if err != nil || strings.Count(u.Host, ".blob.") != 1 {
		return "", fmt.Errorf("the table endpoint cannot be derived from the blob endpoint: set TableEndpoint in the connection string")
	}
	u.Host = strings.Replace(u.Host, ".blob.", ".table.", 1)
	return strings.TrimRight(u.String(), "/"), nil
}

func (t *azureTable) ensure(ctx context.Context) error {
	if !t.create {
		return nil
	}
	t.initMu.Lock()
	defer t.initMu.Unlock()
	if t.created {
		return nil
	}
	if _, err := t.client.CreateTable(ctx, nil); err != nil && !hasCode(err, aztables.TableAlreadyExists) {
		return err
	}
	t.created = true
	return nil
}

func (t *azureTable) save(ctx context.Context, entities [][]byte) error {
	if err := t.ensure(ctx); err != nil {
		return err
	}
	if len(entities) == 1 {
		_, err := t.client.UpsertEntity(ctx, entities[0], &aztables.UpsertEntityOptions{UpdateMode: aztables.UpdateModeReplace})
		return err
	}
	return t.submit(ctx, aztables.TransactionTypeInsertReplace, entities)
}

func (t *azureTable) submit(ctx context.Context, action aztables.TransactionType, entities [][]byte) error {
	actions := make([]aztables.TransactionAction, len(entities))
	for i, e := range entities {
		actions[i] = aztables.TransactionAction{ActionType: action, Entity: e}
	}
	_, err := t.client.SubmitTransaction(ctx, actions, nil)
	return err
}

func (t *azureTable) get(ctx context.Context, key rowKey) (*fileRow, error) {
	resp, err := t.client.GetEntity(ctx, key.partition, key.row, nil)
	if err != nil {
		if hasStatus(err, http.StatusNotFound) && (t.create || !hasCode(err, aztables.TableNotFound)) {
			return nil, nil
		}
		return nil, err
	}
	row, err := decodeRow(resp.Value)
	if err != nil {
		return nil, err
	}
	row.etag = resp.ETag
	return row, nil
}

func (t *azureTable) remove(ctx context.Context, key rowKey, etag azcore.ETag) error {
	_, err := t.client.DeleteEntity(ctx, key.partition, key.row, &aztables.DeleteEntityOptions{IfMatch: &etag})
	switch {
	case hasStatus(err, http.StatusNotFound) && (t.create || !hasCode(err, aztables.TableNotFound)):
		return nil
	case hasStatus(err, http.StatusPreconditionFailed):
		return errRowChanged
	}
	return err
}

func (t *azureTable) removeAll(ctx context.Context, keys []rowKey) error {
	entities := make([][]byte, len(keys))
	for i, k := range keys {
		entities[i] = fmt.Appendf(nil, `{"PartitionKey":"%s","RowKey":"%s"}`, k.partition, k.row)
	}
	return t.submit(ctx, aztables.TransactionTypeDelete, entities)
}

func (t *azureTable) list(ctx context.Context, filter string, pageSize int32, fn func(rowInfo) (bool, error)) error {
	opts := &aztables.ListEntitiesOptions{Filter: &filter, Select: to.Ptr("PartitionKey,RowKey,Timestamp," + propSize)}
	if pageSize > 0 {
		opts.Top = &pageSize
	}
	pager := t.client.NewListEntitiesPager(opts)
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			if t.create && hasCode(err, aztables.TableNotFound) {
				return nil
			}
			return err
		}
		for _, e := range page.Entities {
			var r struct {
				PartitionKey, RowKey string
				Timestamp            time.Time
				S                    int64
			}
			if err := json.Unmarshal(e, &r); err != nil {
				return fmt.Errorf("a listed row is not JSON")
			}
			more, err := fn(rowInfo{key: rowKey{partition: r.PartitionKey, row: r.RowKey}, size: r.S, modified: r.Timestamp})
			if err != nil || !more {
				return err
			}
		}
	}
	return nil
}

func hasStatus(err error, status int) bool {
	var re *azcore.ResponseError
	return errors.As(err, &re) && re.StatusCode == status
}

func hasCode(err error, code aztables.TableErrorCode) bool {
	var re *azcore.ResponseError
	return errors.As(err, &re) && re.ErrorCode == string(code)
}

// batchStatus gives the answer to a failed batch its own status and code. The service answers every
// batch it can parse with 202 and puts the failure in the body, where the SDK's retry does not look:
// without this a batch is not tried again after a 500 or 503, and the caller cannot tell those from a
// refusal.
type batchStatus struct{}

var (
	innerStatus = regexp.MustCompile(`(?m)^HTTP/1\.1 ([45]\d\d)\b`)
	innerCode   = regexp.MustCompile(`"code"\s*:\s*"([A-Za-z]+)"`)
)

func (batchStatus) Do(req *policy.Request) (*http.Response, error) {
	resp, err := req.Next()
	if err != nil || resp.StatusCode != http.StatusAccepted || !strings.HasSuffix(req.Raw().URL.Path, "/$batch") {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if m := innerStatus.FindSubmatch(body); m != nil {
		resp.StatusCode, _ = strconv.Atoi(string(m[1]))
		resp.Status = string(m[1]) + " " + http.StatusText(resp.StatusCode)
		if c := innerCode.FindSubmatch(body); c != nil {
			resp.Header.Set("x-ms-error-code", string(c[1]))
		}
	}
	return resp, nil
}
