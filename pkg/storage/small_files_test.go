package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// store is a fake of either service. before runs ahead of every request and may block or fail it.
type store struct {
	mu     sync.Mutex
	before func(ctx context.Context, op, name string) error
	calls  []string
}

func (s *store) enter(ctx context.Context, op, name string) error {
	s.mu.Lock()
	s.calls = append(s.calls, op+" "+name)
	before := s.before
	s.mu.Unlock()
	if before != nil {
		return before(ctx, op, name)
	}
	return ctx.Err()
}

func (s *store) set(before func(ctx context.Context, op, name string) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.before = before
}

func (s *store) count(op string) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.calls {
		if strings.HasPrefix(c, op+" ") {
			n++
		}
	}
	return n
}

// stalled blocks requests until release is called.
func stalled() (before func(context.Context, string, string) error, release func()) {
	ch := make(chan struct{})
	return func(ctx context.Context, _, _ string) error {
		select {
		case <-ch:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, sync.OnceFunc(func() { close(ch) })
}

func failing(status int, code string) func(context.Context, string, string) error {
	return func(context.Context, string, string) error {
		return &azcore.ResponseError{StatusCode: status, ErrorCode: code}
	}
}

// memTable is a rowTable in memory.
type memTable struct {
	store
	rows map[rowKey]*fileRow
	tag  int
	bad  string // a row key the table refuses
}

var entityKeys = regexp.MustCompile(`"PartitionKey":"([^"]+)","RowKey":"([^"]+)"`)

func (m *memTable) save(ctx context.Context, entities [][]byte) error {
	if err := m.enter(ctx, "save", strconv.Itoa(len(entities))); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := map[rowKey]*fileRow{}
	for _, e := range entities {
		k := entityKeys.FindSubmatch(e)
		key := rowKey{string(k[1]), string(k[2])}
		if rows[key] != nil || m.bad == key.row {
			return &azcore.ResponseError{StatusCode: 400, ErrorCode: "InvalidInput"}
		}
		row, err := decodeRow(e)
		if err != nil {
			return err
		}
		m.tag++
		row.etag, row.modified = azcore.ETag(strconv.Itoa(m.tag)), time.Now()
		rows[key] = row
	}
	for k, r := range rows {
		m.rows[k] = r
	}
	return nil
}

func (m *memTable) get(ctx context.Context, key rowKey) (*fileRow, error) {
	if err := m.enter(ctx, "get", key.row); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rows[key], nil
}

func (m *memTable) remove(ctx context.Context, key rowKey, etag azcore.ETag) error {
	if err := m.enter(ctx, "remove", key.row); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.rows[key]; r != nil && etag != azcore.ETagAny && etag != r.etag {
		return errRowChanged
	}
	delete(m.rows, key)
	return nil
}

func (m *memTable) removeAll(ctx context.Context, keys []rowKey) error {
	if err := m.enter(ctx, "removeAll", strconv.Itoa(len(keys))); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		if m.rows[k] == nil {
			return &azcore.ResponseError{StatusCode: 404, ErrorCode: "ResourceNotFound"}
		}
	}
	for _, k := range keys {
		delete(m.rows, k)
	}
	return nil
}

var filterRange = regexp.MustCompile(`^PartitionKey ge '([^']+)' and PartitionKey lt '([^']+)'$`)

func (m *memTable) list(ctx context.Context, filter string, _ int32, fn func(rowInfo) (bool, error)) error {
	if err := m.enter(ctx, "list", filter); err != nil {
		return err
	}
	in := func(p string) bool { return "PartitionKey eq '"+p+"'" == filter }
	if r := filterRange.FindStringSubmatch(filter); r != nil {
		in = func(p string) bool { return p >= r[1] && p < r[2] }
	}
	m.mu.Lock()
	var found []rowInfo
	for k, r := range m.rows {
		if in(k.partition) {
			found = append(found, rowInfo{key: k, size: int64(len(r.data)), modified: r.modified})
		}
	}
	m.mu.Unlock()
	slices.SortFunc(found, func(a, b rowInfo) int {
		return strings.Compare(a.key.partition+"\x00"+a.key.row, b.key.partition+"\x00"+b.key.row)
	})
	for _, r := range found {
		if more, err := fn(r); err != nil || !more {
			return err
		}
	}
	return nil
}

func (m *memTable) has(path string) bool {
	key, _ := runFileKey(path)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rows[key] != nil
}

// memBlobs is a blob service in memory, behind HTTP.
type memBlobs struct {
	store
	blobs  map[string][]byte
	blocks map[string][]byte // of uploads in blocks, until their list is committed
}

func (m *memBlobs) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	name := strings.TrimPrefix(r.URL.Path, "/runs/")
	if r.URL.Query().Get("restype") == "container" {
		w.WriteHeader(http.StatusCreated)
		return
	}
	if err := m.enter(r.Context(), r.Method, name); err != nil {
		var re *azcore.ResponseError
		if errors.As(err, &re) {
			w.Header().Set("x-ms-error-code", re.ErrorCode)
			w.WriteHeader(re.StatusCode)
		}
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.blobs[name]
	comp := r.URL.Query().Get("comp")
	switch {
	case comp == "block":
		m.blocks[name+r.URL.Query().Get("blockid")] = body
		w.WriteHeader(http.StatusCreated)
	case comp == "blocklist":
		var whole []byte
		for _, id := range regexp.MustCompile(`<Latest>([^<]+)</Latest>`).FindAllSubmatch(body, -1) {
			whole = append(whole, m.blocks[name+string(id[1])]...)
		}
		m.blobs[name] = whole
		w.WriteHeader(http.StatusCreated)
	case comp == "properties":
		w.WriteHeader(http.StatusOK)
	case r.Header.Get("x-ms-copy-source") != "":
		m.blobs[name] = []byte("copied")
		w.WriteHeader(http.StatusAccepted)
	case r.Method == http.MethodPut:
		m.blobs[name] = body
		w.WriteHeader(http.StatusCreated)
	case !ok:
		w.Header().Set("x-ms-error-code", "BlobNotFound")
		w.WriteHeader(http.StatusNotFound)
	case r.Method == http.MethodDelete:
		delete(m.blobs, name)
		w.WriteHeader(http.StatusAccepted)
	default:
		if rng := r.Header.Get("x-ms-range"); rng != "" {
			r.Header.Set("Range", rng)
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
	}
}

func (m *memBlobs) get(path string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.blobs[path]
	return b, ok
}

type rig struct {
	table *memTable
	blobs *memBlobs
	url   string
}

func newRig(t *testing.T) *rig {
	r := &rig{table: &memTable{rows: map[rowKey]*fileRow{}}, blobs: &memBlobs{blobs: map[string][]byte{}, blocks: map[string][]byte{}}}
	srv := httptest.NewServer(r.blobs)
	t.Cleanup(srv.Close)
	r.url = srv.URL
	return r
}

// client is one process's client: each has its own queue.
func (r *rig) client(t *testing.T, mode string) *AzureBlobClient {
	opts := clientOptions(true)
	opts.Retry.MaxRetries = -1
	bc, err := azblob.NewClientWithNoCredential(r.url, &azblob.ClientOptions{ClientOptions: opts})
	require.NoError(t, err)
	c := &AzureBlobClient{client: bc, serviceURL: r.url, containerName: "runs", logger: zap.NewNop(), containerInit: true}
	if mode != SmallFilesOff {
		c.small = newSmallFiles(r.table, mode, nil)
		c.small.olderRetry = 5 * time.Millisecond
		c.small.quicker(40 * time.Millisecond)
	}
	return c
}

// quicker shortens the wait before the other store, or the table again, is asked.
func (s *smallFiles) quicker(after time.Duration) {
	s.pace.least = after
}

// settle waits until nothing is under way in the background.
func (s *smallFiles) settle() {
	for {
		s.turnMu.Lock()
		s.queue.mu.Lock()
		s.olderMu.Lock()
		busy := len(s.turns) + len(s.queue.runs) + len(s.older)
		s.olderMu.Unlock()
		s.queue.mu.Unlock()
		s.turnMu.Unlock()
		if busy == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

const runPath = "results/wf-1/run-1/"

func filled(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

func mustPut(t *testing.T, c *AzureBlobClient, path string, data []byte) {
	t.Helper()
	got, err := c.UploadResult(context.Background(), path, data, map[string]string{"run_id": "run-1"})
	require.NoError(t, err)
	require.Equal(t, c.URLFor(path), got)
}

func mustHold(t *testing.T, c *AzureBlobClient, path string, want []byte) {
	t.Helper()
	ctx := context.Background()
	got, err := c.DownloadFromURL(ctx, c.URLFor(path))
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got), "%s: %d bytes, want %d", path, len(got), len(want))
	got, err = c.DownloadResult(ctx, c.URLFor(path))
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got))
	size, err := c.BlobSize(ctx, c.URLFor(path))
	require.NoError(t, err)
	require.EqualValues(t, len(want), size)
}

func TestRunFileKey(t *testing.T) {
	for _, name := range []string{"a.json", "n/payload.csv", "_items/n/item-1-0.input.json", "f/0-A b'ü~|#?%.txt", strings.Repeat("a", 512)} {
		key, ok := runFileKey("results/wf-1/run.2/" + name)
		require.True(t, ok, name)
		require.Regexp(t, `^[0-9a-f]_wf-1_run\.2$`, key.partition)
		require.Regexp(t, `^[A-Za-z0-9._|~-]+$`, key.row)
		back, err := unescapeName(key.row)
		require.NoError(t, err)
		require.Equal(t, name, back)
	}
	for _, path := range []string{
		"", "results/", "results/w", "results/w/r", "results/w/r/", "results/w/r/a//b", "results/w/r/../b", "results/w/r/./b",
		"results//r/a", "results/w_1/r/a", "results/w/r 1/a", "results/../r/a", "other/w/r/a", "consumer-graphs/w/r/a.json",
		"results/w/r/" + strings.Repeat("a", 513), "results/w/r/" + strings.Repeat("é", 100),
	} {
		_, ok := runFileKey(path)
		require.False(t, ok, path)
	}
	_, err := unescapeName("a~4")
	require.Error(t, err)
	_, err = unescapeName("a~zz")
	require.Error(t, err)
}

func TestRowRoundTrip(t *testing.T) {
	now := time.Now()
	for _, n := range []int{0, 1, SmallFileMaxBytes - 1, SmallFileMaxBytes, SmallFileMaxBytes + 1, maxRowBytes} {
		data := make([]byte, n)
		_, _ = rand.New(rand.NewSource(int64(n))).Read(data)
		e := encodeRow(rowKey{"0_w_r", "a"}, data, now)
		row, err := decodeRow(e)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, row.data))
		require.Equal(t, now.UnixNano(), row.saved)
		if n > 0 {
			_, err = decodeRow(bytes.Replace(e, []byte(fmt.Sprintf(`"S":%d`, n)), []byte(`"S":7000000`), 1))
			require.ErrorContains(t, err, "7000000 byte file")
		}
	}
	for _, bad := range []string{``, `{}`, `{"S":1}`, `{"S":1,"T":"1","D":"%%"}`} {
		_, err := decodeRow([]byte(bad))
		require.Error(t, err, bad)
	}
}

func TestFilesGoWhereTheirSizeSays(t *testing.T) {
	for _, tc := range []struct {
		mode    string
		size    int
		inTable bool
	}{
		{SmallFilesOff, 10, false}, {SmallFilesRead, 10, false},
		{SmallFilesOn, 0, true}, {SmallFilesOn, SmallFileMaxBytes, true}, {SmallFilesOn, SmallFileMaxBytes + 1, false},
		{SmallFilesOn, maxRowBytes, false}, {SmallFilesOn, maxRowBytes + 1, false}, {SmallFilesOn, 3 << 20, false},
	} {
		for _, how := range []string{"result", "stream"} {
			t.Run(fmt.Sprintf("%s %d %s", tc.mode, tc.size, how), func(t *testing.T) {
				r := newRig(t)
				c := r.client(t, tc.mode)
				path, data := runPath+"n/payload.csv", filled(tc.size, 'x')
				if how == "result" {
					mustPut(t, c, path, data)
				} else {
					got, err := c.UploadStream(context.Background(), path, bytes.NewReader(data), "text/csv", nil)
					require.NoError(t, err)
					require.Equal(t, c.URLFor(path), got)
				}
				require.Equal(t, tc.inTable, r.table.has(path))
				if tc.inTable {
					require.Empty(t, r.blobs.calls)
				}
				mustHold(t, c, path, data)
				if tc.mode == SmallFilesOff {
					require.Empty(t, r.table.calls)
				} else {
					mustHold(t, r.client(t, SmallFilesRead), path, data)
				}
			})
		}
	}
}

func TestOtherPathsNeverAskTheTable(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	mustPut(t, c, "consumer-graphs/w/r/graph.json", []byte("{}"))
	mustHold(t, c, "consumer-graphs/w/r/graph.json", []byte("{}"))
	require.NoError(t, c.DeleteBlob(context.Background(), "consumer-graphs/w/r/graph.json"))
	_, err := c.DownloadFromURL(context.Background(), r.url+"/other/results%2Fw%2Fr%2Fa.json")
	require.True(t, hasStatus(err, 404))
	require.Empty(t, r.table.calls)
}

// A path saved again is read as saved last, whichever store each copy went to.
func TestLastSaveWins(t *testing.T) {
	small, big := filled(10, 's'), filled(SmallFileMaxBytes+10, 'b')
	for _, mode := range []string{SmallFilesOn, SmallFilesRead} {
		for _, order := range [][2][]byte{{small, big}, {big, small}, {small, filled(9, 't')}, {big, filled(SmallFileMaxBytes+9, 'c')}} {
			r := newRig(t)
			mustPut(t, r.client(t, SmallFilesOn), runPath+"a.zip", order[0])
			c := r.client(t, mode)
			mustPut(t, c, runPath+"a.zip", order[1])
			mustHold(t, c, runPath+"a.zip", order[1])
		}
	}
	// A file streamed past what a row holds also replaces one.
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	mustPut(t, c, runPath+"a.zip", small)
	_, err := c.UploadStream(context.Background(), runPath+"a.zip", bytes.NewReader(filled(maxRowBytes+1, 'h')), "", nil)
	require.NoError(t, err)
	mustHold(t, c, runPath+"a.zip", filled(maxRowBytes+1, 'h'))
}

func TestSaveFallsBackToBlobs(t *testing.T) {
	for name, before := range map[string]func(context.Context, string, string) error{
		"stalled": nil, "failing": failing(503, "ServerBusy"), "refusing": failing(403, "AuthorizationPermissionMismatch"),
	} {
		t.Run(name, func(t *testing.T) {
			stall, release := stalled()
			defer release()
			if before == nil {
				before = stall
			}
			r := newRig(t)
			c := r.client(t, SmallFilesOn)
			mustPut(t, c, runPath+"a.json", []byte("old"))
			r.table.set(before)
			start := time.Now()
			mustPut(t, c, runPath+"a.json", []byte("new"))
			require.Less(t, time.Since(start), time.Second)
			got, ok := r.blobs.get(runPath + "a.json")
			require.True(t, ok)
			require.Equal(t, "new", string(got))
			mustHold(t, c, runPath+"a.json", []byte("new"))

			// The older row does not come back with the table.
			release()
			r.table.set(nil)
			other := r.client(t, SmallFilesRead)
			require.Eventually(t, func() bool {
				got, err := other.DownloadResult(context.Background(), runPath+"a.json")
				return err == nil && string(got) == "new"
			}, 5*time.Second, 5*time.Millisecond)
			mustHold(t, other, runPath+"a.json", []byte("new"))
		})
	}
}

func TestSaveFallsBackToTheTable(t *testing.T) {
	for name, before := range map[string]func(context.Context, string, string) error{
		"stalled": nil, "failing": failing(500, "InternalError"),
	} {
		t.Run(name, func(t *testing.T) {
			stall, release := stalled()
			defer release()
			if before == nil {
				before = stall
			}
			r := newRig(t)
			c := r.client(t, SmallFilesOn)
			old, data := filled(SmallFileMaxBytes+1, 'o'), filled(maxRowBytes, 'n')
			mustPut(t, c, runPath+"a.zip", old)
			r.blobs.set(before)
			start := time.Now()
			mustPut(t, c, runPath+"a.zip", data)
			require.Less(t, time.Since(start), time.Second)
			require.True(t, r.table.has(runPath+"a.zip"))
			mustHold(t, c, runPath+"a.zip", data)

			// A row cannot hold more.
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_, err := c.UploadResult(ctx, runPath+"b.zip", filled(maxRowBytes+1, 'n'), nil)
			require.Error(t, err)

			release()
			r.blobs.set(nil)
			mustHold(t, r.client(t, SmallFilesRead), runPath+"a.zip", data)
		})
	}
}

func TestSaveFailsOnlyWhenBothStoresDo(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	r.table.set(failing(503, "ServerBusy"))
	r.blobs.set(failing(500, "InternalError"))
	for _, n := range []int{10, SmallFileMaxBytes + 1} {
		_, err := c.UploadResult(context.Background(), runPath+"a.zip", filled(n, 'x'), nil)
		require.True(t, hasStatus(err, 500), "%v", err)
		require.ErrorContains(t, err, "HTTP 503 ServerBusy")
	}
}

func TestCancelledSave(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	stall, release := stalled()
	defer release()
	r.table.set(stall)
	r.blobs.set(stall)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(60*time.Millisecond, cancel)
	_, err := c.UploadResult(ctx, runPath+"a.zip", []byte("x"), nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestReadFallsBackToBlobs(t *testing.T) {
	stall, release := stalled()
	defer release()
	for name, before := range map[string]func(context.Context, string, string) error{
		"stalled": stall, "failing": failing(503, "ServerBusy"),
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			mustPut(t, r.client(t, SmallFilesOff), runPath+"a.zip", []byte("hello"))
			c := r.client(t, SmallFilesRead)
			r.table.set(before)
			start := time.Now()
			mustHold(t, c, runPath+"a.zip", []byte("hello"))
			require.Less(t, time.Since(start), time.Second)
		})
	}
}

// firstGetsHang blocks the first n reads of a row until the caller gives up.
func firstGetsHang(n int) func(context.Context, string, string) error {
	var gets atomic.Int64
	return func(ctx context.Context, op, _ string) error {
		if op == "get" && gets.Add(1) <= int64(n) {
			<-ctx.Done()
			return ctx.Err()
		}
		return ctx.Err()
	}
}

// A file that is only in the table is read although the first requests for it hang.
func TestHangingReadIsAskedAgain(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	mustPut(t, c, runPath+"a", []byte("x"))
	r.table.set(firstGetsHang(2))
	got, err := c.DownloadResult(context.Background(), runPath+"a")
	require.NoError(t, err)
	require.Equal(t, "x", string(got))
	require.Equal(t, 3, r.table.count("get"))

	r.table.set(firstGetsHang(1))
	_, err = c.DownloadResult(context.Background(), runPath+"none")
	require.True(t, hasStatus(err, http.StatusNotFound), "%v", err) // an answer, not a guess
}

func TestAskingAgain(t *testing.T) {
	key, _ := runFileKey(runPath + "a")
	fresh := func(again time.Duration) (*memTable, *steadyTable) {
		m := &memTable{rows: map[rowKey]*fileRow{key: {data: []byte("x"), etag: "1"}}}
		return m, newSteadyTable(m, &pace{least: again})
	}
	ctx := context.Background()

	table, steady := fresh(time.Millisecond)
	table.set(firstGetsHang(maxAsks))
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	_, err := steady.get(short, key)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, maxAsks, table.count("get"))

	// A failure does not end the wait for a request that is still open.
	table, steady = fresh(10 * time.Millisecond)
	var gets atomic.Int64
	table.set(func(context.Context, string, string) error {
		if gets.Add(1) == 1 {
			time.Sleep(25 * time.Millisecond)
			return nil
		}
		return errors.New("refused")
	})
	row, err := steady.get(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "x", string(row.data))

	// Nothing is asked again when the only request has failed: the client under the table has tried
	// again already. A request that was given up is not the failure reported.
	table, steady = fresh(time.Minute)
	table.set(failing(503, "ServerBusy"))
	_, err = steady.get(ctx, key)
	require.True(t, hasStatus(err, 503))
	require.Equal(t, 1, table.count("get"))
	table, steady = fresh(5 * time.Millisecond)
	gets.Store(0)
	table.set(func(ctx context.Context, _, _ string) error {
		if gets.Add(1) == 1 {
			<-ctx.Done()
			time.Sleep(50 * time.Millisecond)
			return ctx.Err()
		}
		time.Sleep(20 * time.Millisecond)
		return &azcore.ResponseError{StatusCode: 503}
	})
	_, err = steady.get(ctx, key)
	require.True(t, hasStatus(err, 503), "%v", err)

	// A row that was replaced is an answer; one removed by the request that hung is gone.
	table, steady = fresh(5 * time.Millisecond)
	require.ErrorIs(t, steady.remove(ctx, key, "2"), errRowChanged)
	require.NoError(t, steady.remove(ctx, key, "1"))
	require.NoError(t, steady.remove(ctx, key, "1"))
	require.Empty(t, table.rows)
}

// Reads of a range that hangs leave room for the others.
func TestHangingReadsAreLimited(t *testing.T) {
	table := &memTable{rows: map[rowKey]*fileRow{}}
	steady := newSteadyTable(table, &pace{least: 5 * time.Millisecond})
	key := func(in string, n int) rowKey { return rowKey{runPartition("w", runIn(in, n)), "hangs"} }
	fine := rowKey{runPartition("w", runIn("4", 0)), "fine"}
	table.rows[fine] = &fileRow{data: []byte("x")}
	var open, most atomic.Int64
	table.set(func(ctx context.Context, _, name string) error {
		if name == fine.row {
			return nil
		}
		n := open.Add(1)
		defer open.Add(-1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := range 3 * maxRangeReads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := steady.get(ctx, key("3", i%4))
			require.Error(t, err)
		}()
	}
	require.Eventually(t, func() bool { return open.Load() == maxRangeReads }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, maxRangeReads, most.Load())
	row, err := steady.get(context.Background(), fine)
	require.NoError(t, err)
	require.NotNil(t, row)
	cancel()
	wg.Wait()
}

// Callers take a 404, or the words, for a file that was never written. Only both stores together can
// say so.
func TestOnlyBothStoresCanSayAFileIsMissing(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesRead)
	ctx, u := context.Background(), c.URLFor(runPath+"a.zip")
	_, err := c.BlobSize(ctx, u)
	require.True(t, hasStatus(err, 404), "%v", err)
	_, err = c.DownloadRange(ctx, u, 0, 5)
	require.True(t, hasStatus(err, 404), "%v", err)

	for _, before := range []func(context.Context, string, string) error{
		failing(503, "ServerBusy"), failing(404, "TableNotFound"), failing(403, "AuthorizationFailure"),
	} {
		r.table.set(before)
		for _, read := range []func() error{
			func() error { _, err := c.BlobSize(ctx, u); return err },
			func() error { _, err := c.DownloadRange(ctx, u, 0, 5); return err },
			func() error { _, err := c.DownloadFromURL(ctx, u); return err },
		} {
			err := read()
			require.Error(t, err)
			require.False(t, hasStatus(err, 404), "%v", err)
			require.NotContains(t, err.Error(), "BlobNotFound")
			require.NotContains(t, strings.ToLower(err.Error()), "not found")
		}
	}

	// A table that is only slow is waited for.
	r.table.set(nil)
	mustPut(t, r.client(t, SmallFilesOn), runPath+"a.zip", []byte("hello"))
	r.table.set(func(context.Context, string, string) error { time.Sleep(120 * time.Millisecond); return nil })
	mustHold(t, c, runPath+"a.zip", []byte("hello"))
}

func TestFilesOfARunShareRequests(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	r.table.bad = "f7"
	var wg sync.WaitGroup
	const files = 250
	for i := range files {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.UploadResult(context.Background(), fmt.Sprintf("%sf%d", runPath, i), []byte(strconv.Itoa(i)), nil)
			require.NoError(t, err)
		}()
	}
	wg.Wait()
	for i := range files {
		require.Equal(t, i != 7, r.table.has(fmt.Sprintf("%sf%d", runPath, i)), i) // the row the table refuses is a blob
		mustHold(t, c, fmt.Sprintf("%sf%d", runPath, i), []byte(strconv.Itoa(i)))
	}
	require.Empty(t, c.small.queue.runs)
	for _, call := range r.table.calls {
		if n, ok := strings.CutPrefix(call, "save "); ok {
			rows, _ := strconv.Atoi(n)
			require.LessOrEqual(t, rows, maxBatchRows)
		}
	}
}

// Saves of one path take effect in the order they were made, whatever batch they are in.
func TestQueueKeepsOrder(t *testing.T) {
	r := newRig(t)
	q := newRowQueue(r.table, &pace{least: time.Minute})
	key, _ := runFileKey(runPath + "a")
	require.Nil(t, q.underWay(key))
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	var ops []*rowOp
	for i := range 7 {
		ctx := context.Background()
		if i == 5 {
			ctx = gone
		}
		ops = append(ops, newSave(ctx, key, []byte{byte(i)}, time.Now()))
		q.add(ops[i])
	}
	<-q.underWay(key)
	for i, op := range ops {
		<-op.done
		require.Equal(t, i == 5, op.err != nil)
	}
	require.Equal(t, []byte{6}, r.table.rows[key].data)
	require.Equal(t, 6, r.table.count("save"))
	require.Zero(t, q.bytes)
	require.Empty(t, q.last)
}

// A save that was given up does not hide an earlier one of its path that is sent only now.
func TestGivenUpSaveHidesNoEarlierOne(t *testing.T) {
	r := newRig(t)
	gate := make(chan struct{})
	r.table.set(onlyFor("save", func(context.Context, string, string) error { <-gate; return nil }))
	q := newRowQueue(r.table, &pace{least: time.Minute})
	add := func(name string, ctx context.Context) *rowOp {
		op := newSave(ctx, mustKey(t, runPath+name), []byte(name), time.Now())
		q.add(op)
		return op
	}
	saves := func(n int) func() bool { return func() bool { return r.table.count("save") == n } }

	busy := add("other", context.Background())
	require.Eventually(t, saves(1), 5*time.Second, time.Millisecond)
	first := add("a", context.Background())
	ctx, giveUp := context.WithCancel(context.Background())
	second := add("a", ctx)
	giveUp()
	gate <- struct{}{} // the run's next request may go
	<-busy.done
	require.Eventually(t, saves(2), 5*time.Second, time.Millisecond)

	for range 20 { // while the first is on its way
		under := q.underWay(first.key)
		require.NotNil(t, under)
		select {
		case <-under:
			t.Fatal("the first save was said to have ended")
		case <-second.done:
			t.Fatal("the second save ended before the first")
		case <-time.After(time.Millisecond):
		}
	}
	close(gate)
	<-first.done
	require.NoError(t, first.err)
	<-second.done
	require.ErrorIs(t, second.err, context.Canceled)
	require.Eventually(t, func() bool { return q.underWay(first.key) == nil }, 5*time.Second, time.Millisecond)
	require.Equal(t, 2, r.table.count("save"))
}

// Saves of a path that overlap, some of them given up, end and land in the order they were made. So one
// that has ended says that no earlier one can still land.
func TestQueueUnderRandomGivingUp(t *testing.T) {
	var mu sync.Mutex
	rnd := rand.New(rand.NewSource(1))
	upTo := func(n int) int {
		mu.Lock()
		defer mu.Unlock()
		return rnd.Intn(n)
	}
	ended := func(op *rowOp) bool {
		select {
		case <-op.done:
			return true
		default:
			return false
		}
	}
	for range 60 {
		r := newRig(t)
		r.table.set(onlyFor("save", func(context.Context, string, string) error {
			time.Sleep(time.Duration(upTo(1500)) * time.Microsecond)
			return nil
		}))
		q := newRowQueue(r.table, &pace{least: time.Minute})
		made := map[rowKey][]*rowOp{}
		check := func() {
			for key, ops := range made {
				settled := len(ops)
				if q.underWay(key) != nil {
					for settled > 0 && !ended(ops[settled-1]) {
						settled--
					}
				}
				for i, op := range ops[:settled] {
					require.True(t, ended(op), "save %d of %d can still land", i, settled)
				}
			}
		}
		number := map[*rowOp]byte{}
		for i := range 60 {
			ctx, giveUp := context.WithCancel(context.Background())
			defer giveUp()
			switch upTo(4) {
			case 0:
				giveUp()
			case 1:
				time.AfterFunc(time.Duration(upTo(1200))*time.Microsecond, giveUp)
			}
			op := newSave(ctx, mustKey(t, runPath+string(rune('a'+upTo(3)))), []byte{byte(i)}, time.Now())
			q.add(op)
			made[op.key], number[op] = append(made[op.key], op), byte(i)
			if upTo(2) == 0 {
				time.Sleep(time.Duration(upTo(300)) * time.Microsecond)
			}
			check()
		}
		for key, ops := range made {
			var want []byte
			for _, op := range ops {
				<-op.done
				if op.err == nil {
					want = []byte{number[op]}
				}
			}
			row, err := r.table.get(context.Background(), key)
			require.NoError(t, err)
			require.Equal(t, want == nil, row == nil)
			if row != nil {
				require.Equal(t, want, row.data)
			}
		}
		check()
		require.Zero(t, q.bytes)
		require.Empty(t, q.last)
	}
}

// What waits behind a request that hangs does not grow without end.
func TestQueueHoldsOnlySoMuch(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	stall, release := stalled()
	defer release()
	r.table.set(onlyFor("save", stall))
	stallBlobs, releaseBlobs := stalled()
	defer releaseBlobs()
	r.blobs.set(stallBlobs)
	held := func() int {
		c.small.queue.mu.Lock()
		defer c.small.queue.mu.Unlock()
		return c.small.queue.bytes
	}
	const files = 600
	var wg sync.WaitGroup
	for i := range files {
		wg.Add(1)
		go func() {
			defer wg.Done()
			mustPut(t, c, fmt.Sprintf("%sf%d", runPath, i), filled(SmallFileMaxBytes, byte(i)))
		}()
	}
	require.Eventually(t, func() bool { return held() > maxQueuedBytes*9/10 }, 20*time.Second, time.Millisecond)
	time.Sleep(100 * time.Millisecond) // the rest are refused
	require.LessOrEqual(t, held(), maxQueuedBytes)

	// What blob storage has is let go before the table answers, except what was sent.
	releaseBlobs()
	wg.Wait()
	require.Eventually(t, func() bool { return held() <= maxBatchBytes }, 5*time.Second, time.Millisecond)
	release()
	c.small.settle()
	require.Zero(t, held())
	for i := range files {
		got, ok := r.blobs.get(fmt.Sprintf("%sf%d", runPath, i))
		require.True(t, ok)
		require.Equal(t, byte(i), got[0])
	}
}

// runIn is the nth run id whose files are in the given key range.
func runIn(keyRangeWanted string, n int) string {
	for i := 0; ; i++ {
		run := fmt.Sprintf("r%d", i)
		if keyRange(runPartition("w", run)) == keyRangeWanted {
			if n--; n < 0 {
				return run
			}
		}
	}
}

// A range that answers nothing sends its files to blob storage, and only its own.
func TestStalledRangeLeavesTheOthersAlone(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	stall, release := stalled()
	defer release()
	r.table.set(onlyFor("save", stall))
	const files = 2 * maxRangeSaves
	for i := range files {
		mustPut(t, c, "results/w/"+runIn("3", i)+"/a", []byte("x"))
	}
	in := c.small.queue.in["3"]
	require.Len(t, in.slots, maxRangeSaves)
	require.True(t, c.small.queue.stalled(in))

	// The next ones do not even wait for the table.
	c.small.quicker(100 * time.Millisecond)
	start := time.Now()
	mustPut(t, c, "results/w/"+runIn("3", files)+"/a", []byte("x"))
	require.Less(t, time.Since(start), 100*time.Millisecond)

	r.table.set(nil) // the requests under way stay stalled
	other := "results/w/" + runIn("4", 0) + "/a"
	mustPut(t, c, other, []byte("x"))
	_, inBlob := r.blobs.get(other)
	require.False(t, inBlob)
	require.True(t, r.table.has(other))
	require.Len(t, in.slots, maxRangeSaves)

	// What blob storage has is not sent when the range answers again, except what was on its way.
	before := r.table.count("save")
	release()
	c.small.settle()
	require.Equal(t, before, r.table.count("save"))
	require.Empty(t, in.slots)
	require.False(t, c.small.queue.stalled(in))
	mustPut(t, c, "results/w/"+runIn("3", files+1)+"/a", []byte("x"))
	require.True(t, r.table.has("results/w/"+runIn("3", files+1)+"/a"))
}

// Only the first saves and reads wait to find out that the table is silent.
func TestSilenceIsLearntOnce(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	mustPut(t, c, "results/w/"+runIn("3", 0)+"/a", []byte("old"))
	stall, release := stalled()
	defer release()
	r.table.set(stall)
	limit := c.small.table.limit()
	took := func(do func()) time.Duration {
		start := time.Now()
		do()
		return time.Since(start)
	}
	path := func(i int) string { return "results/w/" + runIn("3", i) + "/a" }
	require.Greater(t, took(func() { mustPut(t, c, path(0), []byte("new")) }), limit)
	require.Less(t, took(func() { mustPut(t, c, path(1), []byte("x")) }), limit)
	require.Less(t, took(func() { mustHold(t, c, path(0), []byte("new")) }), 2*limit) // three reads

	// The older row is not forgotten.
	release()
	c.small.settle()
	require.False(t, c.small.table.silent(mustKey(t, path(0))))
	mustHold(t, r.client(t, SmallFilesRead), path(0), []byte("new"))
}

// What a stall left unanswered does not make the range silent for a request made later.
func TestSilenceIsForgotten(t *testing.T) {
	r := newRig(t)
	stall, release := stalled()
	defer release()
	r.table.set(stall)
	table, key := newSteadyTable(r.table, &pace{least: 20 * time.Millisecond}), mustKey(t, runPath+"a")
	ask := func() {
		ctx, cancel := context.WithTimeout(context.Background(), table.limit()+10*time.Millisecond)
		defer cancel()
		_, err := table.get(ctx, key)
		require.Error(t, err)
		require.GreaterOrEqual(t, r.table.count("get"), 3)
		require.True(t, table.silent(key))
	}
	ask()
	time.Sleep(table.limit())
	require.False(t, table.silent(key))
	asked := r.table.count("get")
	go func() { _, _ = table.get(context.Background(), key) }()
	require.Eventually(t, func() bool { return r.table.count("get") > asked }, 5*time.Second, 100*time.Microsecond)
	require.False(t, table.silent(key))
}

// While the table answers, saves past the limit wait their turn and share requests.
func TestSavesWaitTheirTurn(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	c.small.quicker(5 * time.Second)
	var open, most atomic.Int64
	r.table.set(onlyFor("save", func(context.Context, string, string) error {
		n := open.Add(1)
		defer open.Add(-1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		time.Sleep(5 * time.Millisecond)
		return nil
	}))
	var wg sync.WaitGroup
	const runs, files = 6 * maxRangeSaves, 5
	for i := range runs {
		run := runIn("3", i)
		for f := range files {
			wg.Add(1)
			go func() {
				defer wg.Done()
				time.Sleep(time.Duration(f) * 2 * time.Millisecond)
				mustPut(t, c, fmt.Sprintf("results/w/%s/f%d", run, f), []byte("x"))
			}()
		}
	}
	wg.Wait()
	require.EqualValues(t, maxRangeSaves, most.Load())
	require.Zero(t, r.blobs.count(http.MethodPut))
	require.Less(t, r.table.count("save"), runs*files*3/4)
}

func TestPace(t *testing.T) {
	now := time.Now()
	p := &pace{least: 250 * time.Millisecond}
	add := func(n int, took time.Duration) {
		for range n {
			p.add(now, took)
		}
	}
	add(paceLeast-1, time.Second)
	require.Equal(t, 250*time.Millisecond, p.patience(), "too few to go by")
	add(1, time.Second)
	require.Equal(t, 2*time.Second, p.patience(), "most are slow")
	add(paceLeast+1, 5*time.Millisecond)
	require.Equal(t, 250*time.Millisecond, p.patience(), "most are quick again")
	add(paceOf, 5*time.Millisecond)
	add(paceOf/3, 8*time.Second)
	require.Equal(t, 250*time.Millisecond, p.patience(), "some hang")
	add(paceOf, 200*time.Millisecond)
	require.Equal(t, 600*time.Millisecond, p.patience())
	now = now.Add(paceFor)
	add(1, 5*time.Millisecond)
	require.Equal(t, 250*time.Millisecond, p.patience(), "old ones do not count")
}

// A request that lost keeps its connection: a hiccup does not turn into a storm of new ones.
func TestGivenUpRequestsMayFinish(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	late, done := linger(ctx)
	cancel()
	require.NoError(t, late.Err())
	select {
	case <-late.Done():
	case <-time.After(5 * lingerFor):
		t.Fatal("it may not go on for good")
	}
	done()
	late, done = linger(context.Background())
	done()
	require.Error(t, late.Err())
}

// onlyFor applies before to one kind of request and lets the others through.
func onlyFor(op string, before func(context.Context, string, string) error) func(context.Context, string, string) error {
	return func(ctx context.Context, o, name string) error {
		if o == op {
			return before(ctx, o, name)
		}
		return ctx.Err()
	}
}

// Once a save is confirmed, every process reads that copy, although the table had an older one and has
// not taken the new one.
func TestConfirmedSaveIsRead(t *testing.T) {
	small, big := []byte("new"), filled(SmallFileMaxBytes+1, 'n')
	path := "results/w/" + runIn("3", 0) + "/a"
	for name, tc := range map[string]struct {
		data   []byte
		before func(context.Context, string, string) error
	}{
		"saves hang":       {small, onlyFor("save", func(ctx context.Context, _, _ string) error { <-ctx.Done(); return ctx.Err() })},
		"saves fail":       {small, onlyFor("save", failing(503, "ServerBusy"))},
		"first read hangs": {big, firstGetsHang(1)},
		"first removal hangs": {big, func() func(context.Context, string, string) error {
			var n atomic.Int64
			return onlyFor("remove", func(ctx context.Context, _, _ string) error {
				if n.Add(1) == 1 {
					<-ctx.Done()
				}
				return ctx.Err()
			})
		}()},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			c, other := r.client(t, SmallFilesOn), r.client(t, SmallFilesRead)
			mustPut(t, c, path, []byte("old"))
			r.table.set(tc.before)
			start := time.Now()
			mustPut(t, c, path, tc.data)
			require.Less(t, time.Since(start), time.Second)
			r.table.set(nil)
			mustHold(t, other, path, tc.data)
			mustHold(t, c, path, tc.data)
		})
	}

	t.Run("range is full", func(t *testing.T) {
		r := newRig(t)
		c, other := r.client(t, SmallFilesOn), r.client(t, SmallFilesRead)
		mustPut(t, c, path, []byte("old"))
		for range maxRangeSaves {
			c.small.queue.in["3"].slots <- struct{}{}
		}
		mustPut(t, c, path, small)
		mustHold(t, other, path, small)
	})

	t.Run("removal fails", func(t *testing.T) {
		r := newRig(t)
		c := r.client(t, SmallFilesOn)
		mustPut(t, c, path, []byte("old"))
		r.table.set(onlyFor("remove", failing(503, "ServerBusy")))
		r.blobs.set(nil)
		_, err := c.UploadResult(context.Background(), path, filled(maxRowBytes+1, 'n'), nil)
		require.ErrorContains(t, err, "older copy") // it would be read
		r.table.set(nil)
		c.small.settle()
		mustHold(t, c, path, filled(maxRowBytes+1, 'n'))
	})
}

// A save waits for an earlier one of the same path that the table still works on.
func TestSaveWaitsForAnEarlierOne(t *testing.T) {
	for _, size := range []int{3, SmallFileMaxBytes + 1, maxRowBytes + 1} {
		r := newRig(t)
		c := r.client(t, SmallFilesOn)
		stall, release := stalled()
		defer release()
		r.table.set(onlyFor("save", stall))
		mustPut(t, c, runPath+"a", []byte("first")) // blob storage has it
		// One that was given up in between does not hide the first.
		gone, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		_, err := c.UploadResult(gone, runPath+"a", []byte("given up"), nil)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		saved := make(chan error, 1)
		go func() {
			_, err := c.UploadStream(context.Background(), runPath+"a", bytes.NewReader(filled(size, '2')), "", nil)
			saved <- err
		}()
		select {
		case <-saved:
			t.Fatal("confirmed while the first copy could still land in the table")
		case <-time.After(150 * time.Millisecond):
		}
		release()
		require.NoError(t, <-saved)
		mustHold(t, r.client(t, SmallFilesRead), runPath+"a", filled(size, '2'))
	}
}

// A row that is no longer needed and was never sent holds up nothing, however long its turn takes.
func TestDroppedRowHoldsUpNothing(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	stall, release := stalled()
	defer release()
	r.table.set(onlyFor("save", stall))
	in := c.small.queue.in["3"]
	for i := range maxRangeSaves {
		mustPut(t, c, "results/w/"+runIn("3", i)+"/a", []byte("x"))
	}
	require.Len(t, in.slots, maxRangeSaves)
	in.moved.Store(time.Now().Add(time.Hour).UnixNano()) // not taken for stalled: the next save queues

	path := "results/w/" + runIn("3", maxRangeSaves) + "/a"
	mustPut(t, c, path, []byte("first"))
	for _, size := range []int{3, SmallFileMaxBytes + 1, maxRowBytes + 1} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := c.UploadResult(ctx, path, filled(size, '2'), nil)
		require.NoError(t, err)
		mustHold(t, r.client(t, SmallFilesRead), path, filled(size, '2'))
		cancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, c.DeleteBlob(ctx, path))
	saves := r.table.count("save")
	release()
	c.small.settle()
	require.Equal(t, saves, r.table.count("save"))
	require.False(t, r.table.has(path))
}

// Saves whose upload ends with the call do not wait for each other, as without a table.
func TestUnfinishedStreamBlocksNothing(t *testing.T) {
	for _, mode := range []string{SmallFilesRead, SmallFilesOn} {
		r := newRig(t)
		c := r.client(t, mode)
		body, feed := io.Pipe()
		first := make(chan error, 1)
		go func() {
			_, err := c.UploadStream(context.Background(), runPath+"a", body, "", nil)
			first <- err
		}()
		_, err := feed.Write(filled(maxRowBytes+1, '1'))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = c.UploadStream(ctx, runPath+"a", bytes.NewReader(filled(maxRowBytes+2, '2')), "", nil)
		require.NoError(t, err)
		mustHold(t, c, runPath+"a", filled(maxRowBytes+2, '2'))
		feed.CloseWithError(errors.New("the source went away"))
		require.Error(t, <-first)
	}
}

// An upload may take as long as its caller lets it.
func TestUploadHasNoTimeLimitOfItsOwn(t *testing.T) {
	for _, mode := range []string{SmallFilesRead, SmallFilesOn} {
		for _, size := range []int{3, SmallFileMaxBytes + 1, maxRowBytes + 1} {
			r := newRig(t)
			c := r.client(t, mode)
			r.table.set(failing(503, "ServerBusy"))
			key, _ := runFileKey(runPath + "a")
			_, err := c.small.saveFile(context.Background(), key, filled(size, 'x'), false, func(ctx context.Context, _ []byte) error {
				_, limited := ctx.Deadline()
				require.False(t, limited)
				return nil
			})
			require.NoError(t, err)
		}
	}
}

func TestSaveTimeNeverGoesBack(t *testing.T) {
	ahead := time.Now().Add(20 * time.Millisecond).UnixNano()
	for last := lastSaved.Load(); last < ahead && !lastSaved.CompareAndSwap(last, ahead); last = lastSaved.Load() {
	}
	for last, i := ahead, 0; i < 1000; i++ {
		now := saveTime().UnixNano()
		require.Greater(t, now, last)
		last = now
	}
}

// The table may stall when a long upload starts and be well again when it ends.
func TestLongUploadLooksAgain(t *testing.T) {
	r := newRig(t)
	c, other := r.client(t, SmallFilesOn), r.client(t, SmallFilesRead)
	c.small.olderRetry = time.Hour
	mustPut(t, c, runPath+"a", []byte("old"))
	stall, release := stalled()
	defer release()
	r.table.set(stall)
	key, _ := runFileKey(runPath + "a")
	data := filled(maxRowBytes+1, 'n')
	upload := func(data []byte) error {
		time.Sleep(8 * c.small.pace.least)
		r.table.set(nil)
		return c.uploadBlob(context.Background(), runPath+"a", data, "", nil)
	}
	require.NoError(t, c.small.saveBlob(context.Background(), key, func() error { return upload(data) }))
	mustHold(t, other, runPath+"a", data)

	// The same for a file that a row can hold, when the request for that row hangs.
	mustPut(t, c, runPath+"a", []byte("old"))
	r.table.set(stall)
	data = filled(SmallFileMaxBytes+1, 'n')
	store, err := c.small.saveFile(context.Background(), key, data, false, func(_ context.Context, data []byte) error { return upload(data) })
	require.NoError(t, err)
	require.Equal(t, storeBlob, store)
	mustHold(t, other, runPath+"a", data)
}

// A blob can be older than the row, so a read that has the blob still gives the table time to answer.
func TestReadPrefersTheRow(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	mustPut(t, r.client(t, SmallFilesOff), runPath+"a", []byte("old"))
	mustPut(t, c, runPath+"a", []byte("new"))
	var gets atomic.Int64
	r.table.set(onlyFor("get", func(ctx context.Context, _, _ string) error {
		if gets.Add(1)%2 == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		time.Sleep(20 * time.Millisecond) // later than the blob
		return nil
	}))
	for range 10 {
		got, err := c.DownloadResult(context.Background(), runPath+"a")
		require.NoError(t, err)
		require.Equal(t, "new", string(got))
	}
}

// A read finds a file that moves from the table to blob storage meanwhile, whether or not there was an
// older blob.
func TestReadFindsAFileThatMoves(t *testing.T) {
	for _, before := range []string{"", "older"} {
		t.Run("blob "+before, func(t *testing.T) { readWhileItMoves(t, before) })
	}
}

func readWhileItMoves(t *testing.T, before string) {
	r := newRig(t)
	if before != "" {
		mustPut(t, r.client(t, SmallFilesOff), runPath+"a", []byte(before))
	}
	c, writer := r.client(t, SmallFilesOn), r.client(t, SmallFilesOn)
	c.small.quicker(200 * time.Millisecond)
	mustPut(t, c, runPath+"a", []byte("row"))
	big := filled(maxRowBytes+1, 'b')
	slow, answer := stalled()
	defer answer()
	r.table.set(onlyFor("get", slow))
	type result struct {
		data []byte
		err  error
	}
	read := make(chan result, 1)
	go func() {
		data, err := c.DownloadResult(context.Background(), runPath+"a")
		read <- result{data, err}
	}()
	require.Eventually(t, func() bool { return r.blobs.count(http.MethodGet) > 0 }, 5*time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // the reader has its answer
	r.table.set(nil)                  // for the writer; the reader's requests are still on their way
	mustPut(t, writer, runPath+"a", big)
	answer()
	got := <-read
	require.NoError(t, got.err)
	require.True(t, bytes.Equal(big, got.data))
	require.Equal(t, 2, r.blobs.count(http.MethodGet))
}

// Older rows that cannot be removed do not hold up those of another key range.
func TestStuckRemovalsHoldUpNothing(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	var stuck []rowKey
	add := func(in string, n int) rowKey {
		key := rowKey{runPartition("w", runIn(in, n)), "stuck"}
		if in != "3" {
			key.row = "fine"
		}
		r.table.mu.Lock()
		r.table.rows[key] = &fileRow{data: []byte("old"), saved: 1, etag: "1"}
		r.table.mu.Unlock()
		return key
	}
	r.table.set(onlyFor("remove", func(ctx context.Context, _, name string) error {
		if name == "stuck" {
			<-ctx.Done()
		}
		return ctx.Err()
	}))
	for i := range 2 * olderAtOnce {
		stuck = append(stuck, add("3", i))
	}
	for _, k := range stuck {
		c.small.dropLater(k, time.Now())
	}
	fine := add("4", 0)
	c.small.dropLater(fine, time.Now())
	gone := func(k rowKey) bool {
		r.table.mu.Lock()
		defer r.table.mu.Unlock()
		return r.table.rows[k] == nil
	}
	require.Eventually(t, func() bool { return gone(fine) }, 2*time.Second, 5*time.Millisecond)
	require.False(t, gone(stuck[0]))
	r.table.set(nil)
	c.small.settle()
	for _, k := range stuck {
		require.True(t, gone(k))
	}
}

// A delete that its caller gave up can land late. It takes only the row it was meant for.
func TestLateDeleteSparesALaterSave(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	mustPut(t, c, runPath+"a", []byte("old"))
	land := make(chan struct{})
	var landed atomic.Int64
	r.table.set(onlyFor("remove", func(context.Context, string, string) error {
		<-land // whether or not anybody still waits
		landed.Add(1)
		return nil
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	require.Error(t, c.DeleteBlob(ctx, runPath+"a"))
	mustPut(t, c, runPath+"a", []byte("new"))
	close(land)
	require.Eventually(t, func() bool { return landed.Load() == int64(r.table.count("remove")) }, 5*time.Second, time.Millisecond)
	require.Positive(t, landed.Load())
	time.Sleep(20 * time.Millisecond)
	mustHold(t, c, runPath+"a", []byte("new"))
}

// A delete that fails leaves the file as it was, not the older copy in the other store.
func TestFailedDeleteKeepsTheFile(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	mustPut(t, r.client(t, SmallFilesOff), runPath+"a", []byte("old"))
	mustPut(t, c, runPath+"a", []byte("new"))
	r.blobs.set(onlyFor(http.MethodDelete, failing(503, "ServerBusy")))
	require.Error(t, c.DeleteBlob(context.Background(), runPath+"a"))
	mustHold(t, c, runPath+"a", []byte("new"))
	r.blobs.set(nil)
	r.table.set(onlyFor("remove", failing(503, "ServerBusy")))
	require.Error(t, c.DeleteBlob(context.Background(), runPath+"a"))
	mustHold(t, c, runPath+"a", []byte("new"))
}

func TestDeleteCoversBothStores(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	ctx, path := context.Background(), runPath+"a.zip"
	mustPut(t, r.client(t, SmallFilesOff), path, []byte("blob"))
	mustPut(t, c, path, []byte("row"))
	require.NoError(t, c.DeleteBlob(ctx, path))
	_, err := c.BlobSize(ctx, c.URLFor(path))
	require.True(t, hasStatus(err, 404))
	require.NoError(t, c.DeleteBlob(ctx, path), "a file that is gone")

	// A save the table still works on does not bring the file back.
	stall, release := stalled()
	r.table.set(stall)
	mustPut(t, c, path, []byte("slow"))
	deleted := make(chan error, 1)
	go func() { deleted <- c.DeleteBlob(ctx, path) }()
	time.Sleep(20 * time.Millisecond)
	release()
	require.NoError(t, <-deleted)
	require.False(t, r.table.has(path))

	r.table.set(failing(503, "ServerBusy"))
	require.ErrorContains(t, c.DeleteBlob(ctx, path), "HTTP 503")
}

// A reader of many ranges looks for its file once, and holds a row it was given.
func TestReadersStayWithOneCopy(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	ctx := context.Background()
	small, big := []byte("0123456789"), filled(200<<10, 'b')
	mustPut(t, c, runPath+"s", small)
	mustPut(t, c, runPath+"b", big)
	for _, tc := range []struct {
		path       string
		data       []byte
		blobReads  int
		tableReads int
	}{{runPath + "s", small, 0, 1}, {runPath + "b", big, 20, 1}} {
		tables, blobs := r.table.count("get"), r.blobs.count("GET")
		rr, err := NewRangeReader(ctx, c, c.URLFor(tc.path), 0, int64(len(tc.data)), 10<<10)
		require.NoError(t, err)
		got, err := io.ReadAll(rr)
		require.NoError(t, err)
		require.NoError(t, rr.Close())
		require.True(t, bytes.Equal(tc.data, got))
		require.Equal(t, tc.tableReads, r.table.count("get")-tables)
		require.Equal(t, tc.blobReads, r.blobs.count("GET")-blobs)

		ra, err := NewBlobReaderAt(ctx, c, c.URLFor(tc.path), int64(len(tc.data)))
		require.NoError(t, err)
		p := make([]byte, 3)
		_, err = ra.WithReadAhead(1).ReadAt(p, 4)
		require.NoError(t, err)
		_, err = ra.ReadAt(p, 7)
		require.NoError(t, err)
		require.Equal(t, tc.data[7:10], p)
		require.Equal(t, 2*tc.tableReads, r.table.count("get")-tables)
	}
}

func TestCut(t *testing.T) {
	file := []byte("0123456789")
	for _, tc := range []struct {
		off, n int64
		want   string
		bad    bool
	}{{0, 0, "0123456789", false}, {4, 0, "456789", false}, {4, 3, "456", false}, {8, 9, "89", false}, {8, 1 << 62, "89", false}, {10, 0, "", true}, {10, 1, "", true}} {
		got, err := cut(file, tc.off, tc.n)
		require.Equal(t, tc.bad, err != nil)
		require.Equal(t, tc.want, string(got))
	}
	got, err := cut(nil, 0, 0)
	require.NoError(t, err)
	require.Empty(t, got)
	_, err = cut(nil, 0, 1)
	require.Error(t, err)
}

func TestSmallFilesAreNotCopiedByTheService(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	_, err := c.CopyFromURL(context.Background(), runPath+"a", "https://x.example/a", "", 10, 0, nil)
	require.ErrorIs(t, err, ErrCopyNotStarted)
	require.Empty(t, r.blobs.calls)

	mustPut(t, c, runPath+"a", []byte("old"))
	_, err = c.CopyFromURL(context.Background(), runPath+"a", "https://x.example/a", "", SmallFileMaxBytes+1, 0, nil)
	require.NoError(t, err)
	require.False(t, r.table.has(runPath+"a"))
}

// Several processes save the same paths while both stores stall and fail at random. Whatever a save
// confirmed can always be read, and once both stores are well again the last save is what is read.
func TestStoresAgreeUnderStallsAndFailures(t *testing.T) {
	for seed := range int64(30) {
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			trouble := func(share float64, salt int64) func(context.Context, string, string) error {
				var mu sync.Mutex
				rnd := rand.New(rand.NewSource(seed*100 + salt))
				return func(ctx context.Context, _, _ string) error {
					mu.Lock()
					p, d := rnd.Float64(), time.Duration(rnd.Intn(80))*time.Millisecond
					mu.Unlock()
					switch {
					case p < share/2:
						return &azcore.ResponseError{StatusCode: 503, ErrorCode: "ServerBusy"}
					case p < share:
						select {
						case <-time.After(d):
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				}
			}
			clients := []*AzureBlobClient{r.client(t, SmallFilesOn), r.client(t, SmallFilesOn), r.client(t, SmallFilesOn)}
			for _, c := range clients {
				c.small.quicker(10 * time.Millisecond)
			}
			r.table.set(trouble(0.5, 1))
			r.blobs.set(trouble(0.3, 2))

			const paths = 6
			last := make([][]byte, paths)
			var wg sync.WaitGroup
			for p := range paths {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rnd := rand.New(rand.NewSource(seed*1000 + int64(p)))
					path := fmt.Sprintf("%sf%d", runPath, p)
					for i := range 12 {
						size := []int{20, 3000, SmallFileMaxBytes + 1, SmallFileMaxBytes + 5000}[rnd.Intn(4)]
						data := append(fmt.Appendf(nil, "%d/%d ", p, i), filled(size, 'x')...)
						// One process saves a path several times before the step moves to another.
						_, err := clients[(i/4)%len(clients)].UploadResult(context.Background(), path, data, nil)
						if err == nil {
							last[p] = data
						} else {
							last[p] = nil // either copy may be there now
						}
						if last[p] == nil {
							continue
						}
						got, err := clients[rnd.Intn(len(clients))].DownloadFromURL(context.Background(), clients[0].URLFor(path))
						if err != nil && hasStatus(err, 404) {
							t.Errorf("%s: a confirmed file is missing: %v", path, err)
						}
						if err == nil && !bytes.HasPrefix(got, fmt.Appendf(nil, "%d/", p)) {
							t.Errorf("%s: another file's content", path)
						}
						if i%4 == 3 {
							clients[(i/4)%len(clients)].small.settle() // a step is redelivered long after a store's stall
						}
					}
				}()
			}
			wg.Wait()
			r.table.set(nil)
			r.blobs.set(nil)
			for p, want := range last {
				if want == nil {
					continue
				}
				path := fmt.Sprintf("%sf%d", runPath, p)
				var got []byte
				for end := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
					got, _ = clients[0].DownloadFromURL(context.Background(), clients[0].URLFor(path))
					if bytes.Equal(got, want) {
						break
					}
					if time.Now().After(end) {
						t.Errorf("%s: got %.8q, want %.8q", path, got, want)
						break
					}
				}
			}
		})
	}
}

// As long as the table answers one of two requests, what is confirmed is what everybody reads next:
// after saves that hang, fail or are cancelled, and after deletes.
func TestReadersSeeWhatIsConfirmed(t *testing.T) {
	for seed := range int64(24) {
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			var mu sync.Mutex
			rnd := rand.New(rand.NewSource(seed))
			intn := func(n int) int {
				mu.Lock()
				defer mu.Unlock()
				return rnd.Intn(n)
			}
			ms := func(n int) time.Duration { return time.Duration(intn(n)) * time.Millisecond }
			var hung atomic.Bool // the last read or removal of a row was one that hangs
			trouble := func(ctx context.Context, op, _ string) error {
				d := time.Duration(0)
				switch op {
				case "get", "remove":
					if intn(4) == 0 && hung.CompareAndSwap(false, true) {
						<-ctx.Done()
						return ctx.Err()
					}
					hung.Store(false)
					d = ms(10)
				case http.MethodGet:
					d = ms(10)
				default:
					if intn(5) == 0 {
						return &azcore.ResponseError{StatusCode: 503, ErrorCode: "ServerBusy"}
					}
					if intn(3) == 0 {
						d = ms(200)
					}
				}
				select {
				case <-time.After(d):
				case <-ctx.Done():
				}
				return ctx.Err()
			}
			r.table.set(trouble)
			r.blobs.set(trouble)
			clients := []*AzureBlobClient{r.client(t, SmallFilesOn), r.client(t, SmallFilesOn), r.client(t, SmallFilesRead)}
			for _, c := range clients {
				c.small.quicker(60 * time.Millisecond)
				c.small.olderRetry = time.Hour // so that a row nobody could look for stays in the list
			}
			path, confirmed := runPath+"a", 0
			for i := range 40 {
				if i%8 == 0 {
					for _, c := range clients {
						c.small.settle() // a step moves to another process long after a stall
					}
				}
				writer := clients[(i/8)%len(clients)]
				var want []byte
				var err error
				if intn(6) == 0 {
					err = writer.DeleteBlob(context.Background(), path)
				} else {
					size := []int{20, 3000, SmallFileMaxBytes + 1, maxRowBytes + 1}[intn(4)]
					want = append(fmt.Appendf(nil, "%d ", i), filled(size, 'x')...)
					ctx, cancel := context.WithCancel(context.Background())
					if intn(5) == 0 {
						time.AfterFunc(ms(100), cancel)
					}
					_, err = writer.UploadResult(ctx, path, want, nil)
					cancel()
				}
				if err != nil {
					continue // either copy may be there now
				}
				writer.small.olderMu.Lock()
				unsure := len(writer.small.older)
				writer.small.olderMu.Unlock()
				require.Zero(t, unsure, "the table did not answer in time")
				confirmed++
				for n, c := range clients {
					got, err := c.DownloadFromURL(context.Background(), c.URLFor(path))
					if want == nil {
						require.True(t, hasStatus(err, http.StatusNotFound), "step %d, reader %d: %d bytes, %v", i, n, len(got), err)
						continue
					}
					require.NoError(t, err, "step %d, reader %d", i, n)
					require.True(t, bytes.Equal(want, got), "step %d, reader %d: got %.8q", i, n, got)
				}
			}
			require.Greater(t, confirmed, 15)
		})
	}
}

func TestSmallFilesListsAndDeletes(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesOn)
	ctx := context.Background()
	want := map[string]int{}
	for _, wf := range []string{"abc", "abc-d", "abcd", "ABC", "b"} {
		for run := range 40 {
			for f := range 1 + run%3 {
				mustPut(t, c, fmt.Sprintf("results/%s/r%02d/n/f %d", wf, run, f), filled(f, 'x'))
				want[wf]++
			}
		}
	}
	files := &SmallFiles{table: r.table}
	workflows, err := files.Workflows(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"ABC", "abc", "abc-d", "abcd", "b"}, workflows)
	for _, wf := range workflows {
		var ids []string
		total := 0
		require.NoError(t, files.WalkRuns(ctx, wf, func(run SmallFileRun) error {
			require.Equal(t, wf, run.WorkflowID)
			require.False(t, run.Newest.IsZero())
			ids = append(ids, run.RunID)
			total += int(run.Files)
			return nil
		}))
		require.Len(t, ids, 40)
		require.True(t, slices.IsSorted(ids))
		require.Equal(t, want[wf], total)
	}
	stop := errors.New("stop")
	require.ErrorIs(t, files.WalkRuns(ctx, "abc", func(SmallFileRun) error { return stop }), stop)

	list, err := files.RunFiles(ctx, "abc", "r02")
	require.NoError(t, err)
	require.Len(t, list, 3)
	require.Equal(t, "results/abc/r02/n/f 0", list[0].Path)
	require.EqualValues(t, 2, list[2].Size)
	data, modified, found, err := files.Get(ctx, list[2].Path)
	require.NoError(t, err)
	require.True(t, found)
	require.False(t, modified.IsZero())
	require.Equal(t, "xx", string(data))
	_, _, found, err = files.Get(ctx, "results/abc/r02/none")
	require.NoError(t, err)
	require.False(t, found)

	for i := range 230 {
		mustPut(t, c, fmt.Sprintf("results/big/r/f%d", i), []byte("x"))
	}
	n, size, err := files.DeleteRun(ctx, "big", "r")
	require.NoError(t, err)
	require.EqualValues(t, 230, n)
	require.EqualValues(t, 230, size)
	n, _, err = files.DeleteRun(ctx, "big", "r")
	require.NoError(t, err)
	require.Zero(t, n)

	r.table.set(failing(503, "ServerBusy"))
	_, err = files.Workflows(ctx)
	require.True(t, hasStatus(err, 503))
	require.True(t, hasStatus(files.WalkRuns(ctx, "abc", func(SmallFileRun) error { return nil }), 503))
	_, _, err = files.DeleteRun(ctx, "abc", "r01")
	require.True(t, hasStatus(err, 503))
}

func TestAccountSmallFilesSetting(t *testing.T) {
	const azurite = "AccountName=dev;AccountKey=a2V5;BlobEndpoint=http://127.0.0.1:10000/dev"
	for _, tc := range []struct {
		mode, conn string
		table      string
		bad        string
	}{
		{"", azurite, "", ""}, {"off", azurite, "", ""}, {"ON ", azurite + ";TableEndpoint=http://127.0.0.1:10002/dev/", "http://127.0.0.1:10002/dev", ""},
		{"read", "AccountName=dev;AccountKey=a2V5", "https://dev.table.core.windows.net", ""},
		{"on", azurite, "", "TableEndpoint"}, {"yes", azurite, "", `"yes"`},
	} {
		a, err := OpenAccount(AccountConfig{ConnectionString: tc.conn, SmallFiles: tc.mode})
		if tc.bad != "" {
			require.ErrorContains(t, err, tc.bad)
			continue
		}
		require.NoError(t, err, tc.mode)
		require.Equal(t, tc.table, a.tableURL)
		c, err := a.Container("elysium", zap.NewNop())
		require.NoError(t, err)
		again, err := a.Container("elysium", zap.NewNop())
		require.NoError(t, err)
		files, err := a.SmallFiles("elysium", nil)
		require.NoError(t, err)
		require.Equal(t, tc.table == "", c.small == nil)
		require.Equal(t, tc.table == "", files == nil)
		require.Same(t, c.small, again.small)
	}
	a, err := OpenAccountWithCredential(testAccountURL, &fakeCredential{})
	require.NoError(t, err)
	a, err = a.withSmallFiles(SmallFilesOn, "")
	require.NoError(t, err)
	require.Equal(t, "https://runs.table.core.windows.net", a.tableURL)
	c, err := a.Container("elysium", zap.NewNop())
	require.NoError(t, err)
	require.False(t, c.small.table.rowTable.(*azureTable).create)
	require.Equal(t, "runfileselysium", tableName("elysium"))
	require.Equal(t, "runfilesaspnetsa1", tableName("asp-net.SA1"))
}

func TestRunFileURL(t *testing.T) {
	r := newRig(t)
	c := r.client(t, SmallFilesRead)
	want, ok := c.runFile(runPath + "a b/c.zip")
	require.True(t, ok)
	for _, u := range []string{c.URLFor(runPath + "a b/c.zip"), r.url + "/runs/" + runPath + "a%20b/c.zip", c.URLFor(runPath+"a b/c.zip") + "?sig=x"} {
		got, ok := c.runFileURL(u)
		require.True(t, ok, u)
		require.Equal(t, want, got)
	}
	for _, u := range []string{r.url + "/other/" + runPath + "a", "https://x.example/runs/" + runPath + "a", r.url + "/runs/" + runPath + "%zz", r.url + "/runs/", ""} {
		_, ok := c.runFileURL(u)
		require.False(t, ok, u)
	}
}

// A request that gives up its place does not let the next one pass the one before it.
func TestBlobTurnsKeepTheirOrder(t *testing.T) {
	s := newSmallFiles(&memTable{}, SmallFilesOn, nil)
	key := rowKey{"p", "r"}
	_, endFirst := s.blobTurn(key)
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	waitSecond, endSecond := s.blobTurn(key)
	require.ErrorIs(t, waitSecond(gone), context.Canceled)
	endSecond()
	time.Sleep(10 * time.Millisecond)

	waitThird, endThird := s.blobTurn(key)
	third := make(chan error, 1)
	go func() { third <- waitThird(context.Background()) }()
	select {
	case <-third:
		t.Fatal("the third request passed the first")
	case <-time.After(30 * time.Millisecond):
	}
	endFirst()
	require.NoError(t, <-third)
	endThird()
	require.Empty(t, s.turns)
}
