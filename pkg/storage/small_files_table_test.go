package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/data/aztables"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// innerAnswer is the service's answer to a batch: 202, with what happened in the body.
func innerAnswer(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "multipart/mixed; boundary=batchresponse_1")
	w.WriteHeader(http.StatusAccepted)
	body := ""
	if code != "" {
		body = `{"odata.error":{"code":"` + code + `","message":{"lang":"en-US","value":"0:Said."}}}`
	}
	fmt.Fprint(w, strings.ReplaceAll(fmt.Sprintf(`--batchresponse_1
Content-Type: multipart/mixed; boundary=changesetresponse_1

--changesetresponse_1
Content-Type: application/http
Content-Transfer-Encoding: binary

HTTP/1.1 %d %s
X-Content-Type-Options: nosniff
Content-Type: application/json;odata=minimalmetadata;streaming=true;charset=utf-8

%s
--changesetresponse_1--
--batchresponse_1--
`, status, http.StatusText(status), body), "\n", "\r\n"))
}

func tableOn(t *testing.T, h http.HandlerFunc) *azureTable {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	client, err := aztables.NewClientWithNoCredential(srv.URL+"/runfiles", tableClientOptions(true))
	require.NoError(t, err)
	return &azureTable{client: client}
}

// A batch the service was too busy for is tried again; one it refuses is not, and says why.
func TestBatchFailuresAreSeen(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
		tries  int64
	}{{500, "InternalError", 4}, {503, "ServerBusy", 4}, {400, "InvalidInput", 1}, {413, "RequestBodyTooLarge", 1}} {
		t.Run(tc.code, func(t *testing.T) {
			t.Parallel()
			var tries atomic.Int64
			table := tableOn(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				tries.Add(1)
				innerAnswer(w, tc.status, tc.code)
			})
			rows := [][]byte{encodeRow(rowKey{"0_w_r", "a"}, nil, time.Now()), encodeRow(rowKey{"0_w_r", "b"}, nil, time.Now())}
			err := table.save(context.Background(), rows)
			require.True(t, hasStatus(err, tc.status), "%v", err)
			require.Equal(t, fmt.Sprintf("HTTP %d %s", tc.status, tc.code), errorCode(err))
			require.Equal(t, tc.status < 500, refused(err))
			require.Equal(t, tc.tries, tries.Load())
		})
	}
}

func TestBatchSucceedsOnAnotherTry(t *testing.T) {
	var tries atomic.Int64
	var bodies sync.Map
	table := tableOn(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		n := tries.Add(1)
		bodies.Store(n, string(b))
		if n == 1 {
			innerAnswer(w, 503, "ServerBusy")
			return
		}
		innerAnswer(w, 204, "")
	})
	rows := [][]byte{encodeRow(rowKey{"0_w_r", "a"}, []byte("x"), time.Now()), encodeRow(rowKey{"0_w_r", "b"}, nil, time.Now())}
	require.NoError(t, table.save(context.Background(), rows))
	first, _ := bodies.Load(int64(1))
	second, _ := bodies.Load(int64(2))
	require.Equal(t, first, second)
	require.EqualValues(t, 2, tries.Load())
}

// Without a table an Entra client's reads fail: the table is infrastructure's to create. With a key
// there are simply no small files yet.
func TestMissingTable(t *testing.T) {
	table := tableOn(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("x-ms-error-code", "TableNotFound")
		w.WriteHeader(http.StatusNotFound)
	})
	_, err := table.get(context.Background(), rowKey{"p", "r"})
	require.True(t, hasCode(err, aztables.TableNotFound))
	table.create = true
	row, err := table.get(context.Background(), rowKey{"p", "r"})
	require.NoError(t, err)
	require.Nil(t, row)
}

// Against a real service, or Azurite with tables:
//
//	ICARUS_TEST_STORAGE='AccountName=...;AccountKey=...;BlobEndpoint=...;TableEndpoint=...' go test ./pkg/storage
//
// It makes a container and a table and deletes them.
func TestSmallFilesOnAService(t *testing.T) {
	conn := os.Getenv("ICARUS_TEST_STORAGE")
	if conn == "" {
		t.Skip("ICARUS_TEST_STORAGE is not set")
	}
	ctx, container := context.Background(), fmt.Sprintf("small-files-%d", time.Now().UnixNano())
	open := func(mode string) (*Account, *AzureBlobClient) {
		a, err := OpenAccount(AccountConfig{ConnectionString: conn, SmallFiles: mode})
		require.NoError(t, err)
		c, err := a.Container(container, zap.NewNop())
		require.NoError(t, err)
		return a, c
	}
	account, on := open(SmallFilesOn)
	_, read := open(SmallFilesRead)
	_, off := open(SmallFilesOff)
	defer func() {
		_, err := on.small.table.rowTable.(*azureTable).client.Delete(ctx, nil)
		require.NoError(t, err)
		sdk, err := account.Client()
		require.NoError(t, err)
		_, _ = sdk.DeleteContainer(ctx, container, nil)
	}()

	_, err := read.BlobSize(ctx, read.URLFor(runPath+"a"))
	require.True(t, hasStatus(err, 404), "%v", err)

	// Every size and an awkward name, saved together.
	files := map[string][]byte{runPath + "f/0-A b'ü~|#?%.txt": []byte("odd")}
	for i, n := range []int{0, 1, 240, 12000, SmallFileMaxBytes - 1, SmallFileMaxBytes, SmallFileMaxBytes + 1, 2 << 20} {
		files[fmt.Sprintf("%sn%d/payload.bin", runPath, i)] = filled(n, byte('a'+i))
	}
	for i := range 120 {
		files[fmt.Sprintf("%s_items/n/item-%d.json", runPath, i)] = fmt.Appendf(nil, `{"i":%d}`, i)
	}
	var wg sync.WaitGroup
	for path, data := range files {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := on.UploadStream(ctx, path, bytes.NewReader(data), "", nil)
			require.NoError(t, err)
		}()
	}
	wg.Wait()
	for path, data := range files {
		mustHold(t, read, path, data)
		_, err := off.BlobSize(ctx, off.URLFor(path))
		require.Equal(t, len(data) <= SmallFileMaxBytes, hasStatus(err, 404), "%s: %v", path, err)
	}

	// The largest row, which stands in for a blob.
	key, _ := runFileKey(runPath + "stand-in.zip")
	big := filled(maxRowBytes, 'z')
	op := newSave(ctx, key, big, time.Now())
	on.small.queue.add(op)
	<-op.done
	require.NoError(t, op.err)
	mustHold(t, read, runPath+"stand-in.zip", big)
	// A blob saved later replaces it.
	mustPut(t, on, runPath+"stand-in.zip", filled(maxRowBytes+1, 'y'))
	mustHold(t, read, runPath+"stand-in.zip", filled(maxRowBytes+1, 'y'))

	row, err := on.small.table.get(ctx, mustKey(t, runPath+"n2/payload.bin"))
	require.NoError(t, err)
	require.ErrorIs(t, on.small.table.remove(ctx, mustKey(t, runPath+"n2/payload.bin"), row.etag[:len(row.etag)-2]+`1"`), errRowChanged)

	small, err := account.SmallFiles(container, zap.NewNop())
	require.NoError(t, err)
	for i := range 40 {
		mustPut(t, on, fmt.Sprintf("results/wf-2/run-%02d/a", i), []byte("xy"))
	}
	workflows, err := small.Workflows(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"wf-1", "wf-2"}, workflows)
	var runs []string
	require.NoError(t, small.WalkRuns(ctx, "wf-2", func(r SmallFileRun) error {
		require.EqualValues(t, 1, r.Files)
		require.EqualValues(t, 2, r.Bytes)
		require.WithinDuration(t, time.Now(), r.Newest, 5*time.Minute)
		runs = append(runs, r.RunID)
		return nil
	}))
	require.Len(t, runs, 40)
	require.IsIncreasing(t, runs)
	listed, err := small.RunFiles(ctx, "wf-1", "run-1")
	require.NoError(t, err)
	require.Len(t, listed, len(files)-2)
	for _, f := range listed {
		require.EqualValues(t, len(files[f.Path]), f.Size, f.Path)
	}

	require.NoError(t, on.DeleteBlob(ctx, runPath+"n1/payload.bin"))
	_, err = read.BlobSize(ctx, read.URLFor(runPath+"n1/payload.bin"))
	require.True(t, hasStatus(err, 404))
	n, _, err := small.DeleteRun(ctx, "wf-1", "run-1")
	require.NoError(t, err)
	require.EqualValues(t, len(files)-3, n)
	listed, err = small.RunFiles(ctx, "wf-1", "run-1")
	require.NoError(t, err)
	require.Empty(t, listed)
}

func mustKey(t *testing.T, path string) rowKey {
	key, ok := runFileKey(path)
	require.True(t, ok)
	return key
}
