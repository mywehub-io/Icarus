package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/fileref"
	"github.com/wehubfusion/Icarus/pkg/filestore"
)

func TestStreamWriterRoundTripAndDeterministic(t *testing.T) {
	ports := []portIn{
		{"A", "a", KindValue, `"one"`},
		{"A", "b", KindValue, `[1,2,3]`},
		{"B", "c", KindRecords, `{"path":"results/wf1/run1/r.ndjson","size":10}`},
	}
	first := buildV2(t, ports)
	second := buildV2(t, ports)
	if !bytes.Equal(first, second) {
		t.Fatal("the same ports gave different bytes")
	}
	r := openV(t, first)
	got, err := r.Port("A", paths.Fields("b"))
	if err != nil || string(got) != "[1,2,3]" {
		t.Fatalf("%s %v", got, err)
	}
}

func TestStreamWriterRefusesOutOfOrder(t *testing.T) {
	store, _ := filestore.New(newDiscard(), testWF, testRun)
	w, err := NewStreamWriter(context.Background(), store, fileref.RunPrefix(testWF, testRun)+"x.zip", ManifestV2{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	if err := w.AddPort("B", paths.Fields("x"), KindValue, strings.NewReader("1")); err != nil {
		t.Fatal(err)
	}
	if err := w.AddPort("A", paths.Fields("x"), KindValue, strings.NewReader("1")); err == nil {
		t.Fatal("out of order entry accepted")
	}
	if err := w.AddPort("B", paths.Fields("x"), KindValue, strings.NewReader("1")); err == nil {
		t.Fatal("duplicate entry accepted")
	}
	if err := w.AddPort("C", paths.Fields("x"), "blob", strings.NewReader("1")); err == nil {
		t.Fatal("unknown kind accepted")
	}
}

func TestStreamWriterUploadErrorFailsClose(t *testing.T) {
	be := newDiscard()
	be.fail = errors.New("upload refused")
	store, _ := filestore.New(be, testWF, testRun)
	w, err := NewStreamWriter(context.Background(), store, fileref.RunPrefix(testWF, testRun)+"x.zip", ManifestV2{})
	if err != nil {
		t.Fatal(err)
	}
	// The failing upload closes the pipe, so a write may fail first; either way nothing commits.
	addErr := w.AddPort("A", paths.Fields("x"), KindValue, strings.NewReader("1"))
	_, _, closeErr := w.Close()
	if addErr == nil && closeErr == nil {
		t.Fatal("an upload error did not fail the writer")
	}
}

func TestStreamWriterOutsideRunRefused(t *testing.T) {
	store, _ := filestore.New(newDiscard(), testWF, testRun)
	if _, err := NewStreamWriter(context.Background(), store, "results/other/run/x.zip", ManifestV2{}); !errors.Is(err, filestore.ErrNotInRun) {
		t.Fatalf("err %v", err)
	}
}

// A 64 MiB port streams through with heap growth under 8 MiB: the writer holds a copy buffer,
// not the archive.
func TestStreamWriterBoundedMemory(t *testing.T) {
	const size = 64 << 20
	be := newDiscard()
	store, _ := filestore.New(be, testWF, testRun)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	w, err := NewStreamWriter(context.Background(), store, fileref.RunPrefix(testWF, testRun)+"big.zip", ManifestV2{})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AddPort("A", paths.Fields("big"), KindValue, &jsonString{left: size}); err != nil {
		t.Fatal(err)
	}
	ref, stats, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}

	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.TotalAlloc - before.TotalAlloc)
	if growth > 8<<20 {
		t.Fatalf("allocated %d bytes for a %d byte port", growth, size)
	}
	if ref.Size <= size || stats.EntryCount != 1 || be.bytes != ref.Size {
		t.Fatalf("ref %+v stats %+v uploaded %d", ref, stats, be.bytes)
	}
}

// jsonString is a JSON string value of `left` bytes, quotes included, generated as it is read.
type jsonString struct {
	left int64
	pos  int64
}

func (j *jsonString) Read(p []byte) (int, error) {
	if j.left == 0 {
		return 0, io.EOF
	}
	n := int64(len(p))
	if n > j.left {
		n = j.left
	}
	for i := int64(0); i < n; i++ {
		switch {
		case j.pos == 0, j.left-i == 1:
			p[i] = '"'
		default:
			p[i] = 'a'
		}
		j.pos++
	}
	j.left -= n
	return int(n), nil
}

// discard is a filestore.Backend that hashes and counts what it is sent, keeping nothing.
type discard struct {
	mu    sync.Mutex
	bytes int64
	sum   hash.Hash
	fail  error
}

func newDiscard() *discard { return &discard{sum: sha256.New()} }

func (d *discard) UploadStream(_ context.Context, path string, body io.Reader, _ string, _ map[string]string) (string, error) {
	if d.fail != nil {
		return "", d.fail
	}
	n, err := io.Copy(d.sum, body)
	d.mu.Lock()
	d.bytes += n
	d.mu.Unlock()
	return "mem://" + path, err
}
func (d *discard) DownloadRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, errors.New("discard holds nothing")
}
func (d *discard) URLFor(p string) string                   { return "mem://" + p }
func (d *discard) DeleteBlob(context.Context, string) error { return nil }
