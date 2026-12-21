package filestore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wehubfusion/Icarus/pkg/fileref"
	"github.com/wehubfusion/Icarus/pkg/filestore"
	"github.com/wehubfusion/Icarus/pkg/filestore/memfs"
)

const wbWF, wbRun = "wf", "run"

// gated is a memfs backend whose uploads wait for open, and can fail.
type gated struct {
	*memfs.Backend
	open chan struct{} // closed to let uploads through; nil means never wait
	fail error
	mu   sync.Mutex
	puts int
}

func newGated(wait bool) *gated {
	g := &gated{Backend: memfs.New()}
	if wait {
		g.open = make(chan struct{})
	}
	return g
}

func (g *gated) UploadStream(ctx context.Context, path string, body io.Reader, ct string, md map[string]string) (string, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return "", err
	}
	if g.open != nil {
		select {
		case <-g.open:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if g.fail != nil {
		return "", g.fail
	}
	g.mu.Lock()
	g.puts++
	g.mu.Unlock()
	return g.Backend.UploadStream(ctx, path, bytes.NewReader(data), ct, md)
}

func (g *gated) has(path string) bool {
	_, err := g.Backend.DownloadRange(context.Background(), g.URLFor(path), 0, 0)
	return err == nil
}

func wbPath(name string) string { return fileref.RunPrefix(wbWF, wbRun) + name }

func newWB(t *testing.T, be filestore.Backend, opts filestore.WriteBehindOptions) *filestore.WriteBehind {
	t.Helper()
	inner, err := filestore.New(be, wbWF, wbRun)
	if err != nil {
		t.Fatal(err)
	}
	return filestore.NewWriteBehind(inner, opts)
}

func write(t *testing.T, s filestore.Store, name, body string) fileref.FileRef {
	t.Helper()
	w, err := s.Create(context.Background(), wbPath(name), "text/plain", name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(w, body); err != nil {
		t.Fatal(err)
	}
	ref, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func read(t *testing.T, s filestore.Store, ref fileref.FileRef) string {
	t.Helper()
	rc, err := s.Open(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	b, _ := io.ReadAll(rc)
	return string(b)
}

func TestWriteBehindReadsYourWritesBeforeTheUploadLands(t *testing.T) {
	be := newGated(true)
	wb := newWB(t, be, filestore.WriteBehindOptions{})
	ref := write(t, wb, "a.txt", "hello")
	if ref.Size != 5 || ref.Path != wbPath("a.txt") {
		t.Fatalf("ref %+v", ref)
	}
	if be.has(ref.Path) {
		t.Fatal("blob present before the upload was let through")
	}
	if got := read(t, wb, ref); got != "hello" {
		t.Fatalf("read %q", got)
	}
	if wb.PendingBytes() != 5 {
		t.Fatalf("pending %d", wb.PendingBytes())
	}
	landed := wb.Landed(ref.Path)
	select {
	case err := <-landed:
		t.Fatalf("Landed fired before the backend committed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(be.open)
	if err := <-landed; err != nil {
		t.Fatal(err)
	}
	if !be.has(ref.Path) {
		t.Fatal("Landed fired, blob absent")
	}
	if err := wb.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if wb.PendingBytes() != 0 {
		t.Fatalf("pending %d after drain", wb.PendingBytes())
	}
	// After landing the file is read from storage.
	if got := read(t, wb, ref); got != "hello" {
		t.Fatalf("read after landing %q", got)
	}
}

func TestWriteBehindDrainReturnsTheFirstUploadError(t *testing.T) {
	be := newGated(false)
	be.fail = errors.New("storage refused")
	wb := newWB(t, be, filestore.WriteBehindOptions{})
	ref := write(t, wb, "a.txt", "x")
	if err := wb.Drain(context.Background()); err == nil || !strings.Contains(err.Error(), "storage refused") {
		t.Fatalf("drain %v", err)
	}
	if err := <-wb.Landed(ref.Path); err == nil {
		t.Fatal("Landed reported success for a failed upload")
	}
}

func TestWriteBehindDrainHonoursItsContext(t *testing.T) {
	be := newGated(true)
	wb := newWB(t, be, filestore.WriteBehindOptions{})
	write(t, wb, "a.txt", "x")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := wb.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain %v", err)
	}
	close(be.open)
	if err := wb.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A file above MaxFileBytes streams: its Close waits for the upload, as without write-behind.
func TestWriteBehindStreamsAFileAboveTheFileBound(t *testing.T) {
	be := newGated(false)
	wb := newWB(t, be, filestore.WriteBehindOptions{MaxFileBytes: 8})
	ref := write(t, wb, "big.txt", "0123456789")
	if !be.has(ref.Path) {
		t.Fatal("a streamed file was not committed by its Close")
	}
	if ref.Size != 10 || wb.PendingBytes() != 0 {
		t.Fatalf("ref %+v pending %d", ref, wb.PendingBytes())
	}
	if err := <-wb.Landed(ref.Path); err != nil {
		t.Fatal(err)
	}
	small := write(t, wb, "small.txt", "0123")
	if err := wb.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !be.has(small.Path) {
		t.Fatal("small file not uploaded")
	}
}

// Once the store holds MaxUnitBytes the next file streams, while earlier ones are still in memory.
func TestWriteBehindStreamsPastTheSegmentBound(t *testing.T) {
	be := newGated(true)
	wb := newWB(t, be, filestore.WriteBehindOptions{MaxFileBytes: 100, MaxUnitBytes: 10})
	first := write(t, wb, "a.txt", "01234567") // 8 bytes held
	done := make(chan fileref.FileRef)
	go func() { done <- write(t, wb, "b.txt", "0123") }() // 12 > 10: streams, so it waits for the gate
	select {
	case <-done:
		t.Fatal("the file past the segment bound did not stream")
	case <-time.After(50 * time.Millisecond):
	}
	close(be.open)
	second := <-done
	if err := wb.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !be.has(first.Path) || !be.has(second.Path) {
		t.Fatal("files missing after drain")
	}
}

func TestWriteBehindAbort(t *testing.T) {
	t.Run("before close", func(t *testing.T) {
		be := newGated(false)
		wb := newWB(t, be, filestore.WriteBehindOptions{})
		w, _ := wb.Create(context.Background(), wbPath("a.txt"), "", "")
		_, _ = io.WriteString(w, "x")
		if err := w.Abort(); err != nil {
			t.Fatal(err)
		}
		_ = wb.Drain(context.Background())
		if be.has(wbPath("a.txt")) || be.puts != 0 {
			t.Fatal("an aborted file was uploaded")
		}
	})
	t.Run("before upload", func(t *testing.T) {
		be := newGated(true)
		wb := newWB(t, be, filestore.WriteBehindOptions{Concurrency: 1})
		// Hold the single upload slot with another file so a.txt's upload has not started.
		write(t, wb, "hold.txt", "h")
		w, _ := wb.Create(context.Background(), wbPath("a.txt"), "", "")
		_, _ = io.WriteString(w, "x")
		if _, err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := w.Abort(); err != nil {
			t.Fatal(err)
		}
		close(be.open)
		if err := wb.Drain(context.Background()); err != nil {
			t.Fatal(err)
		}
		if be.has(wbPath("a.txt")) {
			t.Fatal("blob present for a file aborted before its upload")
		}
	})
	t.Run("after upload", func(t *testing.T) {
		be := newGated(false)
		wb := newWB(t, be, filestore.WriteBehindOptions{})
		w, _ := wb.Create(context.Background(), wbPath("a.txt"), "", "")
		_, _ = io.WriteString(w, "x")
		if _, err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := wb.Drain(context.Background()); err != nil {
			t.Fatal(err)
		}
		if !be.has(wbPath("a.txt")) {
			t.Fatal("not uploaded")
		}
		if err := w.Abort(); err != nil {
			t.Fatal(err)
		}
		if be.has(wbPath("a.txt")) {
			t.Fatal("blob not deleted by an abort after the upload")
		}
	})
}

func TestWriteBehindRefusesAPathOutsideTheRun(t *testing.T) {
	wb := newWB(t, newGated(false), filestore.WriteBehindOptions{})
	if _, err := wb.Create(context.Background(), "results/other/run/a.txt", "", ""); !errors.Is(err, filestore.ErrNotInRun) {
		t.Fatalf("err %v", err)
	}
	if err := <-wb.Landed("results/other/run/a.txt"); !errors.Is(err, filestore.ErrNotWritten) {
		t.Fatalf("Landed %v", err)
	}
}

func TestWriteBehindConcurrentWriters(t *testing.T) {
	be := newGated(false)
	var mu sync.Mutex
	uploads := 0
	wb := newWB(t, be, filestore.WriteBehindOptions{
		MaxFileBytes: 64, MaxUnitBytes: 512, Concurrency: 3,
		OnUpload: func(string, int64, time.Duration, error) { mu.Lock(); uploads++; mu.Unlock() },
	})
	var wg sync.WaitGroup
	refs := make([]fileref.FileRef, 40)
	for i := range refs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := strings.Repeat(fmt.Sprint(i%10), 10+i*3) // some above 64 bytes: those stream
			refs[i] = write(t, wb, fmt.Sprintf("f%02d.txt", i), body)
			if got := read(t, wb, refs[i]); got != body {
				t.Errorf("file %d read %q", i, got)
			}
		}(i)
	}
	wg.Wait()
	if err := wb.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, r := range refs {
		if !be.has(r.Path) {
			t.Fatalf("%s missing", r.Path)
		}
	}
	if wb.PendingBytes() != 0 {
		t.Fatalf("pending %d", wb.PendingBytes())
	}
}

// A file buffered in many writes of any size reads back as the bytes written, from memory, from disk
// and from storage.
func TestWriteBehindKeepsBytesAcrossWrites(t *testing.T) {
	ctx := context.Background()
	for _, sizes := range [][]int{{}, {0}, {10}, {0, 10, 0}, {1, 1, 1, 5000, 3}, {4096, 4096, 1}, {100000, 7, 300000, 256 << 10, 256 << 10, 1}} {
		backend := memfs.New()
		run, err := filestore.New(backend, "w", "r")
		if err != nil {
			t.Fatal(err)
		}
		s := filestore.NewWriteBehind(run, filestore.WriteBehindOptions{})
		w, err := s.Create(ctx, "results/w/r/n/a.bin", "", "a.bin")
		if err != nil {
			t.Fatal(err)
		}
		var want []byte
		for i, n := range sizes {
			p := bytes.Repeat([]byte{byte('a' + i)}, n)
			want = append(want, p...)
			if got, err := w.Write(p); got != n || err != nil {
				t.Fatal(got, err)
			}
			for j := range p {
				p[j] = '!' // the writer keeps its own copy
			}
		}
		ref, err := w.Close()
		if err != nil || ref.Size != int64(len(want)) {
			t.Fatalf("%v: %+v %v", sizes, ref, err)
		}
		read := func() {
			t.Helper()
			rc, err := s.Open(ctx, ref)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(rc)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%v: read %d bytes, %v; want %d", sizes, len(got), err, len(want))
			}
			path, err := s.OpenToDisk(ctx, ref, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%v: disk has %d bytes, %v; want %d", sizes, len(got), err, len(want))
			}
		}
		read()
		if err := s.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(backend.Blobs[ref.Path], want) || s.PendingBytes() != 0 {
			t.Fatalf("%v: stored %d bytes, %d pending", sizes, len(backend.Blobs[ref.Path]), s.PendingBytes())
		}
		read()
	}
}
