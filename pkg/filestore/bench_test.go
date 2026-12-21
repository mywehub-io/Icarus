package filestore_test

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/fileref"
	"github.com/wehubfusion/Icarus/pkg/filestore"
)

// benchBackend discards uploads and serves zeroes.
type benchBackend struct{ zero []byte }

func (benchBackend) UploadStream(_ context.Context, p string, body io.Reader, _ string, _ map[string]string) (string, error) {
	_, err := io.Copy(io.Discard, body)
	return p, err
}
func (b benchBackend) DownloadRange(_ context.Context, _ string, _, n int64) ([]byte, error) {
	return b.zero[:n], nil
}
func (benchBackend) URLFor(p string) string                   { return "mem://" + p }
func (benchBackend) DeleteBlob(context.Context, string) error { return nil }

// A node's file, written in the records writer's 256 KiB pieces and uploaded in the background.
func BenchmarkWriteBehind(b *testing.B) {
	for _, size := range []int{4 << 10, 4 << 20} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			run, err := filestore.New(benchBackend{}, "w", "r")
			if err != nil {
				b.Fatal(err)
			}
			data := make([]byte, min(size, 256<<10))
			ctx := context.Background()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				s := filestore.NewWriteBehind(run, filestore.WriteBehindOptions{})
				w, err := s.Create(ctx, "results/w/r/n/data.ndjson", fileref.ContentTypeNDJSON, "data.ndjson")
				if err != nil {
					b.Fatal(err)
				}
				for n := 0; n < size; n += len(data) {
					if _, err := w.Write(data); err != nil {
						b.Fatal(err)
					}
				}
				if _, err := w.Close(); err != nil {
					b.Fatal(err)
				}
				if err := s.Drain(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkOpen(b *testing.B) {
	run, err := filestore.New(benchBackend{zero: make([]byte, 8<<20)}, "w", "r")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r, err := run.Open(context.Background(), fileref.FileRef{Path: "results/w/r/n/data.ndjson", Size: 64 << 10})
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r)
		_ = r.Close()
	}
}
