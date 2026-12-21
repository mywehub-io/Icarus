package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"go.uber.org/zap"
)

// benchClient is an AzureBlobClient against an in-process server that discards uploads and serves
// any range of blob.
func benchClient(tb testing.TB, blob []byte) *AzureBlobClient {
	tb.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusCreated)
			return
		}
		from, to := 0, len(blob)-1
		if rng := r.Header.Get("x-ms-range"); rng != "" {
			a, b, _ := strings.Cut(strings.TrimPrefix(rng, "bytes="), "-")
			from, _ = strconv.Atoi(a)
			if b != "" {
				to, _ = strconv.Atoi(b)
			}
		}
		w.Header().Set("Content-Length", strconv.Itoa(to-from+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(blob[from : to+1])
	}))
	tb.Cleanup(srv.Close)
	c, err := NewAzureBlobClient("AccountName=acct;AccountKey="+base64.StdEncoding.EncodeToString([]byte("synthetic"))+
		";BlobEndpoint="+srv.URL, "results", zap.NewNop())
	if err != nil {
		tb.Fatal(err)
	}
	return c
}

func BenchmarkUploadStream(b *testing.B) {
	for _, size := range []int{2 << 10, 40 << 10, 200 << 10, 3 << 20} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			c, data := benchClient(b, nil), make([]byte, size)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				pr, pw := io.Pipe()
				go func() { _, _ = pw.Write(data); _ = pw.Close() }()
				if _, err := c.UploadStream(context.Background(), "results/w/r/n.output.json", pr, "application/json", nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDownloadRange(b *testing.B) {
	blob := bytes.Repeat([]byte("x"), 8<<20)
	for _, size := range []int64{2 << 10, 64 << 10, 8 << 20} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			c := benchClient(b, blob)
			url := c.URLFor("results/w/r/n.zip")
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if got, err := c.DownloadRange(context.Background(), url, 0, size); err != nil || int64(len(got)) != size {
					b.Fatal(len(got), err)
				}
			}
		})
	}
}

func BenchmarkBlobClientForURL(b *testing.B) {
	c := benchClient(b, nil)
	url := c.URLFor("results/w/r/n.zip")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := c.blobClientForURL(url); err != nil {
			b.Fatal(err)
		}
	}
}
