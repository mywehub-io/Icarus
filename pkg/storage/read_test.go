package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/iotest"
)

func TestReadBodyIsReadAll(t *testing.T) {
	data := bytes.Repeat([]byte("abc"), 1000)
	boom := errors.New("boom")
	ptr := func(n int64) *int64 { return &n }
	readers := map[string]func() io.Reader{
		"plain":   func() io.Reader { return bytes.NewReader(data) },
		"one":     func() io.Reader { return iotest.OneByteReader(bytes.NewReader(data)) },
		"dataEOF": func() io.Reader { return iotest.DataErrReader(bytes.NewReader(data)) },
		"empty":   func() io.Reader { return bytes.NewReader(nil) },
		"error":   func() io.Reader { return io.MultiReader(bytes.NewReader(data), iotest.ErrReader(boom)) },
		"short":   func() io.Reader { return io.MultiReader(bytes.NewReader(data), iotest.ErrReader(io.ErrUnexpectedEOF)) },
	}
	// A stated length that is right, wrong either way, or absent.
	for name, open := range readers {
		for _, n := range []*int64{nil, ptr(-1), ptr(0), ptr(1), ptr(int64(len(data))), ptr(99999)} {
			want, wantErr := io.ReadAll(open())
			got, err := readBody(open(), n)
			if !bytes.Equal(got, want) || !errors.Is(err, wantErr) || (got == nil) != (want == nil) {
				t.Fatalf("%s: %d bytes, %v; want %d, %v", name, len(got), err, len(want), wantErr)
			}
		}
	}
}

// A URL of the client's own container reuses its pipeline; every other URL keeps its own client.
// Both address exactly the URL given.
func TestBlobClientForURLKeepsTheURL(t *testing.T) {
	c := benchClient(t, []byte("hello world"))
	base := c.serviceURL + "/results/"
	for _, tc := range []struct {
		url string
		own bool
	}{
		{c.URLFor("results/w/r/a b&c+d%é/n.zip"), true},
		{base + "a%2Fb.zip", true},
		{base + "a/b.zip?sv=1&sig=x", false},
		{base + "a/b.zip", false},
		{base + "a/../b.zip", false},
		{base + "a//b.zip", false},
		{base + "a b.zip", false},
		{base + "%zz", false},
		{base, false},
		{c.serviceURL + "/other/a.zip", false},
		{"https://elsewhere.example/results/a.zip", false},
	} {
		own := c.ownBlobClient(tc.url)
		if own != nil && own.URL() != tc.url {
			t.Errorf("%s: client is for %s", tc.url, own.URL())
		}
		if (own != nil) != tc.own {
			t.Errorf("%s: own client %v, want %v", tc.url, own != nil, tc.own)
		}
	}
	got, err := c.DownloadRange(context.Background(), c.URLFor("a b.zip"), 6, 5)
	if err != nil || string(got) != "world" {
		t.Fatalf("%q %v", got, err)
	}
}
