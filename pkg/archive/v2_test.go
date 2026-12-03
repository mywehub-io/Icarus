package archive

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/fileref"
	"github.com/wehubfusion/Icarus/pkg/filestore"
	"github.com/wehubfusion/Icarus/pkg/filestore/memfs"
)

const (
	testWF  = "wf1"
	testRun = "run1"
)

type portIn struct {
	node, port, kind, value string
}

// buildV2 writes ports, already in name order, through the stream writer into a memfs backend and
// returns the archive bytes.
func buildV2(t *testing.T, ports []portIn) []byte {
	t.Helper()
	b := memfs.New()
	store, err := filestore.New(b, testWF, testRun)
	if err != nil {
		t.Fatal(err)
	}
	path := fileref.RunPrefix(testWF, testRun) + "seg.zip"
	w, err := NewStreamWriter(context.Background(), store, path, ManifestV2{SegmentID: "seg", PlanHash: "ph"})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range ports {
		port := paths.Root()
		if p.port != "" {
			port = paths.Fields(p.port)
		}
		if err := w.AddPort(p.node, port, p.kind, strings.NewReader(p.value)); err != nil {
			t.Fatal(err)
		}
	}
	ref, _, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	data := b.Blobs[path]
	if ref.Size != int64(len(data)) {
		t.Fatalf("FileRef size %d, blob %d bytes", ref.Size, len(data))
	}
	return data
}

func openV(t *testing.T, data []byte) *Reader {
	t.Helper()
	r, err := NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// A v1 archive still reads byte for byte after the reader learnt v2.
func TestV1StillReadsByteForByte(t *testing.T) {
	doc := []byte(`{"n-/a":1,"n-/b":[1,2],"n-/c":{"d":7.50}}`)
	data, _, err := Build(doc)
	if err != nil {
		t.Fatal(err)
	}
	r := openV(t, data)
	if r.Version() != FormatVersion {
		t.Fatalf("version %d", r.Version())
	}
	got, err := r.Document()
	if err != nil {
		t.Fatal(err)
	}
	var want, have map[string]json.RawMessage
	_ = json.Unmarshal(doc, &want)
	_ = json.Unmarshal(got, &have)
	for k, v := range want {
		if string(have[k]) != string(v) {
			t.Fatalf("%s: %s, want %s", k, have[k], v)
		}
	}
	if len(have) != len(want) {
		t.Fatalf("keys %d, want %d", len(have), len(want))
	}
	if _, ok := r.ManifestV2(); ok {
		t.Fatal("a v1 archive reported a v2 manifest")
	}
	if _, err := r.Port("n", paths.Fields("a")); err == nil {
		t.Fatal("Port on a v1 archive did not fail")
	}
}

func TestV2PortsVerbatimAndSorted(t *testing.T) {
	data := buildV2(t, []portIn{
		{"A", "", KindValue, `{"x":1}`},
		{"A", "items", KindValue, `[{"v":9007199254740993},{"v":7.50}]`},
		{"A", "total", KindValue, `7.50`},
		{"B", "file", KindFile, `{"path":"results/wf1/run1/f.csv","size":3}`},
	})
	r := openV(t, data)
	if r.Version() != FormatVersionPorts {
		t.Fatalf("version %d", r.Version())
	}
	m, ok := r.ManifestV2()
	if !ok || m.SegmentID != "seg" || m.PlanHash != "ph" || len(m.Entries) != 4 {
		t.Fatalf("manifest %+v", m)
	}
	wantNames := []string{"p/A/_", "p/A/items", "p/A/total", "p/B/file"}
	for i, e := range m.Entries {
		if e.Name != wantNames[i] {
			t.Fatalf("entry %d %q, want %q", i, e.Name, wantNames[i])
		}
	}
	if m.Entries[3].Kind != KindFile {
		t.Fatalf("kind %q", m.Entries[3].Kind)
	}
	got, err := r.Port("A", paths.Fields("total"))
	if err != nil || string(got) != `7.50` {
		t.Fatalf("Port total %s %v", got, err)
	}
	got, err = r.Port("A", paths.Root())
	if err != nil || string(got) != `{"x":1}` {
		t.Fatalf("Port root %s %v", got, err)
	}
	got, err = r.Port("A", paths.Fields("items"))
	if err != nil || string(got) != `[{"v":9007199254740993},{"v":7.50}]` {
		t.Fatalf("Port items %s %v", got, err)
	}
	if _, err := r.Port("A", paths.Fields("absent")); err == nil {
		t.Fatal("absent port did not fail")
	}

	off, n, err := r.PortRange("A", paths.Fields("total"))
	if err != nil || n != 4 || string(data[off:off+n]) != "7.50" {
		t.Fatalf("PortRange %d %d %v", off, n, err)
	}
}

// Flat on v2 serves the flat keys a port stands for, and keeps numbers as written (P1).
func TestV2FlatKeepsNumbers(t *testing.T) {
	data := buildV2(t, []portIn{
		{"N", "big", KindValue, `9007199254740993`},
		{"N", "price", KindValue, `7.50`},
	})
	r := openV(t, data)
	names := r.Names()
	if len(names) != 2 || names[0] != "N-/big" || names[1] != "N-/price" {
		t.Fatalf("names %v", names)
	}
	flat, err := r.FlatAll()
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"N-/big": "9007199254740993", "N-/price": "7.50"} {
		b, err := json.Marshal(flat[k])
		if err != nil || string(b) != want {
			t.Fatalf("%s: %s %v, want %s", k, b, err, want)
		}
	}
	if r.IsArray("N-/big") {
		t.Fatal("v2 IsArray must be conservative")
	}
	if sz, ok := r.Size("N-/price"); !ok || sz != 4 {
		t.Fatalf("size %d %v", sz, ok)
	}
}

func TestManifestVersion3Refused(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	if err := writeEntry(zw, ManifestName, []byte(`{"version":3}`)); err != nil {
		t.Fatal(err)
	}
	_ = zw.Close()
	_, err := NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err == nil || !strings.Contains(err.Error(), "manifest version 3 is newer than supported version 2") {
		t.Fatalf("err %v", err)
	}
}

// A manifest that names an entry the directory lacks is refused rather than read as empty.
func TestV2ManifestNamingMissingEntryRefused(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	m := ManifestV2{Version: 2, Entries: []PortEntry{{Name: "p/A/x", NodeID: "A", Port: paths.Fields("x"), Kind: KindValue}}}
	body, _ := json.Marshal(m)
	if err := writeEntry(zw, ManifestName, body); err != nil {
		t.Fatal(err)
	}
	_ = zw.Close()
	if _, err := NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len())); err == nil {
		t.Fatal("missing entry accepted")
	}
}

func TestPortEntryName(t *testing.T) {
	for _, c := range []struct {
		node string
		port paths.Path
		want string
		bad  bool
	}{
		{"A", paths.Root(), "p/A/_", false},
		{"A", paths.Fields("x"), "p/A/x", false},
		{"A", paths.Fields("a", "b"), "p/A/a/b", false},
		{"A", paths.Fields("a/b"), "", true},
		{"A/B", paths.Fields("x"), "", true},
		{"", paths.Fields("x"), "", true},
	} {
		got, err := PortEntryName(c.node, c.port)
		if c.bad != (err != nil) || got != c.want {
			t.Fatalf("%s %v: %q %v", c.node, c.port, got, err)
		}
	}
}
