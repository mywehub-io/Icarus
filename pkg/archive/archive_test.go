package archive

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
)

// writeEntry appends one STORED entry, for tests that hand-build an archive.
func writeEntry(zw *zip.Writer, name string, body []byte) error {
	w, err := zw.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
	if err != nil {
		return err
	}
	_, err = w.Write(body)
	return err
}

func open(t *testing.T, raw []byte) *Reader {
	t.Helper()
	r, err := NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	return r
}

// The load-bearing property of the format: a flat document survives a build/read round trip with
// the same key set and the same value bytes, whatever shape its keys have, so nothing downstream of
// the resolver can tell what the container is.
func TestBuildFlatRoundTripPreservesTheDocument(t *testing.T) {
	doc := []byte(`{
		"abc-/name": "david",
		"abc-/rows": [1,2,3],
		"abc-/meta/count": 3,
		"abc-/data//name": "nested",
		"abc-/auth[0]": {"id":1},
		"abc-/auth[10]/sub[2]": "deep",
		"abc-/": "whole value",
		"abc-/trailing/": 1,
		"abc-/$weird": 2,
		"abc-/empty": null,
		"abc-/flag": false,
		"abc-/unicode": "wehub éè 🚀"
	}`)
	raw, stats, err := BuildFlat(doc)
	if err != nil {
		t.Fatalf("BuildFlat: %v", err)
	}
	if stats.EntryCount != 12 {
		t.Fatalf("entries %d, want 12", stats.EntryCount)
	}
	got, err := open(t, raw).Document()
	if err != nil {
		t.Fatalf("Document: %v", err)
	}
	var want, have map[string]interface{}
	if err := json.Unmarshal(doc, &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(got, &have); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, have) {
		t.Fatalf("round trip changed the document\nwant %v\n got %v", want, have)
	}
}

// Every key that names a port is written as that port; every other key as a key entry carrying the
// key verbatim. The manifest says which.
func TestBuildFlatPortsAndKeyEntries(t *testing.T) {
	doc := []byte(`{"n-/a":1,"n-/b/c":2,"n-/rows[0]/x":3,"n-/":4,"n-/d//e":5,"n-/f/":6}`)
	raw, _, err := BuildFlat(doc)
	if err != nil {
		t.Fatal(err)
	}
	m := open(t, raw).ManifestV2()
	if m.Version != FormatVersionPorts {
		t.Fatalf("version %d", m.Version)
	}
	ports, keys := map[string]bool{}, map[string]bool{}
	for _, e := range m.Entries {
		if e.Key != "" {
			if !strings.HasPrefix(e.Name, KeyEntryPrefix+"n/") {
				t.Fatalf("key entry name %q", e.Name)
			}
			keys[e.Key] = true
			continue
		}
		ports[e.Name] = true
	}
	if !reflect.DeepEqual(ports, map[string]bool{"p/n/a": true, "p/n/b/c": true}) {
		t.Fatalf("ports %v", ports)
	}
	if !reflect.DeepEqual(keys, map[string]bool{"n-/rows[0]/x": true, "n-/": true, "n-/d//e": true, "n-/f/": true}) {
		t.Fatalf("keys %v", keys)
	}
}

// Deterministic output is what lets a differential harness assert byte-identity at all.
func TestBuildFlatIsDeterministic(t *testing.T) {
	doc := []byte(`{"n-/a":1,"n-/b":[1],"n-/c":"x","n-/d":{"k":1},"n-/e":null,"n-/f[0]":1,"n-/":2}`)
	first, _, err := BuildFlat(doc)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		again, _, err := BuildFlat(doc)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, again) {
			t.Fatalf("iteration %d produced different bytes for identical input", i)
		}
	}
}

// Values are stored verbatim, so a point lookup returns exactly the bytes the document carried.
func TestGetReturnsStoredBytesVerbatim(t *testing.T) {
	raw, _, err := BuildFlat([]byte(`{"n-/v":{"b":2,"a":1.50,"z":[1,2]},"n-/w[3]":{"b":2,"a":1.50}}`))
	if err != nil {
		t.Fatal(err)
	}
	r := open(t, raw)
	for key, want := range map[string]string{"n-/v": `{"b":2,"a":1.50,"z":[1,2]}`, "n-/w[3]": `{"b":2,"a":1.50}`} {
		got, err := r.Get(key)
		if err != nil {
			t.Fatalf("Get %s: %v", key, err)
		}
		if string(got) != want {
			t.Fatalf("Get %s returned %s, want %s", key, got, want)
		}
	}
}

// A key that names no node is still held verbatim, as archive v1 held any key.
func TestBuildFlatKeepsAKeyWithNoNode(t *testing.T) {
	raw, _, err := BuildFlat([]byte(`{"anything":"goes","a/b-/x[0]":1,"_wehub/manifest.json":"spoofed","n-/a":2}`))
	if err != nil {
		t.Fatal(err)
	}
	r := open(t, raw)
	if got := r.Names(); !reflect.DeepEqual(got, []string{"_wehub/manifest.json", "a/b-/x[0]", "anything", "n-/a"}) {
		t.Fatalf("names %v", got)
	}
	if v, _ := r.Get("_wehub/manifest.json"); string(v) != `"spoofed"` {
		t.Fatalf("spoofed key %s", v)
	}
	if _, err := KeyEntryName("", "n-/a"); err == nil {
		t.Fatal("a key of node n accepted with no node id")
	}
}

func TestIsArchiveDetectsFormat(t *testing.T) {
	raw, _, err := BuildFlat([]byte(`{"n-/v":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if !IsArchive(raw) {
		t.Error("an archive was not detected as one")
	}
	for _, notArchive := range [][]byte{
		[]byte(`{"n-/v":1}`), []byte(""), []byte("PK"), []byte("PKxx"), nil,
	} {
		if IsArchive(notArchive) {
			t.Errorf("%q was wrongly detected as an archive", notArchive)
		}
	}
}

func TestBuildFlatHandlesAnEmptyDocument(t *testing.T) {
	for _, doc := range []string{"", "  ", "{}"} {
		raw, _, err := BuildFlat([]byte(doc))
		if err != nil {
			t.Fatalf("BuildFlat(%q): %v", doc, err)
		}
		if n := len(open(t, raw).Names()); n != 0 {
			t.Fatalf("empty document produced %d entries", n)
		}
	}
}

// A name that is absent is skipped rather than erroring: a mapping naming a key the producer never
// wrote is routine.
func TestFlatSkipsAbsentKeysRatherThanFailing(t *testing.T) {
	raw, _, err := BuildFlat([]byte(`{"n-/a":1,"n-/b":"two"}`))
	if err != nil {
		t.Fatal(err)
	}
	flat, err := open(t, raw).Flat([]string{"n-/a", "n-/missing", ManifestName})
	if err != nil {
		t.Fatalf("Flat: %v", err)
	}
	if len(flat) != 1 || flat["n-/a"] != float64(1) {
		t.Fatalf("Flat = %v, want just n-/a", flat)
	}
}

// An archive v1, with its v1 manifest or with none, is refused with ErrV1, never read.
func TestV1ArchiveRefused(t *testing.T) {
	for name, manifest := range map[string]string{"v1 manifest": `{"version":1}`, "no manifest": ""} {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		if manifest != "" {
			if err := writeEntry(zw, ManifestName, []byte(manifest)); err != nil {
				t.Fatal(err)
			}
		}
		if err := writeEntry(zw, "n-/a", []byte("1")); err != nil {
			t.Fatal(err)
		}
		_ = zw.Close()
		_, err := NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if !errors.Is(err, ErrV1) {
			t.Fatalf("%s: err %v, want ErrV1", name, err)
		}
	}
}

func TestReaderRejectsAFutureFormatVersion(t *testing.T) {
	raw, _, err := BuildFlat([]byte(`{"n-/v":1}`))
	if err != nil {
		t.Fatal(err)
	}
	bumped := bytes.Replace(raw,
		[]byte(fmt.Sprintf(`"version":%d`, FormatVersionPorts)),
		[]byte(fmt.Sprintf(`"version":%d`, FormatVersionPorts+1)), 1)
	if bytes.Equal(bumped, raw) {
		t.Fatal("manifest version string not found in the archive bytes")
	}
	if _, err := NewReader(bytes.NewReader(bumped), int64(len(bumped))); err == nil {
		t.Fatal("expected a reader to refuse a manifest newer than it understands")
	}
}

// A key entry whose name does not match its key, or a flat key held twice, is refused.
func TestKeyEntryManifestChecked(t *testing.T) {
	good, _ := KeyEntryName("n", "n-/a[0]")
	for name, entries := range map[string][]PortEntry{
		"wrong name": {{Name: "k/n/0000", NodeID: "n", Key: "n-/a[0]", Kind: KindValue}},
		"other node": {{Name: good, NodeID: "m", Key: "n-/a[0]", Kind: KindValue}},
		"twice": {
			{Name: "p/n/a", NodeID: "n", Port: paths.Fields("a"), Kind: KindValue},
			{Name: mustKeyName("n", "n-/a"), NodeID: "n", Key: "n-/a", Kind: KindValue},
		},
	} {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		for _, e := range entries {
			_ = writeEntry(zw, e.Name, []byte("1"))
		}
		body, _ := json.Marshal(ManifestV2{Version: 2, Entries: entries})
		_ = writeEntry(zw, ManifestName, body)
		_ = zw.Close()
		if _, err := NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len())); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
}

func TestFlatKeyPort(t *testing.T) {
	for _, c := range []struct {
		key, node, port string
		ok              bool
	}{
		{"n-/a", "n", "/a", true},
		{"n-/a/b", "n", "/a/b", true},
		{"a-b-c-/x", "a-b-c", "/x", true},
		{"n-/", "", "", false},
		{"n-/a[0]", "", "", false},
		{"n-/a//b", "", "", false},
		{"n-/a/", "", "", false},
		{"n-/$x", "", "", false},
		{"n-/$item", "", "", false},
		{"nokey", "", "", false},
	} {
		node, port, ok := FlatKeyPort(c.key)
		if ok != c.ok {
			t.Fatalf("%s: ok %v", c.key, ok)
		}
		if !ok {
			continue
		}
		text, _ := port.Format()
		if node != c.node || text != c.port {
			t.Fatalf("%s: %s %s", c.key, node, text)
		}
	}
}

func mustKeyName(node, key string) string {
	n, err := KeyEntryName(node, key)
	if err != nil {
		panic(err)
	}
	return n
}
