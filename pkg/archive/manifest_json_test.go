package archive

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
)

// The manifest's own encoding must be encoding/json's, and reading it must give what encoding/json
// reads, without needing it.
func TestManifestJSONMatchesEncodingJSON(t *testing.T) {
	each := paths.Path{Steps: []paths.Step{{Field: "rows"}, {Each: true}, {Field: "id"}}}
	for _, m := range []ManifestV2{
		{},
		{Version: 2, SegmentID: "s", PlanHash: "h", Entries: []PortEntry{}},
		{Version: 2, SegmentID: `<é"\`, PlanHash: "\u2028\n", Entries: []PortEntry{
			{Name: "p/n/a", NodeID: "n", Port: paths.Fields("a"), Size: 12, Kind: KindValue},
			{Name: "p/n/_", NodeID: "n", Port: paths.Root(), Size: 0, Kind: KindRecords},
			{Name: "p/n/rows//id", NodeID: "n", Port: each, Size: 1 << 40, Kind: KindFile},
			{Name: "k/n/0123", NodeID: "n", Port: paths.Root(), Key: "n-/rows[0]/name", Size: 3, Kind: KindValue},
		}},
	} {
		want, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		got := appendManifest(nil, &m)
		if !bytes.Equal(got, want) {
			t.Errorf("got  %s\nwant %s", got, want)
		}
		back, ok := readManifest(got)
		if !ok || !reflect.DeepEqual(back, m) {
			t.Errorf("read back %#v (%v), want %#v", back, ok, m)
		}
	}
}

func FuzzParseManifest(f *testing.F) {
	for _, s := range []string{
		`{"version":2,"segmentId":"s","planHash":"h","entries":[{"name":"p/n/a","nodeId":"n","port":{"steps":[{"f":"a"},{"e":true}]},"key":"k","size":1,"kind":"value"}]}`,
		`{"version":2,"segmentId":"s","planHash":"h","entries":null}`, `{"version":2,"segmentId":"s","planHash":"h","entries":[]}`, `{"Version":2.0}`, `null`,
		`{"version":2,"segmentId":"","planHash":"","entries":[{"name":"","nodeId":"","port":{"steps":[]},"size":-0,"kind":""}]}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		got, ok := readManifest(body)
		if !ok {
			return
		}
		var want ManifestV2
		if err := json.Unmarshal(body, &want); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: got %#v, want %#v (%v)", body, got, want, err)
		}
	})
}
