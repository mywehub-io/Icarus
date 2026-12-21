package archive_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/archive"
	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/fileref"
	"github.com/wehubfusion/Icarus/pkg/filestore"
)

// benchDocs are flat output documents of the sizes a segment writes.
func benchDocs(tb testing.TB) map[string][]byte {
	small := map[string]interface{}{"node-1-/payload": "ok", "node-1-/status": 200, "node-1-/@fired": []string{"out"}}
	usual := map[string]interface{}{}
	for n := 0; n < 3; n++ {
		id := fmt.Sprintf("0f8b3c1e-node-%d", n)
		for f := 0; f < 6; f++ {
			usual[fmt.Sprintf("%s-/data/field%d", id, f)] = fmt.Sprintf("example value %d", f)
		}
		usual[id+"-/rows"] = []interface{}{map[string]interface{}{"id": n, "fte": 0.8, "name": "Example"}, map[string]interface{}{"id": n + 1, "fte": 1}}
		usual[id+"-/file"] = map[string]interface{}{"$file": map[string]interface{}{"path": "results/wf/run/node/payload.csv", "size": 1048576, "contentType": "text/csv"}}
	}
	iterated := map[string]interface{}{}
	for i := 0; i < 100; i++ {
		iterated[fmt.Sprintf("node-1-/rows[%d]/name", i)] = fmt.Sprintf("Example %d", i)
		iterated[fmt.Sprintf("node-1-/rows[%d]/id", i)] = i
	}
	out := map[string][]byte{}
	for name, doc := range map[string]map[string]interface{}{"small": small, "usual": usual, "iterated": iterated} {
		b, err := json.Marshal(doc)
		if err != nil {
			tb.Fatal(err)
		}
		out[name] = b
	}
	return out
}

func BenchmarkBuildFlat(b *testing.B) {
	for name, doc := range benchDocs(b) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, _, err := archive.BuildFlat(doc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// benchStore keeps the last file written, so the benchmark measures the writer.
type benchStore struct {
	filestore.Store
	bytes.Buffer
}

func (s *benchStore) Create(context.Context, string, string, string) (filestore.Writer, error) {
	s.Reset()
	return s, nil
}
func (s *benchStore) Close() (fileref.FileRef, error) {
	return fileref.FileRef{Size: int64(s.Len())}, nil
}
func (s *benchStore) Abort() error { return nil }

// BenchmarkStreamWriter writes one node's archive, as each node of a segment does.
func BenchmarkStreamWriter(b *testing.B) {
	ctx := context.Background()
	store := &benchStore{}
	ports := []paths.Path{paths.Fields("data", "code"), paths.Fields("payload"), paths.Fields("status")}
	value := []byte(`{"id":1,"name":"Example","fte":0.8}`)
	m := archive.ManifestV2{SegmentID: "segment-1", PlanHash: "0f8b3c1e0f8b3c1e0f8b3c1e0f8b3c1e"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		w, err := archive.NewStreamWriter(ctx, store, "results/wf/run/node.zip", m)
		if err != nil {
			b.Fatal(err)
		}
		for _, p := range ports {
			if err := w.AddPort("0f8b3c1e-node-1", p, archive.KindValue, bytes.NewReader(value)); err != nil {
				b.Fatal(err)
			}
		}
		if _, _, err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRead(b *testing.B) {
	for name, doc := range benchDocs(b) {
		data, _, err := archive.BuildFlat(doc)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				r, err := archive.NewReader(bytes.NewReader(data), int64(len(data)))
				if err != nil {
					b.Fatal(err)
				}
				if _, err := r.FlatAll(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
