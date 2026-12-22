package message

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/execspec/plan"
	"github.com/wehubfusion/Icarus/pkg/execspec/segment"
)

// benchDispatch is a segment of ten nodes, each with a 1 KiB configuration.
func benchDispatch(tb testing.TB) *Message {
	tb.Helper()
	m := NewWorkflowMessage("wf-1", "run-1").WithNode("node-0", nil).WithPayload()
	d := &segment.Dispatch{PlanFormat: plan.FormatSegments, SegmentID: "node-0", Class: segment.ClassAsync, Engine: segment.EngineNative}
	config, _ := json.Marshal(map[string]string{"script": fmt.Sprintf("%01000d", 0)})
	for i := 0; i < 10; i++ {
		n := plan.Node{ID: fmt.Sprintf("node-%d", i), Label: "Map rows", PluginType: "plugin-json-operations", TimeoutMs: 1000, Config: config}
		mp := plan.Mapping{Kind: plan.MappingValue, SourceNodeID: "node-0", Source: paths.MustParse("/rows//name"),
			Dest: []paths.Path{paths.MustParse("/data//name"), paths.MustParse("/data//label")}, DataType: "FIELD"}
		n.Inputs = []plan.Mapping{mp, mp, mp, mp}
		d.Nodes = append(d.Nodes, n)
	}
	m.Segment = d
	return m
}

func BenchmarkFromBytes(b *testing.B) {
	data, err := benchDispatch(b).ToBytes()
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := FromBytes(data); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkResultToBytes(b *testing.B) {
	r := NewResultMessage("e", "w", "r", "n", "success").WithBlobReference(&BlobReference{URL: "https://example.test/x.zip", SizeBytes: 10})
	for i := 0; i < 10; i++ {
		r.Nodes = append(r.Nodes, segment.NodeStatusRow{NodeID: fmt.Sprintf("node-%d", i), Status: segment.StatusSuccess, Attempt: 1})
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := r.ToBytes(); err != nil {
			b.Fatal(err)
		}
	}
}
