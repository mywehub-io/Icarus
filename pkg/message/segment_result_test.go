package message

import (
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/segment"
)

func TestWithSegmentCopiesIdentityAndRows(t *testing.T) {
	r := NewResultMessage("e", "wf", "run", "s1", "success")
	withSegment(r, &Message{})
	if r.SegmentID != "" || r.PlanHash != "" || r.Nodes != nil {
		t.Fatalf("a v2 result changed: %+v", r)
	}
	rows := []segment.NodeStatusRow{{NodeID: "s1", Status: "success"}}
	withSegment(r, &Message{Segment: &segment.Dispatch{SegmentID: "s1", PlanHash: "sha256:x", ArchiveFormat: 1}, SegmentRows: rows})
	if r.SegmentID != "s1" || r.PlanHash != "sha256:x" || r.ArchiveFormat != 1 || len(r.Nodes) != 1 {
		t.Fatalf("segment fields not copied: %+v", r)
	}
}
