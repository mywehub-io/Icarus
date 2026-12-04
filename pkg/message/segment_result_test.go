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

// Phase 7b step 6: a failed segment's rows reach its error result through WithSegmentRows.
func TestWithSegmentRowsOption(t *testing.T) {
	var o reportErrorOptions
	WithSegmentRows(nil, []segment.NodeStatusRow{{NodeID: "a"}})(&o)
	WithSegmentRows(&segment.Dispatch{SegmentID: "s1"}, nil)(&o)
	if o.segment != nil {
		t.Fatal("no dispatch or no rows must leave the result as it was")
	}
	rows := []segment.NodeStatusRow{{NodeID: "a", Status: "success"}, {NodeID: "b", Status: "failed", ErrorMessage: "x"}}
	WithSegmentRows(&segment.Dispatch{SegmentID: "s1", PlanHash: "sha256:x", ArchiveFormat: 1}, rows)(&o)
	r := NewResultMessage("e", "wf", "run", "s1", "failed")
	withSegment(r, o.segment)
	if r.SegmentID != "s1" || len(r.Nodes) != 2 || r.Nodes[1].Status != "failed" {
		t.Fatalf("rows not on the failed result: %+v", r)
	}
}

// Phase 7c step 4: the seq a native segment resumed from reaches the result.
func TestWithSegmentCopiesResumedFromSeq(t *testing.T) {
	r := &ResultMessage{}
	withSegment(r, &Message{Segment: &segment.Dispatch{SegmentID: "s1"}, SegmentResumedFromSeq: 4})
	if r.ResumedFromSeq != 4 {
		t.Fatalf("ResumedFromSeq %d, want 4", r.ResumedFromSeq)
	}
	r = &ResultMessage{}
	withSegment(r, &Message{SegmentResumedFromSeq: 4})
	if r.ResumedFromSeq != 0 {
		t.Fatal("a v2 result took a resumed seq")
	}
}
