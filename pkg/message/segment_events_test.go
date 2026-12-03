package message

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/wehubfusion/Icarus/pkg/execspec/segment"
)

// pubJS records the results ReportSuccess publishes.
type pubJS struct{ data [][]byte }

func (p *pubJS) Publish(_ context.Context, _ string, b []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	p.data = append(p.data, append([]byte(nil), b...))
	return &jetstream.PubAck{Stream: "RESULTS", Sequence: uint64(len(p.data))}, nil
}
func (p *pubJS) Stream(context.Context, string) (jetstream.Stream, error) {
	return nil, errors.New("not used")
}
func (p *pubJS) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	return nil, errors.New("not used")
}
func (p *pubJS) Consumer(context.Context, string, string) (jetstream.Consumer, error) {
	return nil, errors.New("not used")
}
func (p *pubJS) CreateConsumer(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	return nil, errors.New("not used")
}

// A plan v3 segment's result carries its events only as rows (contract §3.4): the flat events are
// not copied onto it. A plan v2 result keeps them.
func TestSegmentResultCarriesNoFlatEvents(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		js := &pubJS{}
		svc, err := NewMessageService(js, 5, 1, "RESULTS", "result")
		if err != nil {
			t.Fatal(err)
		}
		svc.resultStreamKnown.Store(true) // the stream exists; this test is about the result's fields
		out := Message{
			Payload: &Payload{ExecutionID: "e", WorkflowID: "wf", RunID: "run", NodeID: "s1",
				BlobReference: &BlobReference{URL: "blob://x", SizeBytes: 1}},
			Metadata: map[string]string{"events": `{"s1-/true":true}`},
		}
		if v3 {
			out.Segment = &segment.Dispatch{SegmentID: "s1", PlanHash: "sha256:x", ArchiveFormat: 1}
			out.SegmentRows = []segment.NodeStatusRow{{NodeID: "s1", Status: "success",
				Events: []segment.EventValue{{Port: "/true", Fired: true}}}}
		}
		if err := svc.ReportSuccess(context.Background(), out, nil); err != nil {
			t.Fatal(err)
		}
		if len(js.data) != 1 {
			t.Fatalf("published %d", len(js.data))
		}
		var r ResultMessage
		if err := json.Unmarshal(js.data[0], &r); err != nil {
			t.Fatal(err)
		}
		if v3 && (len(r.Events) != 0 || len(r.Nodes) != 1) {
			t.Fatalf("v3 result events %s rows %d", r.Events, len(r.Nodes))
		}
		if !v3 && string(r.Events) != `{"s1-/true":true}` {
			t.Fatalf("v2 result lost its events: %s", r.Events)
		}
	}
}
