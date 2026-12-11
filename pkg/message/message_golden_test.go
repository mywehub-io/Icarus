package message

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// updateGolden rewrites testdata/golden/*.json from the current code. The goldens were written
// before the plan v3 fields (Message.Segment, ResultMessage.SegmentID and the rest) were added, so
// this test proves a v2 message, with every new field unset, marshals byte for byte as before
// (Olympus/docs/architecture/shared-contracts.md "Names on the wire").
var updateGolden = flag.Bool("update-golden", false, "rewrite the v2 message golden files")

func v2Message() Message {
	return Message{
		CorrelationID: "corr-1",
		Workflow:      &Workflow{WorkflowID: "wf-1", RunID: "run-1"},
		Node: &Node{
			NodeID:        "node-1",
			Configuration: json.RawMessage(`{"script":"return input;","b":2,"a":1}`),
		},
		Payload: &Payload{
			ExecutionID: "exec-1",
			WorkflowID:  "wf-1",
			RunID:       "run-1",
			NodeID:      "node-1",
			FieldMappings: []FieldMapping{{
				SourceNodeID:         "src-1",
				SourceEndpoint:       "/rows//id",
				DestinationEndpoints: []string{"/id"},
				DataType:             "STRING",
				Iterate:              true,
			}},
		},
		Metadata: map[string]string{"plugin_type": "plugin-js", "execution_id": "exec-1", "client_id": "c-1"},
		EmbeddedNodes: []EmbeddedNode{{
			NodeID:     "emb-1",
			PluginType: "plugin-strings",
			Label:      "Upper",
			Depth:      1,
			FieldMappings: []FieldMapping{{
				SourceNodeID:         "node-1",
				SourceEndpoint:       "/name",
				DestinationEndpoints: []string{"/text"},
				DataType:             "STRING",
			}},
		}},
		CreatedAt: "2026-12-02T00:00:00Z",
		UpdatedAt: "2026-12-02T00:00:01Z",
	}
}

func v2Result() ResultMessage {
	return ResultMessage{
		CorrelationID: "corr-1",
		ExecutionID:   "exec-1",
		WorkflowID:    "wf-1",
		RunID:         "run-1",
		NodeID:        "node-1",
		Status:        "failed",
		Events:        json.RawMessage(`{"node-1-/true":true}`),
		Error: &ResultError{
			Code: "E1", Message: "boom", Retryable: false, Type: "internal",
			Detail: &ErrorDetail{NodeID: "emb-1", NodeLabel: "Upper", PluginType: "plugin-strings", Code: "E1", Message: "boom"},
		},
		Attempt:         5,
		PluginType:      "plugin-js",
		ExecutionTimeMs: 12,
		ResultSize:      34,
		TraceParent:     "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
		Timestamp:       time.Date(2026, 12, 2, 0, 0, 2, 0, time.UTC),
		CreatedAt:       "2026-12-02T00:00:02Z",
		UpdatedAt:       "2026-12-02T00:00:02Z",
	}
}

func checkGolden(t *testing.T, name string, v any) {
	t.Helper()
	got, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("testdata", "golden", name)
	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s: %v (run with -update-golden only on the commit before a format change)", path, err)
	}
	if string(got) != string(want) {
		t.Fatalf("%s changed:\n got: %s\nwant: %s", name, got, want)
	}
}

func TestV2MessageMarshalsAsBefore(t *testing.T) {
	checkGolden(t, "v2_message.json", v2Message())
}

func TestV2ResultMessageMarshalsAsBefore(t *testing.T) {
	checkGolden(t, "v2_result.json", v2Result())
}
