package runtime

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// hookCounter records the ambiguous output keys the runtime reports for the node ids it watches.
// The hook is process wide, so it filters by node id rather than trusting every call to be this
// test's.
type hookCounter struct {
	mu    sync.Mutex
	watch map[string]bool
	got   []AmbiguousOutputKey
}

func installHookCounter(t *testing.T, nodeIDs ...string) *hookCounter {
	t.Helper()
	h := &hookCounter{watch: map[string]bool{}}
	for _, id := range nodeIDs {
		h.watch[id] = true
	}
	SetAmbiguousOutputKeyHook(func(k AmbiguousOutputKey) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.watch[k.NodeID] {
			h.got = append(h.got, k)
		}
	})
	t.Cleanup(func() { SetAmbiguousOutputKeyHook(nil) })
	return h
}

func (h *hookCounter) calls() []AmbiguousOutputKey {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]AmbiguousOutputKey(nil), h.got...)
}

func ambiguousUnit(parent, js string, iterate bool) ExecutionUnit {
	src, dest := "/x", "/x"
	if iterate {
		src, dest = "/rows//x", "/x"
	}
	return ExecutionUnit{
		NodeId: parent, Label: "trigger", PluginType: "plugin-triggers",
		WorkflowId: "wf-ambiguous", RunId: "run-ambiguous",
		EmbeddedNodes: []EmbeddedNodeConfig{{
			NodeId: js, Label: "js", PluginType: "plugin-js",
			Embeddable: true, Depth: 0, ExecutionOrder: 0,
			FieldMappings: []FieldMapping{{
				SourceNodeId: parent, SourceEndpoint: src,
				DestinationEndpoints: []string{dest},
				SourceSectionId:      SectionDefault, DestinationSectionId: SectionDefault,
				DataType: "FIELD", Iterate: iterate,
			}},
			NodeConfig: NodeConfig{NodeId: js, Config: json.RawMessage(`{}`)},
		}},
	}
}

// TestEmbeddedAmbiguousOutputKeyIsLoggedAndCounted: an embedded node returning {"a/b":1} succeeds,
// its output is exactly what FlattenMap has always produced, and the name is logged once and counted
// once, by path and plugin type, never by value.
func TestEmbeddedAmbiguousOutputKeyIsLoggedAndCounted(t *testing.T) {
	const (
		parent = "node-parent-p2"
		js     = "node-js-p2"
	)
	hook := installHookCounter(t, parent, js)

	rec := newExecutionRecorder()
	nodeOut := map[string]interface{}{"a/b": 1}
	rec.canned[js] = nodeOut
	logger := &capturingLogger{}
	cfg := DefaultProcessorConfig()
	cfg.Logger = logger
	proc := NewEmbeddedProcessor(&recordingFactory{rec: rec}, cfg)

	out, _, err := proc.ProcessEmbeddedNodes(context.Background(),
		map[string]interface{}{"x": "secret-value"}, ambiguousUnit(parent, js, false), nil)
	if err != nil {
		t.Fatalf("ProcessEmbeddedNodes: %v", err)
	}
	if rec.count(js) != 1 {
		t.Fatalf("the node ran %d times, want 1", rec.count(js))
	}

	// Today's output, unchanged: FlattenMap's keys for the node's data are all present as before.
	for k, v := range FlattenMap(nodeOut, js, "") {
		if strings.HasSuffix(k, "-/") {
			continue
		}
		if !reflect.DeepEqual(out[k], v) {
			t.Errorf("output[%q] = %#v, want %#v (today's FlattenMap result)", k, out[k], v)
		}
	}

	calls := hook.calls()
	if len(calls) != 1 {
		t.Fatalf("hook called %d times, want 1: %#v", len(calls), calls)
	}
	want := AmbiguousOutputKey{WorkflowID: "wf-ambiguous", RunID: "run-ambiguous", NodeID: js, PluginType: "plugin-js", FieldPath: "/a/b"}
	if calls[0] != want {
		t.Errorf("hook got %#v, want %#v", calls[0], want)
	}

	lines := logger.warnsMentioning(LogOutputKeyAmbiguous)
	if len(lines) != 1 {
		t.Fatalf("%d %q lines, want 1: %#v", len(lines), LogOutputKeyAmbiguous, logger.warns)
	}
	for _, part := range []string{"field_path=/a/b", "plugin=plugin-js", "node_id=" + js, "workflow_id=wf-ambiguous", "run_id=run-ambiguous"} {
		if !strings.Contains(lines[0], part) {
			t.Errorf("log line %q lacks %q", lines[0], part)
		}
	}
	for _, w := range logger.warns {
		if strings.Contains(w, "secret-value") {
			t.Errorf("a log line carries a value: %q", w)
		}
	}
}

// TestEmbeddedAmbiguousOutputKeyReportedOncePerUnit: a node run once per item reports the same name
// once for the unit, not once per item.
func TestEmbeddedAmbiguousOutputKeyReportedOncePerUnit(t *testing.T) {
	const (
		parent = "node-parent-p2-iter"
		js     = "node-js-p2-iter"
	)
	hook := installHookCounter(t, parent, js)

	rec := newExecutionRecorder()
	rec.canned[js] = map[string]interface{}{"a/b": 1}
	logger := &capturingLogger{}
	cfg := DefaultProcessorConfig()
	cfg.Logger = logger
	proc := NewEmbeddedProcessor(&recordingFactory{rec: rec}, cfg)

	parentOut := map[string]interface{}{"rows": []interface{}{
		map[string]interface{}{"x": 1}, map[string]interface{}{"x": 2}, map[string]interface{}{"x": 3},
	}}
	if _, _, err := proc.ProcessEmbeddedNodes(context.Background(), parentOut, ambiguousUnit(parent, js, true), nil); err != nil {
		t.Fatalf("ProcessEmbeddedNodes: %v", err)
	}
	if rec.count(js) != 3 {
		t.Fatalf("the node ran %d times, want once per item (3)", rec.count(js))
	}
	if n := len(hook.calls()); n != 1 {
		t.Fatalf("hook called %d times, want 1: %#v", n, hook.calls())
	}
}

// TestParentAmbiguousOutputKeyIsCounted: the unit root's own output is checked before it is
// flattened, under the parent's plugin type; a clean output counts nothing.
func TestParentAmbiguousOutputKeyIsCounted(t *testing.T) {
	const (
		parent = "node-parent-p2-root"
		js     = "node-js-p2-root"
	)
	hook := installHookCounter(t, parent, js)

	rec := newExecutionRecorder()
	rec.canned[js] = map[string]interface{}{"a": map[string]interface{}{"b": 1}}
	proc := NewEmbeddedProcessor(&recordingFactory{rec: rec}, DefaultProcessorConfig())

	out, _, err := proc.ProcessEmbeddedNodes(context.Background(),
		map[string]interface{}{"x": 1, "http://loinc.org": "c"}, ambiguousUnit(parent, js, false), nil)
	if err != nil {
		t.Fatalf("ProcessEmbeddedNodes: %v", err)
	}
	if out[parent+"-/http://loinc.org"] != "c" {
		t.Errorf("parent output changed: %#v", out)
	}
	calls := hook.calls()
	if len(calls) != 1 || calls[0].NodeID != parent || calls[0].PluginType != "plugin-triggers" || calls[0].FieldPath != "/http://loinc.org" {
		t.Fatalf("hook calls %#v, want one for the parent's /http://loinc.org", calls)
	}
}
