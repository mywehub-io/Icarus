package plan

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/execspec/traits"
)

func fullPlan() *SegmentPlan {
	return &SegmentPlan{
		FormatVersion:  FormatSegments,
		ProjectID:      "proj-1",
		RuleSetVersion: "s1-2026-12.1",
		RuleSetHash:    "sha256:abc",
		Schedule:       "levels",
		Nodes: map[string]Node{
			"t": {ID: "t", Label: "Trigger", PluginType: "plugin-http-trigger", Action: "HTTP Trigger", IsTrigger: true,
				Traits: traits.Traits{}, TimeoutMs: 120000, Inputs: []Mapping{}},
			"js": {ID: "js", Label: "JS", PluginType: "plugin-js", Action: "JS Runner", ActionID: "a2",
				Traits: traits.Traits{Inline: true}, TimeoutMs: 120000,
				Config: json.RawMessage(`{"script":"return 1;","n":1.50}`),
				Inputs: []Mapping{{Kind: MappingValue, SourceNodeID: "t", Source: paths.MustParse("/body/name"),
					Dest: []paths.Path{paths.MustParse("/name")}, DataType: "STRING"}}},
			"sftp": {ID: "sftp", Label: "Upload", PluginType: "plugin-sftp-client", Action: "SFTP Upload File",
				Traits: traits.Traits{Heavy: true, SideEffect: true}, TimeoutMs: 120000,
				Connection: &ConnectionRef{ConnectionID: "c1", Type: "sftp", Config: json.RawMessage(`{"host":"h"}`)},
				Inputs: []Mapping{{Kind: MappingValue, SourceNodeID: "js", Source: paths.MustParse("/out"),
					Dest: []paths.Path{paths.MustParse("/content")}, DataType: "BYTE", ValueType: "BYTE"}},
				ScopeNodeID: "step", Hidden: true, ConnectorSlot: "result",
				ConnectorStep: &ConnectorStepInfo{ConnectorProjectID: "cp", ActionKey: "k", VersionID: "v", Tag: "1.0.0",
					Mode: "tag", InputNodeID: "in", ResultNodeIDs: []string{"r"}}},
		},
		Segments: []Segment{
			{ID: "t", Index: 0, Kind: KindLight, NodeIDs: []string{"t", "js"}, DependsOn: []string{},
				EntryInputs:     []BoundaryRead{},
				BoundaryOutputs: []BoundaryOutput{{NodeID: "js", Port: paths.MustParse("/out"), ReadBy: []string{"sftp"}}},
				BudgetMs:        240000},
			{ID: "sftp", Index: 1, Kind: KindHeavy, NodeIDs: []string{"sftp"}, DependsOn: []string{"t"},
				WaitFor: []string{"x"}, ScopeNodeID: "step", ParentScopeNodeID: "outer",
				EntryInputs:     []BoundaryRead{{SourceSegmentID: "t", SourceNodeID: "js", Port: paths.MustParse("/out"), ValueType: "BYTE"}},
				BoundaryOutputs: []BoundaryOutput{}, BudgetMs: 120000},
		},
	}
}

func TestJSONRoundTrip(t *testing.T) {
	p := fullPlan()
	h, err := p.Hash()
	if err != nil {
		t.Fatal(err)
	}
	p.PlanHash = h
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var back SegmentPlan
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(p, &back) {
		t.Fatalf("round trip differs:\n%s", b)
	}
	if h2, _ := back.Hash(); h2 != h {
		t.Fatalf("hash after round trip %s, want %s", h2, h)
	}
}

func TestHashStableUnderMapAndFieldOrder(t *testing.T) {
	a := fullPlan()
	b := fullPlan()
	n := b.Nodes["js"]
	n.Config = json.RawMessage(`{ "n": 1.50, "script": "return 1;" }`)
	b.Nodes["js"] = n
	ha, _ := a.Hash()
	hb, _ := b.Hash()
	if ha != hb {
		t.Fatalf("hash depends on config key order or whitespace: %s vs %s", ha, hb)
	}
	for i := 0; i < 20; i++ { // map iteration order varies between marshals
		if h, _ := fullPlan().Hash(); h != ha {
			t.Fatalf("hash not stable: %s vs %s", h, ha)
		}
	}
	n.Config = json.RawMessage(`{"n":1.5,"script":"return 1;"}`)
	b.Nodes["js"] = n
	if hc, _ := b.Hash(); hc == ha {
		t.Fatal("1.50 and 1.5 must hash differently: numbers are kept as written")
	}
	if !strings.HasPrefix(ha, "sha256:") || len(ha) != 71 {
		t.Fatalf("hash form %q", ha)
	}
}

func TestPlanHashExcludedFromItsOwnHash(t *testing.T) {
	a := fullPlan()
	h1, _ := a.Hash()
	a.PlanHash = "sha256:anything"
	h2, _ := a.Hash()
	if h1 != h2 {
		t.Fatal("PlanHash is covered by its own hash")
	}
	c, _ := a.Canonical()
	if strings.Contains(string(c), "anything") {
		t.Fatal("canonical form holds PlanHash")
	}
	if a.PlanHash != "sha256:anything" {
		t.Fatal("Hash changed the plan")
	}
}

func TestSegmentByID(t *testing.T) {
	p := fullPlan()
	if s, ok := p.SegmentByID("sftp"); !ok || s.Index != 1 {
		t.Fatal("SegmentByID")
	}
	if _, ok := p.SegmentByID("none"); ok {
		t.Fatal("SegmentByID found a missing id")
	}
}
