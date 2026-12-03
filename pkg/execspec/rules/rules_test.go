package rules

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func loadDefault(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/default.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func known() map[string]bool {
	m := map[string]bool{}
	for _, p := range []string{
		"plugin-js", "plugin-date-formatter", "plugin-json-operations", "plugin-simple-condition",
		"plugin-strings", "plugin-http-client", "plugin-error", "plugin-constant-value-generator",
		"plugin-connector-input", "plugin-connector-result", "plugin-esr-operation", "plugin-sftp-client",
		"plugin-azure-blob", "plugin-xlsx-operations", "plugin-csv-operations", "plugin-stage-object",
		"plugin-transform",
	} {
		m[p] = true
	}
	return m
}

func TestDefaultFileParsesAndValidates(t *testing.T) {
	r, err := Parse(loadDefault(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Validate(known()); err != nil {
		t.Fatal(err)
	}
	if r.Version != "s1-2026-12.1" || r.Planner.FanIn != FanInByUnit || r.ScheduleOrDefault() != ScheduleLevels {
		t.Fatalf("unexpected values: %+v", r.Planner)
	}
	if r.Limits.MaxSegmentTime.Duration != 30*time.Minute || r.NodeTimeout("plugin-esr-operation") != 30*time.Minute ||
		r.NodeTimeout("plugin-js") != 2*time.Minute {
		t.Fatalf("unexpected limits: %+v", r.Limits)
	}
	if !r.IsHeavy("plugin-sftp-client", "SFTP Download File") || r.IsHeavy("plugin-js", "") {
		t.Fatal("heavy rule wrong")
	}
	if !r.IsOwnSegment("plugin-stage-object", "Stage Object") || !r.IsEmbeddable("plugin-http-client") {
		t.Fatal("ownSegment or embeddable wrong")
	}
	if !strings.HasPrefix(r.Hash(), "sha256:") || len(r.Hash()) != len("sha256:")+64 {
		t.Fatalf("hash = %q", r.Hash())
	}
}

func TestHashIgnoresLayout(t *testing.T) {
	a, _ := Parse(loadDefault(t))
	reordered := strings.Replace(string(loadDefault(t)), "    plugin-esr-operation: 30m\n    plugin-transform: 2m\n",
		"    plugin-transform: 2m\n    plugin-esr-operation: 30m\n", 1)
	b, err := Parse([]byte("# comment\n" + reordered))
	if err != nil {
		t.Fatal(err)
	}
	if a.Hash() != b.Hash() {
		t.Fatal("hash changed with map order or comments")
	}
	c, _ := Parse([]byte(strings.Replace(string(loadDefault(t)), "maxNodesPerSegment: 50", "maxNodesPerSegment: 49", 1)))
	if a.Hash() == c.Hash() {
		t.Fatal("hash did not change with a value")
	}
}

func refused(t *testing.T, name string, err error) *InvalidError {
	t.Helper()
	var ie *InvalidError
	if !errors.As(err, &ie) || ie.Code != CodeInvalid {
		t.Fatalf("%s: error = %v, want %s", name, err, CodeInvalid)
	}
	return ie
}

// Contract §4.3: each refusal.
func TestRefusals(t *testing.T) {
	edit := func(old, new string) []byte {
		s := string(loadDefault(t))
		if !strings.Contains(s, old) {
			t.Fatalf("fixture has no %q", old)
		}
		return []byte(strings.Replace(s, old, new, 1))
	}
	parseOnly := map[string][]byte{
		"unknown key":      edit("planner:\n", "planner:\n  surprise: true\n"),
		"bad duration":     edit("maxSegmentTime: 30m", "maxSegmentTime: soon"),
		"two documents":    append(loadDefault(t), []byte("---\nversion: x\n")...),
		"wrong value type": edit("maxNodesPerSegment: 50", "maxNodesPerSegment: many"),
	}
	for name, b := range parseOnly {
		_, err := Parse(b)
		refused(t, name, err)
	}
	validate := map[string]struct {
		file []byte
		want string
	}{
		"empty version":         {edit(`version: "s1-2026-12.1"`, `version: ""`), "version is empty"},
		"zero nodes":            {edit("maxNodesPerSegment: 50", "maxNodesPerSegment: 0"), "maxNodesPerSegment"},
		"negative timeout":      {edit("defaultNodeTimeout: 2m", "defaultNodeTimeout: -2m"), "defaultNodeTimeout"},
		"zero node timeout":     {edit("plugin-transform: 2m", "plugin-transform: 0s"), "nodeTimeouts.plugin-transform"},
		"unknown plugin":        {edit("- plugin: plugin-azure-blob", "- plugin: plugin-made-up"), "plugin-made-up"},
		"parallel other":        {edit("parallelBranches: shareSegment", "parallelBranches: split"), "parallelBranches"},
		"inline outside list":   {edit("inline: embeddable", "inline: everything"), "planner.inline"},
		"schedule outside list": {edit("schedule: levels", "schedule: random"), "planner.schedule"},
		"fanIn outside list":    {edit("fanIn: byUnit", "fanIn: byGuess"), "planner.fanIn"},
	}
	for name, c := range validate {
		r, err := Parse(c.file)
		if err != nil {
			t.Fatalf("%s: parse: %v", name, err)
		}
		ie := refused(t, name, r.Validate(known()))
		if !strings.Contains(ie.Error(), c.want) {
			t.Errorf("%s: %q does not name %q", name, ie.Error(), c.want)
		}
	}
}

func TestPluginRuleActions(t *testing.T) {
	r := PluginRule{Plugin: "plugin-sftp-client", Actions: []string{"SFTP Upload File"}}
	if !r.Matches("plugin-sftp-client", "SFTP Upload File") || r.Matches("plugin-sftp-client", "SFTP List Files") {
		t.Fatal("actions list not honoured")
	}
}
