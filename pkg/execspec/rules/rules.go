// Package rules is the schema of the segment rules file (workplans/segments-and-arrays contract
// §4): the boundaries Zeus's plan v3 planner applies at publish. Zeus owns the file and loads it;
// the planner, its tests and the differential harness parse it through this one package.
package rules

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Values of the planner keys (contract §4.2).
const (
	InlineEmbeddable = "embeddable"
	InlineTraits     = "traits"

	FanInByUnit       = "byUnit"
	FanInBySourceNode = "bySourceNode"
	FanInBySegment    = "bySegment"

	ConnectorStepsOwnSegments = "ownSegments"
	ConnectorStepsInline      = "inline"

	ParallelBranchesShareSegment = "shareSegment"

	ScheduleLevels = "levels"
	ScheduleReady  = "ready"
)

// CodeInvalid is the error code a rules file that fails Validate is refused with (contract §11.4).
const CodeInvalid = "SEGMENT_RULES_INVALID"

// RuleSet is one rules file.
type RuleSet struct {
	Version    string       `yaml:"version" json:"version"`
	Planner    Planner      `yaml:"planner" json:"planner"`
	Embeddable []string     `yaml:"embeddable" json:"embeddable"`
	Heavy      []PluginRule `yaml:"heavy" json:"heavy"`
	OwnSegment []PluginRule `yaml:"ownSegment" json:"ownSegment"`
	Limits     Limits       `yaml:"limits" json:"limits"`
	Loops      Loops        `yaml:"loops" json:"loops"`
}

// Planner holds the boundary switches.
type Planner struct {
	Inline           string `yaml:"inline" json:"inline"`
	FanIn            string `yaml:"fanIn" json:"fanIn"`
	ConnectorSteps   string `yaml:"connectorSteps" json:"connectorSteps"`
	TriggerJoins     bool   `yaml:"triggerJoins" json:"triggerJoins"`
	ParallelBranches string `yaml:"parallelBranches" json:"parallelBranches"`
	Schedule         string `yaml:"schedule" json:"schedule"`
}

// PluginRule names a plugin type, and optionally some of its actions (node_schemas.ACTION). An
// empty Actions list covers every action of the plugin.
type PluginRule struct {
	Plugin  string   `yaml:"plugin" json:"plugin"`
	Actions []string `yaml:"actions,omitempty" json:"actions,omitempty"`
}

// Matches reports whether the rule covers a node of this plugin type and action.
func (p PluginRule) Matches(pluginType, action string) bool {
	if p.Plugin != pluginType {
		return false
	}
	if len(p.Actions) == 0 {
		return true
	}
	for _, a := range p.Actions {
		if a == action {
			return true
		}
	}
	return false
}

// Limits are the size and time limits.
type Limits struct {
	MaxNodesPerSegment int                 `yaml:"maxNodesPerSegment" json:"maxNodesPerSegment"`
	MaxSegmentTime     Duration            `yaml:"maxSegmentTime" json:"maxSegmentTime"`
	DefaultNodeTimeout Duration            `yaml:"defaultNodeTimeout" json:"defaultNodeTimeout"`
	NodeTimeouts       map[string]Duration `yaml:"nodeTimeouts" json:"nodeTimeouts"`
	TimeoutRetries     int                 `yaml:"timeoutRetries" json:"timeoutRetries"`
}

// Loops are the loop settings (used from phase 11).
type Loops struct {
	ParallelItems int `yaml:"parallelItems" json:"parallelItems"`
	ChunkItems    int `yaml:"chunkItems" json:"chunkItems"`
}

// Duration is a time.Duration written as Go duration text ("30m", "2m").
type Duration struct{ time.Duration }

// UnmarshalYAML reads duration text.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return fmt.Errorf("line %d: a duration must be text such as \"2m\"", n.Line)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("line %d: %q is not a duration", n.Line, s)
	}
	d.Duration = v
	return nil
}

// MarshalJSON writes the duration as text, so the canonical form is the file's.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.Duration.String()) }

// UnmarshalJSON reads duration text.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

// InvalidError is a rules file Validate or Parse refused. Code is always CodeInvalid.
type InvalidError struct {
	Code    string
	Details []string
}

func (e *InvalidError) Error() string {
	return strings.Join(e.Details, "; ")
}

// Parse reads a rules file strictly: an unknown key, a second document or a value of the wrong
// type is refused. It does not call Validate.
func Parse(data []byte) (RuleSet, error) {
	var r RuleSet
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&r); err != nil {
		return RuleSet{}, &InvalidError{Code: CodeInvalid, Details: []string{err.Error()}}
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return RuleSet{}, &InvalidError{Code: CodeInvalid, Details: []string{"the file holds more than one YAML document"}}
	}
	return r, nil
}

// Hash is "sha256:" and the hex digest of the rule set's canonical JSON (struct field order,
// map keys sorted, durations as text). Two files that parse to the same rule set hash the same.
func (r RuleSet) Hash() string {
	b, err := json.Marshal(r)
	if err != nil {
		// RuleSet holds only strings, ints, bools, durations and maps of them: Marshal cannot fail.
		panic(fmt.Sprintf("rules: marshal rule set: %v", err))
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// NodeTimeout is the per-node limit for a plugin type: its nodeTimeouts entry, else
// defaultNodeTimeout.
func (r RuleSet) NodeTimeout(pluginType string) time.Duration {
	if d, ok := r.Limits.NodeTimeouts[pluginType]; ok {
		return d.Duration
	}
	return r.Limits.DefaultNodeTimeout.Duration
}

// IsHeavy reports whether a heavy entry covers the node.
func (r RuleSet) IsHeavy(pluginType, action string) bool {
	return anyMatch(r.Heavy, pluginType, action)
}

// IsOwnSegment reports whether an ownSegment entry covers the node.
func (r RuleSet) IsOwnSegment(pluginType, action string) bool {
	return anyMatch(r.OwnSegment, pluginType, action)
}

// IsEmbeddable reports whether the plugin type is in the embeddable list.
func (r RuleSet) IsEmbeddable(pluginType string) bool {
	for _, p := range r.Embeddable {
		if p == pluginType {
			return true
		}
	}
	return false
}

// ScheduleOrDefault is planner.schedule, "levels" when empty.
func (r RuleSet) ScheduleOrDefault() string {
	if r.Planner.Schedule == "" {
		return ScheduleLevels
	}
	return r.Planner.Schedule
}

func anyMatch(rs []PluginRule, pluginType, action string) bool {
	for _, p := range rs {
		if p.Matches(pluginType, action) {
			return true
		}
	}
	return false
}
