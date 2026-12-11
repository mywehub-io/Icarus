// Package plan is the segment plan. Zeus builds it at publish from the graph and the rules file in
// force, and imports this package as segplan.
package plan

import (
	"encoding/json"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/execspec/traits"
)

// FormatSegments is plan v3: segments, compiled paths, per-node traits.
const FormatSegments = 3

// Segment kinds.
const (
	KindLight = "light"
	KindHeavy = "heavy"
)

// Mapping kinds.
const (
	MappingValue    = "value"
	MappingEvent    = "event"
	MappingError    = "error"
	MappingIntoLoop = "intoLoop" // into a For each
	MappingCollect  = "collect"  // into a Collect
)

// SegmentPlan is a workflow's plan v3. It never changes until the workflow is published again.
type SegmentPlan struct {
	FormatVersion  int             `json:"formatVersion"` // always FormatSegments
	ProjectID      string          `json:"projectId"`
	RuleSetVersion string          `json:"ruleSetVersion"`  // rules file version
	RuleSetHash    string          `json:"ruleSetHash"`     // "sha256:" + hex of the canonical rules file
	Schedule       string          `json:"schedule"`        // planner.schedule at publish: "levels" | "ready"
	PlanHash       string          `json:"planHash"`        // "sha256:" + hex of this plan's canonical JSON with PlanHash ""
	Nodes          map[string]Node `json:"nodes"`           // every node of the graph exactly once, keyed by node id
	Segments       []Segment       `json:"segments"`        // topological order of the segment graph
	Loops          []Loop          `json:"loops,omitempty"` // For each loops
	// TimeoutRetries is rules limits.timeoutRetries at publish: how many time budget overruns of one
	// segment are retried before the run fails (Olympus/docs/services/elysium/segment-rules.md rule
	// 14.14). Absent means DefaultTimeoutRetries, so a default plan keeps the hash it had before the field.
	TimeoutRetries *int `json:"timeoutRetries,omitempty"`
	// ParallelItems and ChunkItems are rules loops.parallelItems and loops.chunkItems at publish
	// (the segment rules file), set only on a plan with Loops and only when they differ from DefaultParallelItems
	// and DefaultChunkItems, so a plan built under the default rules keeps its hash (as TimeoutRetries).
	ParallelItems int `json:"parallelItems,omitempty"`
	ChunkItems    int `json:"chunkItems,omitempty"`
}

// DefaultParallelItems and DefaultChunkItems are the loop settings a plan or dispatch naming none uses.
const (
	DefaultParallelItems = 8
	DefaultChunkItems    = 1000
)

// DefaultTimeoutRetries is the number of budget overruns retried when a plan names none.
const DefaultTimeoutRetries = 2

// TimeoutRetryLimit reads TimeoutRetries, absent meaning DefaultTimeoutRetries.
func TimeoutRetryLimit(v *int) int {
	if v == nil || *v < 0 {
		return DefaultTimeoutRetries
	}
	return *v
}

// Segment is a connected set of nodes Zeus dispatches as one message to one Elysium pod.
type Segment struct {
	ID                string           `json:"id"`    // the entry node's id: NodeIDs[0]
	Index             int              `json:"index"` // position in SegmentPlan.Segments
	Kind              string           `json:"kind"`  // "light" | "heavy"
	NodeIDs           []string         `json:"nodeIds"`
	DependsOn         []string         `json:"dependsOn"`
	WaitFor           []string         `json:"waitFor,omitempty"`
	EntryInputs       []BoundaryRead   `json:"entryInputs"`
	BoundaryOutputs   []BoundaryOutput `json:"boundaryOutputs"`
	BudgetMs          int64            `json:"budgetMs"`
	ScopeNodeID       string           `json:"scopeNodeId,omitempty"`
	ParentScopeNodeID string           `json:"parentScopeNodeId,omitempty"`
	LoopIDs           []string         `json:"loopIds,omitempty"`
}

// BoundaryRead is one value a segment reads from an earlier segment's boundary archive.
type BoundaryRead struct {
	SourceSegmentID string     `json:"sourceSegmentId"`
	SourceNodeID    string     `json:"sourceNodeId"`
	Port            paths.Path `json:"port"`
	ValueType       string     `json:"valueType,omitempty"` // "", "BYTE", "RECORDS"
}

// BoundaryOutput is one output port a later segment reads.
type BoundaryOutput struct {
	NodeID string     `json:"nodeId"`
	Port   paths.Path `json:"port"`
	ReadBy []string   `json:"readBy"` // reading segment ids, sorted
}

// Node is one graph node as the engine runs it.
type Node struct {
	ID            string             `json:"id"`
	Label         string             `json:"label"`
	PluginType    string             `json:"pluginType"`
	Action        string             `json:"action,omitempty"`
	ActionID      string             `json:"actionId,omitempty"`
	Traits        traits.Traits      `json:"traits"`
	TimeoutMs     int64              `json:"timeoutMs"`
	Inputs        []Mapping          `json:"inputs"`
	Config        json.RawMessage    `json:"config,omitempty"`
	Connection    *ConnectionRef     `json:"connection,omitempty"`
	IsTrigger     bool               `json:"isTrigger,omitempty"`
	ScopeNodeID   string             `json:"scopeNodeId,omitempty"`
	Hidden        bool               `json:"hidden,omitempty"`
	ConnectorSlot string             `json:"connectorSlot,omitempty"`
	ConnectorStep *ConnectorStepInfo `json:"connectorStep,omitempty"`
	LoopID        string             `json:"loopId,omitempty"`
	// FileOutputs are the node's record ports ("/data") the engine writes as records files whatever
	// segment their readers are in: CSV Parse's /data (Olympus/docs/flows/for-each-loop.md "Large lists
	// and records files"). Every mapping that reads such a port is RECORDS. Absent on every other node, so a
	// plan without one keeps its hash.
	FileOutputs []string `json:"fileOutputs,omitempty"`
}

// Mapping is one link into a node, compiled at publish.
type Mapping struct {
	Kind         string       `json:"kind"` // "value" | "event" | "error" | "intoLoop" | "collect"
	SourceNodeID string       `json:"sourceNodeId"`
	Source       paths.Path   `json:"source"`
	Dest         []paths.Path `json:"dest"`
	DataType     string       `json:"dataType"`
	ValueType    string       `json:"valueType,omitempty"` // "", "BYTE", "RECORDS"
	// Section is the source port's section ("default", "pluginError", "head_<slug>"), which the
	// input and skip rules read.
	Section string `json:"section,omitempty"`
}

// ConnectionRef is a node's connection, the same fields as Zeus's executionplan.ConnectionDetails
// (connection id, connection type, its enriched config).
type ConnectionRef struct {
	ConnectionID string          `json:"connectionId"`
	Type         string          `json:"type"`
	Config       json.RawMessage `json:"config,omitempty"`
}

// ConnectorStepInfo is set on a connector step's end node, the same fields as Zeus's
// executionplan.ConnectorStepInfo.
type ConnectorStepInfo struct {
	ConnectorProjectID string   `json:"connectorProjectId"`
	ConnectorName      string   `json:"connectorName,omitempty"`
	ActionKey          string   `json:"actionKey"`
	ActionName         string   `json:"actionName,omitempty"`
	VersionID          string   `json:"versionId"`
	Tag                string   `json:"tag"`
	Mode               string   `json:"mode"`
	InputNodeID        string   `json:"inputNodeId"`
	TriggerLabel       string   `json:"triggerLabel,omitempty"`
	ResultNodeIDs      []string `json:"resultNodeIds"`
}

// Loop is a For each loop in plan v3 (Olympus/docs/services/zeus/execution-planning.md "Loops").
type Loop struct {
	ID             string   `json:"id"`
	ParentLoopID   string   `json:"parentLoopId,omitempty"`
	Mode           string   `json:"mode"` // "oneAtATime" | "parallel"
	BodyNodeIDs    []string `json:"bodyNodeIds"`
	CollectNodeIDs []string `json:"collectNodeIds"`
}

// SegmentByID returns the segment with this id.
func (p *SegmentPlan) SegmentByID(id string) (*Segment, bool) {
	for i := range p.Segments {
		if p.Segments[i].ID == id {
			return &p.Segments[i], true
		}
	}
	return nil, false
}
