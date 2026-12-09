// Package segment holds the segment dispatch, the per-node status rows of a segment result and the
// runner capability value (workplans/segments-and-arrays contract §3, §5). It is named segment, not
// message, so it never shadows Icarus/pkg/message in a file that imports both.
package segment

import "github.com/wehubfusion/Icarus/pkg/execspec/plan"

// Stream classes of a dispatch (§9.2).
const (
	ClassSync  = "sync"
	ClassAsync = "async"
	ClassHeavy = "heavy"
)

// Error codes the segment path returns (§11.3, §11.4).
const (
	CodePlanUnsupported   = "SEGMENT_PLAN_UNSUPPORTED"
	CodeRunnerIncapable   = "SEGMENT_RUNNER_INCAPABLE"
	CodeInvariantBroken   = "PLAN_INVARIANT_BROKEN"
	CodeFormatUnsupported = "PLAN_FORMAT_UNSUPPORTED"
	CodeTimeBudget        = "SEGMENT_TIME_BUDGET_EXCEEDED"
	CodeCheckpointRefused = "CHECKPOINT_MISMATCH"
	CodeGivenUp           = "SEGMENT_GIVEN_UP"
	CodeLoopItemFailed    = "LOOP_ITEM_FAILED" // phase 11, §11.4
)

// EngineNative is Dispatch.Engine for a segment the native segment engine runs (phase 7b).
const EngineNative = "native"

// Dispatch is set on message.Message.Segment for a plan v3 dispatch only. A runner that does not know
// it never sees it: segments travel only on the class streams (§9.5).
type Dispatch struct {
	PlanFormat     int    `json:"planFormat"` // plan.FormatSegments
	PlanHash       string `json:"planHash"`
	RuleSetVersion string `json:"ruleSetVersion"`
	Schedule       string `json:"schedule"` // "levels" | "ready"; empty means "levels"
	SegmentID      string `json:"segmentId"`
	Class          string `json:"class"`         // "sync" | "async" | "heavy"
	BudgetMs       int64  `json:"budgetMs"`      // the engine uses min(this, hard cap)
	ArchiveFormat  int    `json:"archiveFormat"` // 2, the only result archive format
	Checkpoints    bool   `json:"checkpoints"`   // false until phase 7
	// Engine is EngineNative when the native segment engine runs the segment; empty means stage 1
	// (phase 7b, decision 47; empty is refused once phase 7c step 9 removes stage 1).
	Engine          string                `json:"engine,omitempty"`
	Nodes           []plan.Node           `json:"nodes"` // in Segment.NodeIDs order
	EntryInputs     []plan.BoundaryRead   `json:"entryInputs"`
	BoundaryOutputs []plan.BoundaryOutput `json:"boundaryOutputs"`
	Loops           []plan.Loop           `json:"loops,omitempty"`
	// ParallelItems and ChunkItems are the rules file's loops.parallelItems and loops.chunkItems at
	// publish (contract §4), carried like Schedule because the engine never reads the rules file.
	// Absent (0) means 8 and 1000. Set only on a dispatch with Loops.
	ParallelItems          int  `json:"parallelItems,omitempty"`
	ChunkItems             int  `json:"chunkItems,omitempty"`
	ErrorHandlerDownstream bool `json:"errorHandlerDownstream,omitempty"`
	// StepErrorReadOutside are the connector step end nodes of this segment whose SYSTEM error port a
	// node of another segment reads (phase 9 step 4). Such an end node, run inline, records its step's
	// error event as its output and the segment carries on, as an end node on its own segment does
	// with errorHandlerDownstream. Computed by Zeus per dispatch; absent from older plans' dispatches,
	// which hold no inline end node.
	StepErrorReadOutside []string `json:"stepErrorReadOutside,omitempty"`
	// TimeoutRetries is SegmentPlan.TimeoutRetries; absent means plan.DefaultTimeoutRetries (phase 7c
	// step 5, decision 49 (a)).
	TimeoutRetries *int `json:"timeoutRetries,omitempty"`
}

// TimeoutRetryLimit is how many budget overruns of the segment are retried before the run fails.
func (d *Dispatch) TimeoutRetryLimit() int {
	if d == nil {
		return plan.DefaultTimeoutRetries
	}
	return plan.TimeoutRetryLimit(d.TimeoutRetries)
}

// IsNative reports whether the native segment engine runs the segment.
func (d *Dispatch) IsNative() bool { return d != nil && d.Engine == EngineNative }

// ScheduleOrDefault is Schedule, "levels" when empty (§14.2).
func (d *Dispatch) ScheduleOrDefault() string {
	if d == nil || d.Schedule == "" {
		return "levels"
	}
	return d.Schedule
}
