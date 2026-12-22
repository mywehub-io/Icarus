// Package segment holds the segment dispatch, the per-node status rows of a segment result and the
// runner capability value (Olympus/docs/architecture/shared-contracts.md). It is named segment, not
// message, so it never shadows Icarus/pkg/message in a file that imports both.
package segment

import "github.com/wehubfusion/Icarus/pkg/execspec/plan"

// Stream classes of a dispatch.
const (
	ClassSync  = "sync"
	ClassAsync = "async"
	ClassHeavy = "heavy"
)

// Error codes the segment path returns.
const (
	CodePlanUnsupported   = "SEGMENT_PLAN_UNSUPPORTED"
	CodeRunnerIncapable   = "SEGMENT_RUNNER_INCAPABLE"
	CodeInvariantBroken   = "PLAN_INVARIANT_BROKEN"
	CodeFormatUnsupported = "PLAN_FORMAT_UNSUPPORTED"
	CodeTimeBudget        = "SEGMENT_TIME_BUDGET_EXCEEDED"
	CodeCheckpointRefused = "CHECKPOINT_MISMATCH"
	CodeGivenUp           = "SEGMENT_GIVEN_UP"
	CodeLoopItemFailed    = "LOOP_ITEM_FAILED" // a For each item failed
)

// EngineNative is Dispatch.Engine for a segment the native segment engine runs.
const EngineNative = "native"

// Dispatch is set on message.Message.Segment for a plan v3 dispatch only. A runner that does not know
// it never sees it: segments travel only on the class streams.
type Dispatch struct {
	PlanFormat     int    `json:"planFormat"` // plan.FormatSegments
	PlanHash       string `json:"planHash"`
	RuleSetVersion string `json:"ruleSetVersion"`
	Schedule       string `json:"schedule"` // "levels" | "ready"; empty means "levels"
	SegmentID      string `json:"segmentId"`
	Class          string `json:"class"`         // "sync" | "async" | "heavy"
	BudgetMs       int64  `json:"budgetMs"`      // the engine uses min(this, hard cap)
	ArchiveFormat  int    `json:"archiveFormat"` // 2, the only result archive format
	Checkpoints    bool   `json:"checkpoints"`   // true when the engine checkpoints
	// CheckpointDocuments is true when the engine may list a node in its checkpoint pointer by its
	// output document (CheckpointFormatDocuments) instead of writing a per-node archive. Zeus sets it,
	// with Checkpoints, when every live pod of the runner lists that format.
	CheckpointDocuments bool `json:"checkpointDocuments,omitempty"`
	// Engine is EngineNative when the native segment engine runs the segment; empty means stage 1
	// (empty is refused once stage 1 is removed).
	Engine          string                `json:"engine,omitempty"`
	Nodes           []plan.Node           `json:"nodes"` // in Segment.NodeIDs order
	EntryInputs     []plan.BoundaryRead   `json:"entryInputs"`
	BoundaryOutputs []plan.BoundaryOutput `json:"boundaryOutputs"`
	Loops           []plan.Loop           `json:"loops,omitempty"`
	// ParallelItems and ChunkItems are the rules file's loops.parallelItems and loops.chunkItems at
	// publish, carried like Schedule because the engine never reads the rules file.
	// Absent (0) means 8 and 1000. Set only on a dispatch with Loops.
	ParallelItems          int  `json:"parallelItems,omitempty"`
	ChunkItems             int  `json:"chunkItems,omitempty"`
	ErrorHandlerDownstream bool `json:"errorHandlerDownstream,omitempty"`
	// StepErrorReadOutside are the nodes of this segment whose error section a node of another
	// segment reads: a connector step end node run inline, or any other node of the segment. Such a
	// node that fails records its error as its output, fires its error port and the segment carries
	// on, as an entry node does with errorHandlerDownstream, so the reader's segment runs. Computed by
	// Zeus per dispatch; it may name the segment's entry.
	StepErrorReadOutside []string `json:"stepErrorReadOutside,omitempty"`
	// TimeoutRetries is SegmentPlan.TimeoutRetries; absent means plan.DefaultTimeoutRetries, so a
	// default plan keeps its hash.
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

// ScheduleOrDefault is Schedule, "levels" when empty (Olympus/docs/services/elysium/segment-rules.md rule 14.2).
func (d *Dispatch) ScheduleOrDefault() string {
	if d == nil || d.Schedule == "" {
		return "levels"
	}
	return d.Schedule
}
