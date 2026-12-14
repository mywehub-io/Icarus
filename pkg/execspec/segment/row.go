package segment

// Node statuses in a row.
const (
	StatusSuccess = "success"
	StatusFailed  = "failed"
	StatusSkipped = "skipped"
	StatusNotRun  = "not_run"
)

// Skip reasons.
const (
	SkipGateFalse       = "gate_false"
	SkipUpstreamSkipped = "upstream_skipped"
	SkipUpstreamFailed  = "upstream_failed"
)

// MaxErrorMessageBytes bounds NodeStatusRow.ErrorMessage.
const MaxErrorMessageBytes = 2048

// NodeStatusRow is one node's outcome in a segment result. It holds references only, never a
// payload. Every node of the segment has exactly one row, in Dispatch.Nodes order.
type NodeStatusRow struct {
	NodeID      string `json:"nodeId"`
	Status      string `json:"status"` // "success" | "failed" | "skipped" | "not_run"
	SkipReason  string `json:"skipReason,omitempty"`
	StartedAtMs int64  `json:"startedAtMs,omitempty"` // stamped at node start, not after the document write
	EndedAtMs   int64  `json:"endedAtMs,omitempty"`
	Attempt     int    `json:"attempt"`
	Restored    bool   `json:"restored,omitempty"` // from a checkpoint

	// Loop counts.
	ItemsIn       int64 `json:"itemsIn,omitempty"`
	ItemsOut      int64 `json:"itemsOut,omitempty"`
	ItemsFiltered int64 `json:"itemsFiltered,omitempty"`

	ErrorCode     string `json:"errorCode,omitempty"`
	ErrorMessage  string `json:"errorMessage,omitempty"` // bounded to MaxErrorMessageBytes
	Retryable     bool   `json:"retryable,omitempty"`
	ErrorItemPath []int  `json:"errorItemPath,omitempty"`

	OutputDocument string `json:"outputDocument,omitempty"` // fileref.DocumentPath(wf, run, node, "output")
	OutputArchive  string `json:"outputArchive,omitempty"`  // per-node archive
	ItemLines      string `json:"itemLines,omitempty"`      // For each item lines
	// LoopID is the plan node's LoopID (the innermost loop it runs in; a For each's parent loop), for
	// Athena's RunNode.loop_id.
	LoopID string       `json:"loopId,omitempty"`
	Events []EventValue `json:"events,omitempty"`
}

// EventValue is one typed event output. An absent port is not fired.
type EventValue struct {
	Port  string `json:"port"` // the event port's path as text, e.g. "/true"
	Fired bool   `json:"fired"`
	Count int64  `json:"count,omitempty"`
}

// BoundErrorMessage cuts a message to MaxErrorMessageBytes without splitting a UTF-8 sequence.
func BoundErrorMessage(s string) string {
	if len(s) <= MaxErrorMessageBytes {
		return s
	}
	cut := MaxErrorMessageBytes
	for cut > 0 && s[cut]&0xC0 == 0x80 {
		cut--
	}
	return s[:cut]
}

// Fired reports whether the row has the event port fired.
func (r *NodeStatusRow) Fired(port string) bool {
	for _, e := range r.Events {
		if e.Port == port {
			return e.Fired
		}
	}
	return false
}
