package segment

import (
	"time"

	"github.com/wehubfusion/Icarus/pkg/fileref"
)

// CheckpointsBucket is the KV bucket a native segment's checkpoint pointer lives in (see Olympus/docs/services/elysium/data-model.md).
// No stack suffix, like EXECUTION_HEARTBEATS, so the runner template's bucket loop covers it.
const CheckpointsBucket = "SEGMENT_CHECKPOINTS"

// CheckpointTTL is how long a pointer lives with no write: the backstop for a
// delete after the ack that did not happen.
const CheckpointTTL = 24 * time.Hour

// CheckpointFormat is Checkpoint.Version, the format a pod lists in Capability.CheckpointFormats.
const CheckpointFormat = 1

// CheckpointFormatDocuments is Checkpoint.Version of a pointer that lists at least one node by its
// output document (DoneNode.Document). A pointer listing none keeps CheckpointFormat, so a pod that
// reads only that format still resumes from it. A pod lists it in Capability.CheckpointFormats when it
// reads and writes such pointers.
const CheckpointFormatDocuments = 2

// Checkpoint is the value of a segment's pointer: every node of the segment finished
// so far, each with its own per-node archive, under the closure rule.
type Checkpoint struct {
	Version        int        `json:"v"` // CheckpointFormat
	ExecutionID    string     `json:"exec"`
	Seq            int64      `json:"seq"`  // +1 on every write, starting at 1
	NodeID         string     `json:"node"` // the node whose output landing caused this write
	OutputRef      string     `json:"ref"`  // that node's per-node archive path
	ArchiveFormat  int        `json:"af"`   // 2
	RuleSetVersion string     `json:"rsv"`
	PlanHash       string     `json:"ph"`
	WrittenAtMs    int64      `json:"at"`
	Done           []DoneNode `json:"done"` // every finished node so far, in finishing order
}

// DoneNode is one finished node: its index in Dispatch.Nodes and the size and hash of the file holding
// its output: its per-node archive, or its output document when Document is set.
type DoneNode struct {
	Index  int    `json:"i"`
	Size   int64  `json:"n"`
	SHA256 string `json:"h"` // first 16 hex characters of the file's SHA-256
	// Document is true when the node's output is its output document
	// (fileref.DocumentPath, direction "output") and it has no per-node archive.
	Document bool `json:"d,omitempty"`
	// Fired is the ports the node fired, which its output document does not hold. Set only with
	// Document; absent means none.
	Fired []string `json:"f,omitempty"`
}

// CheckpointKey is "<runnerScope>.<workflowId>.<runId>.<segmentId>", built as a scoped execution
// heartbeat key is: the runner scope prefix for a customer runner, none for the WeHub
// Cloud runner.
func CheckpointKey(runnerScope, workflowID, runID, segmentID string) string {
	k := workflowID + "." + runID + "." + segmentID
	if runnerScope == "" {
		return k
	}
	return runnerScope + "." + k
}

// NodeArchivePath is a node's per-node archive path:
// "results/{wf}/{run}/_checkpoints/{segmentId}/{nodeId}.zip", under the run prefix.
func NodeArchivePath(workflowID, runID, segmentID, nodeID string) string {
	return fileref.RunPrefix(workflowID, runID) + "_checkpoints/" +
		fileref.SanitizePart(segmentID, "segment") + "/" + fileref.SanitizePart(nodeID, "node") + ".zip"
}
