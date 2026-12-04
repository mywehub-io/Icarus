package segment

import (
	"time"

	"github.com/wehubfusion/Icarus/pkg/fileref"
)

// CheckpointsBucket is the KV bucket a native segment's checkpoint pointer lives in (contract §6.1).
// No stack suffix, like EXECUTION_HEARTBEATS, so the runner template's bucket loop covers it.
const CheckpointsBucket = "SEGMENT_CHECKPOINTS"

// CheckpointTTL is how long a pointer lives with no write (contract §6.1): the backstop for a
// delete after the ack that did not happen.
const CheckpointTTL = 24 * time.Hour

// CheckpointFormat is Checkpoint.Version, the format a pod lists in Capability.CheckpointFormats.
const CheckpointFormat = 1

// Checkpoint is the value of a segment's pointer (contract §6.2): every node of the segment finished
// so far, each with its own per-node archive (§6.3), under the closure rule.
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

// DoneNode is one finished node: its index in Dispatch.Nodes and its archive's size and hash.
type DoneNode struct {
	Index  int    `json:"i"`
	Size   int64  `json:"n"`
	SHA256 string `json:"h"` // first 16 hex characters of the archive's SHA-256
}

// CheckpointKey is "<runnerScope>.<workflowId>.<runId>.<segmentId>", built as a scoped execution
// heartbeat key is (contract §6.1): the runner scope prefix for a customer runner, none for the WeHub
// Cloud runner.
func CheckpointKey(runnerScope, workflowID, runID, segmentID string) string {
	k := workflowID + "." + runID + "." + segmentID
	if runnerScope == "" {
		return k
	}
	return runnerScope + "." + k
}

// NodeArchivePath is a node's per-node archive path (contract §6.3):
// "results/{wf}/{run}/_checkpoints/{segmentId}/{nodeId}.zip", under the run prefix.
func NodeArchivePath(workflowID, runID, segmentID, nodeID string) string {
	return fileref.RunPrefix(workflowID, runID) + "_checkpoints/" +
		fileref.SanitizePart(segmentID, "segment") + "/" + fileref.SanitizePart(nodeID, "node") + ".zip"
}
