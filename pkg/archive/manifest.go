package archive

import (
	"fmt"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
)

// FormatVersionPorts is archive v2 (workplans/segments-and-arrays contract §7.2): one STORED entry
// per node output port, named p/<nodeId>/<port>. FormatVersion keeps meaning v1, so every v1 writer
// stays byte for byte.
const FormatVersionPorts = 2

// PortEntryPrefix starts every v2 entry name.
const PortEntryPrefix = "p/"

// rootPortName is the port part of the entry holding a node's whole value ("/").
const rootPortName = "_"

// Entry kinds of a v2 port (§7.2).
const (
	KindValue   = "value"
	KindFile    = "file"
	KindRecords = "records"
)

// ManifestV2 is the manifest of a v2 archive. It is the archive's last entry: the streaming writer
// knows each entry's size only once it is written (§7.5).
type ManifestV2 struct {
	Version   int         `json:"version"` // 2
	SegmentID string      `json:"segmentId"`
	PlanHash  string      `json:"planHash"`
	Entries   []PortEntry `json:"entries"`
}

// PortEntry describes one port entry of a v2 archive.
type PortEntry struct {
	Name   string     `json:"name"` // p/<nodeId>/<port>
	NodeID string     `json:"nodeId"`
	Port   paths.Path `json:"port"`
	Size   int64      `json:"size"`
	Kind   string     `json:"kind"` // "value" | "file" | "records"
}

// PortEntryName is the v2 entry name of a node's port: p/<nodeId>/<port>, the port written as §8.3
// writes it without its leading "/", and the whole node value (the root path) as p/<nodeId>/_.
// A node id holding "/" or a port §8.3 cannot write is refused: the name would not say which node
// and port it holds.
func PortEntryName(nodeID string, port paths.Path) (string, error) {
	if nodeID == "" {
		return "", fmt.Errorf("archive: a port entry needs a node id")
	}
	for i := 0; i < len(nodeID); i++ {
		if nodeID[i] == '/' {
			return "", fmt.Errorf("archive: node id %q holds \"/\"", nodeID)
		}
	}
	if port.IsRoot() {
		return PortEntryPrefix + nodeID + "/" + rootPortName, nil
	}
	text, err := port.Format()
	if err != nil {
		return "", fmt.Errorf("archive: port of node %s: %w", nodeID, err)
	}
	return PortEntryPrefix + nodeID + text, nil
}

// flatKeyOfPort is the v1 flat key a v2 port stands for, for callers still on flat keys: the node id,
// "-", then the port's text. A port with an Each step or the root has no single flat key.
func flatKeyOfPort(nodeID string, port paths.Path) (string, bool) {
	if port.IsRoot() || port.ListLevels() > 0 {
		return "", false
	}
	text, err := port.Format()
	if err != nil {
		return "", false
	}
	return nodeID + "-" + text, true
}
