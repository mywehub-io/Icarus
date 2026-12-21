package archive

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/wehubfusion/Icarus/internal/plainjson"
	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/fileref"
)

// FormatVersionPorts is archive v2, the only format written and read: one STORED entry per node
// output port, named p/<nodeId>/<port>, or per flat key no port names, named k/<nodeId>/<hash>.
const FormatVersionPorts = 2

// PortEntryPrefix starts every port entry name.
const PortEntryPrefix = "p/"

// KeyEntryPrefix starts every key entry name.
const KeyEntryPrefix = "k/"

// rootPortName is the port part of the entry holding a node's whole value ("/").
const rootPortName = "_"

// Entry kinds of a v2 port.
const (
	KindValue   = "value"
	KindFile    = "file"
	KindRecords = "records"
)

// ManifestV2 is the manifest of a v2 archive. It is the archive's last entry: the streaming writer
// knows each entry's size only once it is written.
type ManifestV2 struct {
	Version   int         `json:"version"` // 2
	SegmentID string      `json:"segmentId"`
	PlanHash  string      `json:"planHash"`
	Entries   []PortEntry `json:"entries"`
}

// PortEntry describes one entry of a v2 archive: a port entry, or a key entry when Key is set.
type PortEntry struct {
	Name   string     `json:"name"` // p/<nodeId>/<port>, or k/<nodeId>/<hash> for a key entry
	NodeID string     `json:"nodeId"`
	Port   paths.Path `json:"port"` // the root for a key entry
	// Key is the flat key a key entry holds, verbatim (<nodeId>-/<field>): one no port path names
	// exactly, such as "<nodeId>-/rows[0]/name" (a value written per iteration), "<nodeId>-/" (a
	// node's whole value as one key) or a field name holding "/", "[" or "]". Empty for a port.
	Key  string `json:"key,omitempty"`
	Size int64  `json:"size"`
	Kind string `json:"kind"` // "value" | "file" | "records"
}

// PortEntryName is the v2 entry name of a node's port: p/<nodeId>/<port>, the port written in
// today's path text without its leading "/", and the whole node value (the root path) as
// p/<nodeId>/_. A node id holding "/" or a port the path text cannot write is refused: the name would
// not say which node and port it holds.
func PortEntryName(nodeID string, port paths.Path) (string, error) {
	if err := checkNodeID(nodeID); err != nil {
		return "", err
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

// KeyEntryName is the v2 entry name of a key entry: k/<nodeId>/ then the first 32 hex characters of
// the key's SHA-256, so the name is fixed by the key alone and the same output gives the same bytes.
// The key must be one of the node's flat keys (<nodeId>-...). A key that names no node (no "-/", or a
// node id holding "/") is held under k/_/<hash> with an empty node id, as archive v1 held any key.
func KeyEntryName(nodeID, key string) (string, error) {
	hash := keyHash(key)
	if nodeID == "" {
		if nodeOfKey(key) != "" {
			return "", fmt.Errorf("archive: key %q names node %s", key, nodeOfKey(key))
		}
		return KeyEntryPrefix + noNode + "/" + string(hash[:]), nil
	}
	if err := checkNodeID(nodeID); err != nil {
		return "", err
	}
	if !strings.HasPrefix(key, nodeID) || !strings.HasPrefix(key[len(nodeID):], "-") {
		return "", fmt.Errorf("archive: key %q is not a flat key of node %s", key, nodeID)
	}
	return KeyEntryPrefix + nodeID + "/" + string(hash[:]), nil
}

// keyHash is the first 32 hex characters of the key's SHA-256.
func keyHash(key string) (hash [32]byte) {
	sum := sha256.Sum256([]byte(key))
	hex.Encode(hash[:], sum[:16])
	return hash
}

// noNode is the node part of a key entry whose key names no node.
const noNode = "_"

// nodeOfKey is the node id of a flat key, what comes before its first "-/"; "" for a key without
// one or whose node id would hold "/".
func nodeOfKey(key string) string {
	i := strings.Index(key, "-/")
	if i <= 0 || strings.Contains(key[:i], "/") {
		return ""
	}
	return key[:i]
}

func checkNodeID(nodeID string) error {
	if nodeID == "" {
		return fmt.Errorf("archive: an entry needs a node id")
	}
	if strings.Contains(nodeID, "/") {
		return fmt.Errorf("archive: node id %q holds \"/\"", nodeID)
	}
	return nil
}

// FlatKeyPort is the port a flat key names: for "<nodeId>-/<field>", the node id and the field's
// path, when the path text writes that path back as exactly the same field and it has no list step.
// ok is false for any other key (no "-/", the whole value "<nodeId>-/", a value written per
// iteration, a field the path text cannot write back), which an archive holds as a key entry.
func FlatKeyPort(key string) (nodeID string, port paths.Path, ok bool) {
	i := strings.Index(key, "-/")
	if i <= 0 {
		return "", paths.Path{}, false
	}
	nodeID, field := key[:i], key[i+2:]
	if field == "" || strings.ContainsAny(field, "[]") || strings.Contains(nodeID, "/") {
		return "", paths.Path{}, false
	}
	// A field with none of these is its path's text as it stands: the path text writes an empty step
	// or "$item" for a list step, and no other step starting with "$".
	steps := make([]paths.Step, 0, strings.Count(field, "/")+1)
	for more := true; more; {
		var step string
		step, field, more = strings.Cut(field, "/")
		if step == "" || step[0] == '$' {
			return "", paths.Path{}, false
		}
		steps = append(steps, paths.Step{Field: step})
	}
	return nodeID, paths.Path{Steps: steps}, true
}

// flatKeyOfPort is the flat key a v2 port stands for, for callers on flat keys: the node id, "-",
// then the port's text. A port with an Each step or the root has no single flat key.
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

// KindOf is an entry's kind from its raw JSON value: "file" or "records" for a file reference,
// "value" otherwise.
func KindOf(raw json.RawMessage) string {
	t := bytes.TrimSpace(raw)
	if !bytes.HasPrefix(t, []byte(`{"$file"`)) {
		return KindValue
	}
	v, ok := plainjson.DecodeFloats(t)
	if !ok && json.Unmarshal(t, &v) != nil {
		return KindValue
	}
	ref, ok := fileref.Parse(v)
	if !ok {
		return KindValue
	}
	if ref.IsRecords() {
		return KindRecords
	}
	return KindFile
}
