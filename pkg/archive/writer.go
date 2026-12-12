package archive

import (
	"bytes"
	"encoding/json"
	"sort"
)

// FlatEntry is one flat key of an output document as an archive entry: a port entry when the key
// names a port (FlatKeyPort), a key entry otherwise.
type FlatEntry struct {
	Name   string
	NodeID string
	Key    string // the flat key, verbatim
	Raw    json.RawMessage
	port   PortEntry
}

// FlatEntries turns flat keys and their raw JSON values into archive entries, sorted by entry name,
// so a v2 archive holds every key verbatim: a key that names a port is written as that port, any
// other key as a key entry (KeyEntryName), including one that names no node.
func FlatEntries(flat map[string]json.RawMessage) ([]FlatEntry, error) {
	out := make([]FlatEntry, 0, len(flat))
	for key, raw := range flat {
		e, err := flatEntry(key, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func flatEntry(key string, raw json.RawMessage) (FlatEntry, error) {
	kind := KindOf(raw)
	if nodeID, port, ok := FlatKeyPort(key); ok {
		pe, err := portEntry(nodeID, port, kind)
		if err != nil {
			return FlatEntry{}, err
		}
		return FlatEntry{Name: pe.Name, NodeID: nodeID, Key: key, Raw: raw, port: pe}, nil
	}
	nodeID := nodeOfKey(key)
	ke, err := keyEntry(nodeID, key, kind)
	if err != nil {
		return FlatEntry{}, err
	}
	return FlatEntry{Name: ke.Name, NodeID: nodeID, Key: key, Raw: raw, port: ke}, nil
}

// Add writes a FlatEntry with the stream writer: AddPort or AddKey, as the entry is.
func (w *StreamWriter) Add(e FlatEntry) error {
	if e.port.Key != "" {
		return w.AddKey(e.NodeID, e.Key, e.port.Kind, bytes.NewReader(e.Raw))
	}
	return w.AddPort(e.NodeID, e.port.Port, e.port.Kind, bytes.NewReader(e.Raw))
}

// BuildFlat writes a marshalled flat output document ("<nodeId>-/<field>" keys) as a v2 archive in
// memory: every key verbatim, as a port entry where the key names a port, a key entry otherwise
// (FlatEntries). The value bytes are the document's own, never re-marshalled, so a number keeps its
// text. The manifest names no segment or plan: the result is not a segment's boundary archive.
func BuildFlat(doc []byte) ([]byte, Stats, error) {
	flat, err := decodeFlat(doc)
	if err != nil {
		return nil, Stats{}, err
	}
	list, err := FlatEntries(flat)
	if err != nil {
		return nil, Stats{}, err
	}
	var buf bytes.Buffer
	w := newEntries(&buf, ManifestV2{})
	for _, e := range list {
		if err := w.add(e.port, bytes.NewReader(e.Raw)); err != nil {
			return nil, Stats{}, err
		}
	}
	if err := w.finish(); err != nil {
		return nil, Stats{}, err
	}
	return buf.Bytes(), Stats{EntryCount: len(list)}, nil
}
