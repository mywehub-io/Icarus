package archive

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	"github.com/wehubfusion/Icarus/internal/plainjson"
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
	sortEntries(out)
	return out, nil
}

func sortEntries(list []FlatEntry) {
	slices.SortFunc(list, func(a, b FlatEntry) int { return strings.Compare(a.Name, b.Name) })
}

// documentEntries is FlatEntries of a flat output document, without the map between them. The
// entries' values are doc's own bytes. ok is false for a document it leaves to decodeFlat: one that
// is not a plain JSON object, or that repeats a key.
func documentEntries(doc []byte) (list []FlatEntry, ok bool) {
	list = make([]FlatEntry, 0, 8)
	failed := false
	ok = plainjson.Members(doc, func(key string, raw []byte) {
		e, err := flatEntry(key, raw)
		failed = failed || err != nil
		list = append(list, e)
	})
	if !ok || failed {
		return nil, false
	}
	sortEntries(list)
	for i := 1; i < len(list); i++ {
		if list[i].Name == list[i-1].Name {
			return nil, false
		}
	}
	return list, true
}

func flatEntry(key string, raw json.RawMessage) (FlatEntry, error) {
	kind := KindOf(raw)
	if nodeID, port, ok := FlatKeyPort(key); ok {
		// The key past its node id and "-" is the port's text (FlatKeyPort).
		pe := PortEntry{Name: PortEntryPrefix + nodeID + key[len(nodeID)+1:], NodeID: nodeID, Port: port, Kind: kind}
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
	list, ok := documentEntries(doc)
	if !ok {
		flat, err := decodeFlat(doc)
		if err != nil {
			return nil, Stats{}, err
		}
		if list, err = FlatEntries(flat); err != nil {
			return nil, Stats{}, err
		}
	}
	var buf bytes.Buffer
	buf.Grow(archiveSize(list))
	w := newEntries(&buf, ManifestV2{})
	defer w.release()
	if len(list) > 0 {
		w.manifest.Entries = make([]PortEntry, 0, len(list))
	}
	for _, e := range list {
		if err := w.addBytes(e.port, e.Raw); err != nil {
			return nil, Stats{}, err
		}
	}
	if err := w.finish(); err != nil {
		return nil, Stats{}, err
	}
	return buf.Bytes(), Stats{EntryCount: len(list)}, nil
}

// archiveSize is about the size of the archive of list, erring on the large side: each entry's zip
// headers and manifest entry come to its names and some 200 bytes.
func archiveSize(list []FlatEntry) int {
	n := 512
	for i := range list {
		n += len(list[i].Raw) + 3*len(list[i].Name) + 2*len(list[i].Key) + 200
	}
	return n
}
