package archive

import (
	"archive/zip"
	"encoding/json"
	"fmt"
	"io"
	"sort"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/jsonnum"
)

// Reader gives addressed access to a v2 archive over anything implementing io.ReaderAt.
//
// Backed by storage.BlobReaderAt it reads through ranged GETs, so opening a Reader moves
// only the end-of-central-directory record, the central directory and the manifest —
// kilobytes at the tail of the blob, whatever the payload's size — and each value fetched
// afterwards moves only that value.
//
// Nothing here parses a value. The archive addresses whole entries and serves bytes; it does
// not know whether a value is a CSV, an HL7 message or an array of a hundred thousand
// rows, and it deliberately records no row or segment boundaries.
type Reader struct {
	zr     *zip.Reader
	byName map[string]*zip.File
	names  []string

	// entryOf maps a flat key to the entry holding it: a port's flat key (<nodeId>-/<field>) to the
	// port's entry, and a key entry's key to the key entry, so callers on flat keys read every entry.
	entryOf map[string]string

	v2 ManifestV2
}

// NewReader opens a v2 archive. size must be the blob's exact length, which
// BlobReference.SizeBytes already carries, so no HEAD request is needed on this path. An archive v1
// is refused with ErrV1.
func NewReader(r io.ReaderAt, size int64) (*Reader, error) {
	zr, err := zip.NewReader(r, size)
	if err != nil {
		return nil, fmt.Errorf("archive: open: %w", err)
	}

	a := &Reader{
		zr:      zr,
		byName:  make(map[string]*zip.File, len(zr.File)),
		names:   make([]string, 0, len(zr.File)),
		entryOf: make(map[string]string, len(zr.File)),
	}
	for _, f := range zr.File {
		a.byName[f.Name] = f
	}
	if err := a.loadManifest(); err != nil {
		return nil, err
	}
	if err := a.indexEntries(); err != nil {
		return nil, err
	}
	return a, nil
}

// indexEntries builds the flat-key view from the manifest: each port with a single flat key (a field
// path with no Each step) is listed under <nodeId>-/<field>, each key entry under its key. The
// manifest names every entry; an entry it names that the directory lacks, that is not STORED, whose
// name does not match its node and port or key, or a flat key named twice, is refused, because a
// reader that trusted it would answer with nothing, with compressed bytes, or with the wrong value.
func (a *Reader) indexEntries() error {
	seen := make(map[string]bool, len(a.v2.Entries))
	for _, e := range a.v2.Entries {
		f, ok := a.byName[e.Name]
		if !ok {
			return fmt.Errorf("archive: manifest names entry %q, which the archive does not hold", e.Name)
		}
		if f.Method != zip.Store {
			return fmt.Errorf("archive: entry %q uses method %d, not STORED", e.Name, f.Method)
		}
		var want, key string
		var err error
		hasKey := false
		if e.Key != "" {
			want, err = KeyEntryName(e.NodeID, e.Key)
			key, hasKey = e.Key, true
		} else {
			want, err = PortEntryName(e.NodeID, e.Port)
			key, hasKey = flatKeyOfPort(e.NodeID, e.Port)
		}
		if err != nil {
			return fmt.Errorf("archive: manifest entry %q: %w", e.Name, err)
		}
		if want != e.Name {
			return fmt.Errorf("archive: manifest entry %q does not name node %s port %s key %q", e.Name, e.NodeID, e.Port, e.Key)
		}
		if seen[e.Name] {
			return fmt.Errorf("archive: manifest names entry %q twice", e.Name)
		}
		seen[e.Name] = true
		if !hasKey {
			continue
		}
		if _, dup := a.entryOf[key]; dup {
			return fmt.Errorf("archive: flat key %q is held by two entries", key)
		}
		a.entryOf[key] = e.Name
		a.names = append(a.names, key)
	}
	sort.Strings(a.names)
	return nil
}

func (a *Reader) loadManifest() error {
	f, ok := a.byName[ManifestName]
	if !ok {
		// Archive v1 could hold no manifest; v2 always does.
		return fmt.Errorf("%w: it has no manifest", ErrV1)
	}
	body, err := readFile(f)
	if err != nil {
		return fmt.Errorf("archive: read manifest: %w", err)
	}
	// The version is read first: it says which manifest shape the rest of the body has.
	var head struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return fmt.Errorf("archive: parse manifest: %w", err)
	}
	switch {
	case head.Version > FormatVersionPorts:
		return fmt.Errorf("archive: manifest version %d is newer than supported version %d",
			head.Version, FormatVersionPorts)
	case head.Version < FormatVersionPorts:
		return fmt.Errorf("%w: its manifest has version %d", ErrV1, head.Version)
	}
	if err := json.Unmarshal(body, &a.v2); err != nil {
		return fmt.Errorf("archive: parse manifest: %w", err)
	}
	return nil
}

// ManifestV2 returns a copy of the archive's manifest.
func (a *Reader) ManifestV2() ManifestV2 {
	m := a.v2
	m.Entries = append([]PortEntry(nil), a.v2.Entries...)
	return m
}

// portFile finds a port's entry.
func (a *Reader) portFile(nodeID string, port paths.Path) (*zip.File, string, error) {
	name, err := PortEntryName(nodeID, port)
	if err != nil {
		return nil, "", err
	}
	for _, e := range a.v2.Entries {
		if e.Name == name {
			return a.byName[name], name, nil
		}
	}
	return nil, name, fmt.Errorf("archive: entry %q not found", name)
}

// Port returns a v2 port's value: the bytes the node produced, verbatim, never decoded and
// re-encoded, so 9007199254740993 and 7.50 come back as written (P1).
func (a *Reader) Port(nodeID string, port paths.Path) (json.RawMessage, error) {
	f, _, err := a.portFile(nodeID, port)
	if err != nil {
		return nil, err
	}
	body, err := readFile(f)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(body), nil
}

// PortRange is EntryRange for a v2 port: where its value sits within the blob, under the same
// STORED rule (the manifest's entries were checked STORED when the archive was opened).
func (a *Reader) PortRange(nodeID string, port paths.Path) (offset, length int64, err error) {
	f, name, err := a.portFile(nodeID, port)
	if err != nil {
		return 0, 0, err
	}
	offset, err = f.DataOffset()
	if err != nil {
		return 0, 0, fmt.Errorf("archive: locate entry %q: %w", name, err)
	}
	return offset, int64(f.UncompressedSize64), nil
}

// Names returns every flat key the archive holds, in sorted order. Answered from the central
// directory already in memory, so it costs no fetch.
func (a *Reader) Names() []string {
	out := make([]string, len(a.names))
	copy(out, a.names)
	return out
}

// Has reports whether a key is present, without fetching its value.
func (a *Reader) Has(key string) bool {
	_, ok := a.entryOf[key]
	return ok
}

// Size returns a key's uncompressed length from the directory, without fetching it.
func (a *Reader) Size(key string) (int64, bool) {
	entry, ok := a.entryOf[key]
	if !ok {
		return 0, false
	}
	f, ok := a.byName[entry]
	if !ok {
		return 0, false
	}
	return int64(f.UncompressedSize64), true
}

// EntryRange returns where a key's value sits within the blob: its first byte's offset
// and its length. Answered from the central directory plus one local-header read.
//
// This is what lets a consumer stream one large value with ranged GETs of its own choosing
// rather than through Get, which holds the whole value in memory. It relies on the entry
// being STORED, so the range within the blob is the value byte for byte; any other method
// is refused rather than handed back as a range of compressed bytes.
func (a *Reader) EntryRange(key string) (offset, length int64, err error) {
	entry, ok := a.entryOf[key]
	if !ok {
		return 0, 0, fmt.Errorf("archive: entry %q not found", key)
	}
	f := a.byName[entry]
	if f.Method != zip.Store {
		return 0, 0, fmt.Errorf("archive: entry %q uses method %d, not STORED", key, f.Method)
	}
	offset, err = f.DataOffset()
	if err != nil {
		return 0, 0, fmt.Errorf("archive: locate entry %q: %w", key, err)
	}
	return offset, int64(f.UncompressedSize64), nil
}

// TotalPayloadBytes is the summed uncompressed size of every payload entry. The fetch
// planner compares it against a node's share to decide between many ranged reads and one
// whole-blob download.
func (a *Reader) TotalPayloadBytes() int64 {
	var total int64
	for _, key := range a.names {
		if n, ok := a.Size(key); ok {
			total += n
		}
	}
	return total
}

// Get returns one flat key's value bytes, verbatim as the writer stored them.
func (a *Reader) Get(key string) ([]byte, error) {
	entry, ok := a.entryOf[key]
	if !ok {
		return nil, fmt.Errorf("archive: entry %q not found", key)
	}
	return readFile(a.byName[entry])
}

// Flat materialises the named keys into the flat map the resolver's extraction code
// consumes. Names that are absent are skipped rather than erroring: a mapping naming a
// key the producer never wrote is routine, and turning it into a failure would break runs
// that succeed today.
func (a *Reader) Flat(keys []string) (map[string]interface{}, error) {
	out := make(map[string]interface{}, len(keys))
	for _, key := range keys {
		entry, ok := a.entryOf[key]
		if !ok {
			continue
		}
		body, err := readFile(a.byName[entry])
		if err != nil {
			return nil, fmt.Errorf("archive: read entry %q: %w", key, err)
		}
		// Numbers are decoded exactly (jsonnum): a value a float64 would change stays a
		// json.Number holding the bytes that were written.
		var v interface{}
		if err := jsonnum.Unmarshal(body, &v); err != nil {
			return nil, fmt.Errorf("archive: entry %q is not valid JSON: %w", key, err)
		}
		out[key] = v
	}
	return out, nil
}

// FlatAll materialises every payload entry, which is what a whole-node or whole-file read
// resolves to.
func (a *Reader) FlatAll() (map[string]interface{}, error) { return a.Flat(a.names) }

// Document re-materialises the archive's flat keys as a flat JSON document, the one BuildFlat
// was given.
func (a *Reader) Document() ([]byte, error) {
	flat := make(map[string]json.RawMessage, len(a.names))
	for _, key := range a.names {
		body, err := readFile(a.byName[a.entryOf[key]])
		if err != nil {
			return nil, fmt.Errorf("archive: read entry %q: %w", key, err)
		}
		flat[key] = json.RawMessage(body)
	}
	return json.Marshal(flat)
}

func readFile(f *zip.File) ([]byte, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}
