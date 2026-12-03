package archive

import (
	"archive/zip"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/jsonnum"
)

// Reader gives addressed access to an archive over anything implementing io.ReaderAt.
//
// Backed by storage.BlobReaderAt it reads through ranged GETs, so opening a Reader moves
// only the end-of-central-directory record, the central directory and the manifest —
// kilobytes at the tail of the blob, whatever the payload's size — and each value fetched
// afterwards moves only that value.
//
// Nothing here parses a value. The archive addresses whole keys and serves bytes; it does
// not know whether a value is a CSV, an HL7 message or an array of a hundred thousand
// rows, and it deliberately records no row or segment boundaries.
type Reader struct {
	zr       *zip.Reader
	manifest Manifest
	byName   map[string]*zip.File
	arrays   map[string]bool
	names    []string

	// entryOf maps a flat key to the entry name holding it. Identity for every ordinary
	// key; it differs only for the keys a ZIP name cannot express verbatim. For a v2
	// archive it maps the flat key a port stands for (<nodeId>-/<field>) to the port's
	// entry, so callers still on flat keys read v2 unchanged.
	entryOf map[string]string

	// version is the manifest's version: FormatVersion or FormatVersionPorts.
	version int
	// v2 is the manifest of a v2 archive; nil for v1.
	v2 *ManifestV2
}

// NewReader opens an archive. size must be the blob's exact length, which
// BlobReference.SizeBytes already carries, so no HEAD request is needed on this path.
func NewReader(r io.ReaderAt, size int64) (*Reader, error) {
	zr, err := zip.NewReader(r, size)
	if err != nil {
		return nil, fmt.Errorf("archive: open: %w", err)
	}

	a := &Reader{
		zr:      zr,
		byName:  make(map[string]*zip.File, len(zr.File)),
		arrays:  map[string]bool{},
		names:   make([]string, 0, len(zr.File)),
		entryOf: make(map[string]string, len(zr.File)),
	}
	for _, f := range zr.File {
		a.byName[f.Name] = f
	}

	// The manifest has to be read before the key set is built, because it is what says
	// which reserved entries are really payload keys under a generated name.
	if err := a.loadManifest(); err != nil {
		return nil, err
	}

	if a.v2 != nil {
		if err := a.indexPorts(); err != nil {
			return nil, err
		}
		return a, nil
	}

	for _, f := range zr.File {
		key, ok := a.keyForEntry(f.Name)
		if !ok {
			continue // format-internal, not payload
		}
		a.entryOf[key] = f.Name
		a.names = append(a.names, key)
	}
	sort.Strings(a.names)

	return a, nil
}

// indexPorts builds the flat-key view of a v2 archive from its manifest: each port with a single
// flat key (a field path with no Each step) is listed under <nodeId>-/<field>. The manifest names
// every entry; an entry it names that the directory lacks, or that is not STORED, is refused,
// because a reader that trusted it would answer with nothing or with compressed bytes.
func (a *Reader) indexPorts() error {
	seen := make(map[string]bool, len(a.v2.Entries))
	for _, e := range a.v2.Entries {
		f, ok := a.byName[e.Name]
		if !ok {
			return fmt.Errorf("archive: manifest names entry %q, which the archive does not hold", e.Name)
		}
		if f.Method != zip.Store {
			return fmt.Errorf("archive: entry %q uses method %d, not STORED", e.Name, f.Method)
		}
		want, err := PortEntryName(e.NodeID, e.Port)
		if err != nil {
			return fmt.Errorf("archive: manifest entry %q: %w", e.Name, err)
		}
		if want != e.Name {
			return fmt.Errorf("archive: manifest entry %q does not name node %s port %s", e.Name, e.NodeID, e.Port)
		}
		if seen[e.Name] {
			return fmt.Errorf("archive: manifest names entry %q twice", e.Name)
		}
		seen[e.Name] = true
		if key, ok := flatKeyOfPort(e.NodeID, e.Port); ok {
			a.entryOf[key] = e.Name
			a.names = append(a.names, key)
		}
	}
	sort.Strings(a.names)
	return nil
}

// keyForEntry maps a stored entry name back to the flat key it holds, reporting false for
// entries that belong to the format rather than the payload.
func (a *Reader) keyForEntry(entry string) (string, bool) {
	if !strings.HasPrefix(entry, ReservedPrefix) {
		return entry, true
	}
	if key, ok := a.manifest.Renames[entry]; ok {
		return key, true
	}
	return "", false
}

func (a *Reader) loadManifest() error {
	f, ok := a.byName[ManifestName]
	if !ok {
		// Tolerated rather than fatal. An archive with no manifest is readable — every
		// entry is still addressable by name — it just cannot answer "is this value an
		// array", so the fetch planner has to treat those mappings conservatively. That
		// degrades efficiency, never correctness.
		a.manifest = Manifest{Version: FormatVersion}
		return nil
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
	if head.Version > FormatVersionPorts {
		return fmt.Errorf("archive: manifest version %d is newer than supported version %d",
			head.Version, FormatVersionPorts)
	}
	if head.Version == FormatVersionPorts {
		var m ManifestV2
		if err := json.Unmarshal(body, &m); err != nil {
			return fmt.Errorf("archive: parse manifest: %w", err)
		}
		a.v2 = &m
		a.version = FormatVersionPorts
		a.manifest = Manifest{Version: FormatVersionPorts}
		return nil
	}
	if err := json.Unmarshal(body, &a.manifest); err != nil {
		return fmt.Errorf("archive: parse manifest: %w", err)
	}
	a.version = FormatVersion
	for _, name := range a.manifest.ArrayEntries {
		a.arrays[name] = true
	}
	return nil
}

// Version is the archive's format: FormatVersion (v1, flat keys) or FormatVersionPorts (v2, ports).
func (a *Reader) Version() int { return a.version }

// ManifestV2 returns a copy of a v2 archive's manifest, or false for a v1 archive.
func (a *Reader) ManifestV2() (ManifestV2, bool) {
	if a.v2 == nil {
		return ManifestV2{}, false
	}
	m := *a.v2
	m.Entries = append([]PortEntry(nil), a.v2.Entries...)
	return m, true
}

// portFile finds a port's entry in a v2 archive.
func (a *Reader) portFile(nodeID string, port paths.Path) (*zip.File, string, error) {
	if a.v2 == nil {
		return nil, "", fmt.Errorf("archive: a v%d archive has no ports", a.version)
	}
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

// Names returns every payload entry name — that is, every flat key in the file — in
// sorted order, with format-internal entries excluded. Answered from the central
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

// IsArray reports whether a key's value is a JSON array, from the manifest.
//
// This is the fact the "//" classification turns on and that an entry name cannot carry:
// such a mapping resolves from one key only when that key exists *and* holds an array,
// and otherwise degrades into a prefix scan needing every key of the node. A planner that
// cannot establish it must fetch conservatively.
//
// A v2 manifest does not record it (contract §7.2), so for a v2 archive this is always false
// and the planner fetches the node's ports whole: a node's ports are few, and the answer is
// never wrong, only less selective.
func (a *Reader) IsArray(key string) bool { return a.arrays[key] }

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

// Get returns one key's value bytes, verbatim as the writer stored them.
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

// Document re-materialises the archive as the flat JSON document it was built from. Used
// by the differential harness to assert the container swap is lossless.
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
