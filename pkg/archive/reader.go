package archive

import (
	"archive/zip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"strings"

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
	r      io.ReaderAt
	size   int64
	files  []*zip.File
	byName map[string]int // an entry's place in files
	names  []string

	// entryOf maps a flat key to the entry holding it: a port's flat key (<nodeId>-/<field>) to the
	// port's entry, and a key entry's key to the key entry, so callers on flat keys read every entry.
	entryOf map[string]*zip.File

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
		r:       r,
		size:    size,
		files:   zr.File,
		byName:  make(map[string]int, len(zr.File)),
		names:   make([]string, 0, len(zr.File)),
		entryOf: make(map[string]*zip.File, len(zr.File)),
	}
	for i, f := range zr.File {
		a.byName[f.Name] = i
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
	seen := make([]bool, len(a.files))
	for i := range a.v2.Entries {
		e := &a.v2.Entries[i]
		at, ok := a.byName[e.Name]
		if !ok {
			return fmt.Errorf("archive: manifest names entry %q, which the archive does not hold", e.Name)
		}
		f := a.files[at]
		if f.Method != zip.Store {
			return fmt.Errorf("archive: entry %q uses method %d, not STORED", e.Name, f.Method)
		}
		key, hasKey, err := e.checkName()
		if err != nil {
			return err
		}
		if seen[at] {
			return fmt.Errorf("archive: manifest names entry %q twice", e.Name)
		}
		seen[at] = true
		if !hasKey {
			continue
		}
		if _, dup := a.entryOf[key]; dup {
			return fmt.Errorf("archive: flat key %q is held by two entries", key)
		}
		a.entryOf[key] = f
		a.names = append(a.names, key)
	}
	sort.Strings(a.names)
	return nil
}

// checkName checks that the entry's name is the one of its node and port or key, and gives the flat
// key it holds, if it has one.
func (e *PortEntry) checkName() (key string, hasKey bool, err error) {
	if text, ok := e.fieldPortText(); ok {
		return e.NodeID + "-" + text, true, nil
	}
	var want string
	if e.Key != "" {
		want, err = KeyEntryName(e.NodeID, e.Key)
		key, hasKey = e.Key, true
	} else {
		want, err = PortEntryName(e.NodeID, e.Port)
		key, hasKey = flatKeyOfPort(e.NodeID, e.Port)
	}
	if err != nil {
		return "", false, fmt.Errorf("archive: manifest entry %q: %w", e.Name, err)
	}
	if want != e.Name {
		return "", false, fmt.Errorf("archive: manifest entry %q does not name node %s port %s key %q", e.Name, e.NodeID, e.Port, e.Key)
	}
	return key, hasKey, nil
}

// fieldPortText is the port's path text as the entry's name holds it. ok is false unless the name is
// the right one for a port of field steps only, which most entries are.
func (e *PortEntry) fieldPortText() (text string, ok bool) {
	rest, ok := strings.CutPrefix(e.Name, PortEntryPrefix)
	if !ok || e.Key != "" || e.Port.IsRoot() || checkNodeID(e.NodeID) != nil {
		return "", false
	}
	if text, ok = strings.CutPrefix(rest, e.NodeID); !ok {
		return "", false
	}
	rest = text
	for _, s := range e.Port.Steps {
		if s.Each || s.Field == "" || s.Field[0] == '$' || strings.ContainsAny(s.Field, "/[]") {
			return "", false
		}
		if rest, ok = strings.CutPrefix(rest, "/"); !ok {
			return "", false
		}
		if rest, ok = strings.CutPrefix(rest, s.Field); !ok {
			return "", false
		}
	}
	return text, rest == ""
}

func (a *Reader) loadManifest() error {
	at, ok := a.byName[ManifestName]
	if !ok {
		// Archive v1 could hold no manifest; v2 always does.
		return fmt.Errorf("%w: it has no manifest", ErrV1)
	}
	body, err := a.readFile(a.files[at], nil)
	if err != nil {
		return fmt.Errorf("archive: read manifest: %w", err)
	}
	m, manifestErr := parseManifest(body)
	if manifestErr == nil && m.Version == FormatVersionPorts {
		a.v2 = m
		return nil
	}
	// The version is judged first: it says which manifest shape the rest of the body has.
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
	return fmt.Errorf("archive: parse manifest: %w", manifestErr)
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
	for i := range a.v2.Entries {
		if a.v2.Entries[i].Name == name {
			return a.files[a.byName[name]], name, nil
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
	body, err := a.readFile(f, nil)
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
	f, ok := a.entryOf[key]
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
	f, ok := a.entryOf[key]
	if !ok {
		return 0, 0, fmt.Errorf("archive: entry %q not found", key)
	}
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
	f, ok := a.entryOf[key]
	if !ok {
		return nil, fmt.Errorf("archive: entry %q not found", key)
	}
	return a.readFile(f, nil)
}

// Flat materialises the named keys into the flat map the resolver's extraction code
// consumes. Names that are absent are skipped rather than erroring: a mapping naming a
// key the producer never wrote is routine, and turning it into a failure would break runs
// that succeed today.
func (a *Reader) Flat(keys []string) (map[string]interface{}, error) {
	out := make(map[string]interface{}, len(keys))
	// The bytes are only decoded, so every small entry is read into the same buffer.
	var scratch []byte
	for _, key := range keys {
		f, ok := a.entryOf[key]
		if !ok {
			continue
		}
		if f.UncompressedSize64 <= maxScratch && scratch == nil {
			scratch = make([]byte, 0, a.scratchSize(keys))
		}
		body, err := a.readFile(f, scratch)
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
		body, err := a.readFile(a.entryOf[key], nil)
		if err != nil {
			return nil, fmt.Errorf("archive: read entry %q: %w", key, err)
		}
		flat[key] = json.RawMessage(body)
	}
	return json.Marshal(flat)
}

// descriptorBytes is the length of the data descriptor after an entry: its signature, the CRC-32 and
// the two sizes.
const descriptorBytes = 16

// maxScratch is the largest entry Flat reads into its shared buffer.
const maxScratch = 64 << 10

// scratchSize is the room the largest of the keys' entries needs, among those up to maxScratch.
func (a *Reader) scratchSize(keys []string) uint64 {
	var n uint64
	for _, key := range keys {
		if f := a.entryOf[key]; f != nil && f.UncompressedSize64 <= maxScratch {
			n = max(n, f.UncompressedSize64)
		}
	}
	return n + descriptorBytes
}

// readFile reads an entry's bytes, into buf when they fit.
func (a *Reader) readFile(f *zip.File, buf []byte) ([]byte, error) {
	if body, ok := a.readStored(f, buf[:0]); ok {
		return body, nil
	}
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

// readStored reads an entry as this package writes it, STORED with a data descriptor after it, in
// one read of its known length, and checks its CRC-32. It reports false for anything else,
// including a failed read, which archive/zip then reads and judges.
func (a *Reader) readStored(f *zip.File, buf []byte) ([]byte, bool) {
	size := f.UncompressedSize64
	if f.Method != zip.Store || f.Flags&0x8 == 0 || f.CompressedSize64 != size || strings.HasSuffix(f.Name, "/") ||
		a.size < descriptorBytes || size > uint64(a.size)-descriptorBytes {
		return nil, false
	}
	offset, err := f.DataOffset()
	if err != nil {
		return nil, false
	}
	n := int(size)
	if cap(buf) < n+descriptorBytes {
		buf = make([]byte, n+descriptorBytes)
	}
	buf = buf[:n+descriptorBytes]
	if read, _ := a.r.ReadAt(buf, offset); read != len(buf) {
		return nil, false
	}
	body, descriptor := buf[:n:n], buf[n:]
	if string(descriptor[:4]) != "PK\x07\x08" || binary.LittleEndian.Uint32(descriptor[4:]) != f.CRC32 ||
		crc32.ChecksumIEEE(body) != f.CRC32 {
		return nil, false
	}
	return body, true
}
