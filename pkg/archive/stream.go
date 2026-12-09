package archive

import (
	"archive/zip"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
	"github.com/wehubfusion/Icarus/pkg/fileref"
	"github.com/wehubfusion/Icarus/pkg/filestore"
)

// Stats describes what a write produced: the number of entries, the manifest not counted.
type Stats struct {
	EntryCount int
}

// entries is a v2 archive being written to a zip.Writer: entries in name order, then the manifest.
type entries struct {
	zw       *zip.Writer
	manifest ManifestV2
	last     string
	failed   error
}

func newEntries(w io.Writer, m ManifestV2) *entries {
	m.Version = FormatVersionPorts
	m.Entries = nil
	return &entries{zw: zip.NewWriter(w), manifest: m}
}

// add copies one entry. An entry whose name is not after the previous one is refused, so the
// archive's bytes stay deterministic.
func (w *entries) add(e PortEntry, value io.Reader) error {
	if w.failed != nil {
		return fmt.Errorf("archive: writer failed earlier: %w", w.failed)
	}
	switch e.Kind {
	case KindValue, KindFile, KindRecords:
	default:
		return fmt.Errorf("archive: entry kind %q is not value, file or records", e.Kind)
	}
	if w.last != "" && e.Name <= w.last {
		return fmt.Errorf("archive: entry %q added after %q; entries go in name order", e.Name, w.last)
	}
	if value == nil {
		return fmt.Errorf("archive: entry %q has no value", e.Name)
	}
	ew, err := w.zw.CreateHeader(&zip.FileHeader{Name: e.Name, Method: zip.Store})
	if err != nil {
		return w.fail(fmt.Errorf("archive: create entry %q: %w", e.Name, err))
	}
	n, err := io.Copy(ew, value)
	if err != nil {
		return w.fail(fmt.Errorf("archive: write entry %q: %w", e.Name, err))
	}
	w.last = e.Name
	e.Size = n
	w.manifest.Entries = append(w.manifest.Entries, e)
	return nil
}

func (w *entries) fail(err error) error {
	w.failed = err
	return err
}

// finish writes the manifest and the central directory.
func (w *entries) finish() error {
	if w.failed != nil {
		return fmt.Errorf("archive: writer failed earlier: %w", w.failed)
	}
	body, err := json.Marshal(w.manifest)
	if err != nil {
		return fmt.Errorf("archive: marshal manifest: %w", err)
	}
	ew, err := w.zw.CreateHeader(&zip.FileHeader{Name: ManifestName, Method: zip.Store})
	if err != nil {
		return fmt.Errorf("archive: create entry %q: %w", ManifestName, err)
	}
	if _, err := ew.Write(body); err != nil {
		return fmt.Errorf("archive: write entry %q: %w", ManifestName, err)
	}
	if err := w.zw.Close(); err != nil {
		return fmt.Errorf("archive: finalise: %w", err)
	}
	return nil
}

func portEntry(nodeID string, port paths.Path, kind string) (PortEntry, error) {
	name, err := PortEntryName(nodeID, port)
	if err != nil {
		return PortEntry{}, err
	}
	return PortEntry{Name: name, NodeID: nodeID, Port: port, Kind: kind}, nil
}

func keyEntry(nodeID, key, kind string) (PortEntry, error) {
	name, err := KeyEntryName(nodeID, key)
	if err != nil {
		return PortEntry{}, err
	}
	return PortEntry{Name: name, NodeID: nodeID, Port: paths.Root(), Key: key, Kind: kind}, nil
}

// StreamWriter writes a v2 archive straight to a filestore.Store: each entry is copied to the blob
// as it is added, so memory holds one copy buffer, not the archive. Entries are STORED, so a range in
// an entry is a range in the blob, and they are added in name order, so the same entries give the
// same bytes. Close writes the manifest last, then the central directory, so a reader's one tail read
// fetches both.
//
// Exactly one of Close and Abort must be called. After an error from AddPort or AddKey the writer is
// spent: call Abort.
type StreamWriter struct {
	file filestore.Writer
	w    *entries
	done bool
}

// NewStreamWriter starts a v2 archive at path in store. m names the segment and plan; its Version
// and Entries are the writer's to fill.
func NewStreamWriter(ctx context.Context, store filestore.Store, path string, m ManifestV2) (*StreamWriter, error) {
	if store == nil {
		return nil, fmt.Errorf("archive: a stream writer needs a store")
	}
	f, err := store.Create(ctx, path, ContentType, "")
	if err != nil {
		return nil, fmt.Errorf("archive: create %s: %w", path, err)
	}
	return &StreamWriter{file: f, w: newEntries(f, m)}, nil
}

// AddPort copies one port's value, its raw JSON bytes, into the archive as entry p/<nodeId>/<port>.
// kind is "value", "file" or "records". Entries, ports and keys together, go in name order
// (PortEntryName, KeyEntryName).
func (w *StreamWriter) AddPort(nodeID string, port paths.Path, kind string, value io.Reader) error {
	if w.done {
		return fmt.Errorf("archive: stream writer already closed")
	}
	e, err := portEntry(nodeID, port, kind)
	if err != nil {
		return err
	}
	return w.w.add(e, value)
}

// AddKey copies the value of a flat key no port names (FlatKeyPort) into the archive as a key entry,
// k/<nodeId>/<hash>, the key kept verbatim in the manifest.
func (w *StreamWriter) AddKey(nodeID, key, kind string, value io.Reader) error {
	if w.done {
		return fmt.Errorf("archive: stream writer already closed")
	}
	e, err := keyEntry(nodeID, key, kind)
	if err != nil {
		return err
	}
	return w.w.add(e, value)
}

// Close writes the manifest and the central directory and commits the blob. The returned FileRef
// carries the archive's true size. A failed upload fails Close, and nothing is committed.
func (w *StreamWriter) Close() (fileref.FileRef, Stats, error) {
	if w.done {
		return fileref.FileRef{}, Stats{}, fmt.Errorf("archive: stream writer already closed")
	}
	if err := w.w.finish(); err != nil {
		_ = w.Abort()
		return fileref.FileRef{}, Stats{}, err
	}
	w.done = true
	ref, err := w.file.Close()
	if err != nil {
		return fileref.FileRef{}, Stats{}, err
	}
	return ref, Stats{EntryCount: len(w.w.manifest.Entries)}, nil
}

// Abort discards the archive. It is safe after Close or a failed Close.
func (w *StreamWriter) Abort() error {
	if w.done {
		return nil
	}
	w.done = true
	return w.file.Abort()
}
