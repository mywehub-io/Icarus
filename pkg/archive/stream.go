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

// StreamWriter writes a v2 archive straight to a filestore.Store (contract §7.5): each entry is
// copied to the blob as it is added, so memory holds one copy buffer, not the archive. Entries are
// STORED, so a range in an entry is a range in the blob, and they are added in name order, so the
// same ports give the same bytes. Close writes the manifest last, then the central directory, so a
// reader's one tail read fetches both.
//
// Exactly one of Close and Abort must be called. After an error from AddPort the writer is spent:
// call Abort.
type StreamWriter struct {
	file     filestore.Writer
	zw       *zip.Writer
	manifest ManifestV2
	last     string
	failed   error
	done     bool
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
	m.Version = FormatVersionPorts
	m.Entries = nil
	return &StreamWriter{file: f, zw: zip.NewWriter(f), manifest: m}, nil
}

// AddPort copies one port's value, its raw JSON bytes, into the archive as entry p/<nodeId>/<port>.
// A port whose name is not after the previous one is refused, so the archive's bytes stay
// deterministic. kind is "value", "file" or "records".
func (w *StreamWriter) AddPort(nodeID string, port paths.Path, kind string, value io.Reader) error {
	if w.done {
		return fmt.Errorf("archive: stream writer already closed")
	}
	if w.failed != nil {
		return fmt.Errorf("archive: stream writer failed earlier: %w", w.failed)
	}
	switch kind {
	case KindValue, KindFile, KindRecords:
	default:
		return fmt.Errorf("archive: port kind %q is not value, file or records", kind)
	}
	name, err := PortEntryName(nodeID, port)
	if err != nil {
		return err
	}
	if w.last != "" && name <= w.last {
		return fmt.Errorf("archive: entry %q added after %q; entries go in name order", name, w.last)
	}
	if value == nil {
		return fmt.Errorf("archive: entry %q has no value", name)
	}
	ew, err := w.zw.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
	if err != nil {
		return w.fail(fmt.Errorf("archive: create entry %q: %w", name, err))
	}
	n, err := io.Copy(ew, value)
	if err != nil {
		return w.fail(fmt.Errorf("archive: write entry %q: %w", name, err))
	}
	w.last = name
	w.manifest.Entries = append(w.manifest.Entries, PortEntry{
		Name: name, NodeID: nodeID, Port: port, Size: n, Kind: kind,
	})
	return nil
}

func (w *StreamWriter) fail(err error) error {
	w.failed = err
	return err
}

// Close writes the manifest and the central directory and commits the blob. The returned FileRef
// carries the archive's true size. A failed upload fails Close, and nothing is committed.
func (w *StreamWriter) Close() (fileref.FileRef, Stats, error) {
	if w.done {
		return fileref.FileRef{}, Stats{}, fmt.Errorf("archive: stream writer already closed")
	}
	if w.failed != nil {
		_ = w.Abort()
		return fileref.FileRef{}, Stats{}, fmt.Errorf("archive: stream writer failed earlier: %w", w.failed)
	}
	body, err := json.Marshal(w.manifest)
	if err != nil {
		_ = w.Abort()
		return fileref.FileRef{}, Stats{}, fmt.Errorf("archive: marshal manifest: %w", err)
	}
	if err := writeEntry(w.zw, ManifestName, body); err != nil {
		_ = w.Abort()
		return fileref.FileRef{}, Stats{}, err
	}
	if err := w.zw.Close(); err != nil {
		_ = w.Abort()
		return fileref.FileRef{}, Stats{}, fmt.Errorf("archive: finalise: %w", err)
	}
	w.done = true
	ref, err := w.file.Close()
	if err != nil {
		return fileref.FileRef{}, Stats{}, err
	}
	return ref, Stats{EntryCount: len(w.manifest.Entries)}, nil
}

// Abort discards the archive. It is safe after Close or a failed Close.
func (w *StreamWriter) Abort() error {
	if w.done {
		return nil
	}
	w.done = true
	return w.file.Abort()
}
