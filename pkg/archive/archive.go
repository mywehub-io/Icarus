// Package archive implements the directly addressable container that carries node outputs in the
// Zeus to Elysium handoff: archive v2 (FormatVersionPorts), one STORED ZIP entry per node output port.
//
// A port entry is named p/<nodeId>/<port> and holds the port's JSON value byte for byte. A flat key
// that no port path names exactly (a value written per iteration, "rows[0]/name"; a node's whole value
// written as one key, "<nodeId>-/"; a field name the path text cannot write back) is held as a key
// entry, k/<nodeId>/<hash>, whose manifest entry carries the key verbatim. Either way the reader's
// flat view gives back the same flat keys and the same value bytes the node produced.
//
// Entries are never compressed. An uncompressed entry occupies a contiguous byte range of
// the blob, so a range within the entry is a range within the blob and a consumer can
// fetch one field without moving the rest. Deflate would forfeit that, since a deflate
// stream cannot be seeked into.
//
// Numbers are read exactly. Reader.Flat decodes each value with jsonnum.Unmarshal, so a number
// is a float64 only when the float64 marshals back to the text that was written; any other
// number (9007199254740993, 7.50, 0.1000000000000000055511) is a json.Number holding that text.
// Marshalling a value Flat returned gives back the entry's bytes for every number.
//
// Archive v1 (one entry per flat key, named by the key) is no longer written or read: a reader
// refuses it with ErrV1.
package archive

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

const (
	// ManifestName is the entry holding the manifest, the archive's last entry.
	ManifestName = "_wehub/manifest.json"

	// Extension and ContentType are what a result blob written in this format uses.
	Extension   = ".zip"
	ContentType = "application/zip"
)

// ErrV1 is returned for an archive v1 (no manifest, or a manifest of version 1): it is no longer
// read. A result written before archive v2 expires with its retention; it is never migrated.
var ErrV1 = errors.New("archive: archive v1 is no longer read")

// IsArchive reports whether data begins with the ZIP local file header signature.
//
// The resolver tells a result archive from the plain JSON of an offloaded consumer graph by its
// bytes, not by the blob's name.
func IsArchive(data []byte) bool {
	return len(data) >= 4 && data[0] == 'P' && data[1] == 'K' && data[2] == 0x03 && data[3] == 0x04
}

// decodeFlat parses a flat output document into its flat keys, keeping each value's bytes exactly
// as they appeared so they can be stored verbatim.
func decodeFlat(doc []byte) (map[string]json.RawMessage, error) {
	if len(bytes.TrimSpace(doc)) == 0 {
		return map[string]json.RawMessage{}, nil
	}
	var flat map[string]json.RawMessage
	if err := json.Unmarshal(doc, &flat); err != nil {
		return nil, fmt.Errorf("archive: payload is not a flat JSON object: %w", err)
	}
	return flat, nil
}
