package archive

import (
	"encoding/json"
	"strconv"

	"github.com/wehubfusion/Icarus/internal/plainjson"
	"github.com/wehubfusion/Icarus/pkg/execspec/paths"
)

// Every archive has a manifest, and most archives are a few KB, so its JSON is a good part of the
// work of writing and opening one. It is written and read here without reflection: the bytes are
// json.Marshal's, and a manifest laid out in any other way is read by encoding/json.

// appendManifest appends m as json.Marshal encodes it.
func appendManifest(b []byte, m *ManifestV2) []byte {
	b = append(b, `{"version":`...)
	b = strconv.AppendInt(b, int64(m.Version), 10)
	b = append(b, `,"segmentId":`...)
	b = plainjson.AppendString(b, m.SegmentID)
	b = append(b, `,"planHash":`...)
	b = plainjson.AppendString(b, m.PlanHash)
	b = append(b, `,"entries":`...)
	if m.Entries == nil {
		return append(b, "null}"...)
	}
	b = append(b, '[')
	for i := range m.Entries {
		e := &m.Entries[i]
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, `{"name":`...)
		b = plainjson.AppendString(b, e.Name)
		b = append(b, `,"nodeId":`...)
		b = plainjson.AppendString(b, e.NodeID)
		b = append(b, `,"port":{"steps":`...)
		b = appendSteps(b, e.Port.Steps)
		if e.Key != "" {
			b = append(b, `},"key":`...)
			b = plainjson.AppendString(b, e.Key)
			b = append(b, `,"size":`...)
		} else {
			b = append(b, `},"size":`...)
		}
		b = strconv.AppendInt(b, e.Size, 10)
		b = append(b, `,"kind":`...)
		b = plainjson.AppendString(b, e.Kind)
		b = append(b, '}')
	}
	return append(b, "]}"...)
}

func appendSteps(b []byte, steps []paths.Step) []byte {
	if steps == nil {
		return append(b, "null"...)
	}
	b = append(b, '[')
	for i, s := range steps {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '{')
		if s.Field != "" {
			b = append(b, `"f":`...)
			b = plainjson.AppendString(b, s.Field)
			if s.Each {
				b = append(b, ',')
			}
		}
		if s.Each {
			b = append(b, `"e":true`...)
		}
		b = append(b, '}')
	}
	return append(b, ']')
}

// parseManifest is json.Unmarshal of a manifest.
func parseManifest(body []byte) (ManifestV2, error) {
	if m, ok := readManifest(body); ok {
		return m, nil
	}
	var m ManifestV2
	err := json.Unmarshal(body, &m)
	return m, err
}

// readManifest reads a manifest laid out as appendManifest writes it.
func readManifest(body []byte) (m ManifestV2, ok bool) {
	c := plainjson.NewCursor(body)
	version, ok := int64(0), c.Literal(`{"version":`)
	if ok {
		version, ok = c.Int()
	}
	if ok = ok && c.Literal(`,"segmentId":`); ok {
		m.SegmentID, ok = c.Text()
	}
	if ok = ok && c.Literal(`,"planHash":`); ok {
		m.PlanHash, ok = c.Text()
	}
	if !ok || !c.Literal(`,"entries":`) {
		return ManifestV2{}, false
	}
	m.Version = int(version)
	if c.Literal("null}") {
		return m, c.AtEnd()
	}
	if !c.Literal("[") {
		return ManifestV2{}, false
	}
	m.Entries = []PortEntry{}
	if c.Literal("]}") {
		return m, c.AtEnd()
	}
	for {
		var e PortEntry
		if e, ok = readEntry(&c); !ok {
			return ManifestV2{}, false
		}
		m.Entries = append(m.Entries, e)
		if c.Literal("]}") {
			return m, c.AtEnd()
		}
		if !c.Literal(",") {
			return ManifestV2{}, false
		}
	}
}

func readEntry(c *plainjson.Cursor) (e PortEntry, ok bool) {
	if ok = c.Literal(`{"name":`); ok {
		e.Name, ok = c.Text()
	}
	if ok = ok && c.Literal(`,"nodeId":`); ok {
		e.NodeID, ok = c.SharedText()
	}
	if ok = ok && c.Literal(`,"port":{"steps":[`); ok {
		e.Port.Steps, ok = readSteps(c)
	}
	if !ok || !c.Literal("},") {
		return e, false
	}
	if c.Literal(`"key":`) {
		if e.Key, ok = c.Text(); !ok || !c.Literal(",") {
			return e, false
		}
	}
	if ok = c.Literal(`"size":`); ok {
		e.Size, ok = c.Int()
	}
	if ok = ok && c.Literal(`,"kind":`); ok {
		e.Kind, ok = c.SharedText()
	}
	return e, ok && c.Literal("}")
}

// readSteps reads a path's steps, whose "[" has been read.
func readSteps(c *plainjson.Cursor) ([]paths.Step, bool) {
	if c.Literal("]") {
		return []paths.Step{}, true
	}
	var few [8]paths.Step
	steps := few[:0]
	for {
		var s paths.Step
		if c.Literal(`{"e":true}`) {
			s.Each = true
		} else {
			ok := c.Literal(`{"f":`)
			if ok {
				s.Field, ok = c.SharedText()
			}
			if !ok || !c.Literal("}") {
				return nil, false
			}
		}
		steps = append(steps, s)
		if c.Literal("]") {
			return append(make([]paths.Step, 0, len(steps)), steps...), true
		}
		if !c.Literal(",") {
			return nil, false
		}
	}
}
