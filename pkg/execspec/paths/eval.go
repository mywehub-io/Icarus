package paths

import (
	"errors"
	"fmt"
)

// ErrHasEach is returned by Get and Set for a path with an Each step: plan v3 holds no repeating
// mapping (Olympus/docs/services/elysium/segment-rules.md rule 14.13), and loop paths are not read here.
var ErrHasEach = errors.New("path has an Each step")

// Get reads the value at a path of field steps, descending only through objects
// (map[string]any), as today's GetNestedValue does. It returns false when a field is missing or a
// step meets something that is not an object. A field present with a nil value returns (nil, true).
// A path with an Each step returns (nil, false); use ListLevels to tell it apart beforehand.
func Get(v any, p Path) (any, bool) {
	cur := v
	for _, s := range p.Steps {
		if s.Each {
			return nil, false
		}
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, ok := m[s.Field]
		if !ok {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

// Set writes val at a path of field steps under dst, making the objects on the way. Writing the
// whole value (no steps) merges val's fields into dst when val is an object and is refused
// otherwise. A step that meets a value that is not an object is refused rather than overwritten.
func Set(dst map[string]any, p Path, val any) error {
	if dst == nil {
		return errors.New("paths: Set into a nil map")
	}
	if len(p.Steps) == 0 {
		m, ok := val.(map[string]any)
		if !ok {
			return fmt.Errorf("paths: the whole value can only be set from an object, got %T", val)
		}
		for k, v := range m {
			dst[k] = v
		}
		return nil
	}
	cur := dst
	for i, s := range p.Steps {
		if s.Each {
			return fmt.Errorf("paths: Set %s: %w", p, ErrHasEach)
		}
		if i == len(p.Steps)-1 {
			cur[s.Field] = val
			return nil
		}
		next, ok := cur[s.Field]
		if !ok || next == nil {
			m := map[string]any{}
			cur[s.Field] = m
			cur = m
			continue
		}
		m, ok := next.(map[string]any)
		if !ok {
			return fmt.Errorf("paths: Set %s: %q holds %T, not an object", p, s.Field, next)
		}
		cur = m
	}
	return nil
}
