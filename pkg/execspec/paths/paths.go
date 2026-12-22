// Package paths is the compiled form of a mapping path (Olympus/docs/architecture/shared-contracts.md "Compiled paths").
// Zeus compiles every mapping once at publish; the segment engine never parses path text.
package paths

import (
	"errors"
	"fmt"
	"strings"
)

// Path is a compiled mapping path. No steps is the whole value, today's "/".
type Path struct {
	Steps []Step `json:"steps"`
}

// Step is one step of a path: an object field, or every item of a list.
type Step struct {
	Field string `json:"f,omitempty"` // any string: "/", "[", "]" carry no meaning here
	Each  bool   `json:"e,omitempty"`
}

// itemPlaceholder is today's primitive array element marker ("/codes/$item").
const itemPlaceholder = "$item"

// ErrNotWritable is returned for a path that today's text cannot write unambiguously.
var ErrNotWritable = errors.New("path cannot be written unambiguously")

// Root is the whole value.
func Root() Path { return Path{Steps: []Step{}} }

// Fields builds a path of field steps.
func Fields(names ...string) Path {
	s := make([]Step, len(names))
	for i, n := range names {
		s[i] = Step{Field: n}
	}
	return Path{Steps: s}
}

// ListLevels is the number of Each steps.
func (p Path) ListLevels() int {
	n := 0
	for _, s := range p.Steps {
		if s.Each {
			n++
		}
	}
	return n
}

// IsRoot reports whether the path is the whole value.
func (p Path) IsRoot() bool { return len(p.Steps) == 0 }

// Parse compiles today's mapping text. The leading "/" is optional, as today's resolver
// trims it. An empty step ("//" inside, or a trailing "/") and a "$item" step are Each; every
// other step is a field. A field that Format cannot write back is refused: one holding "[" or "]",
// or starting with "$" (other than "$item").
func Parse(s string) (Path, error) {
	t := strings.TrimPrefix(s, "/")
	if t == "" {
		return Root(), nil
	}
	steps := make([]Step, 0, strings.Count(t, "/")+1)
	for more := true; more; {
		var part string
		part, t, more = strings.Cut(t, "/")
		switch {
		case part == "" || part == itemPlaceholder:
			steps = append(steps, Step{Each: true})
		case strings.ContainsAny(part, "[]") || strings.HasPrefix(part, "$"):
			return Path{}, fmt.Errorf("%w: %q has the field %q", ErrNotWritable, s, part)
		default:
			steps = append(steps, Step{Field: part})
		}
	}
	return Path{Steps: steps}, nil
}

// MustParse is Parse that panics, for tests and constants.
func MustParse(s string) Path {
	p, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return p
}

// Format writes the path in today's syntax: "/" then the steps joined by "/", an Each as an
// empty step, so "//" inside and a trailing "/" at the end. The whole value is "/". A lone Each
// is written "/$item", since "/" is the whole value. A field that is empty, holds "/", "[" or "]",
// or starts with "$" is refused with ErrNotWritable.
func (p Path) Format() (string, error) {
	if len(p.Steps) == 0 {
		return "/", nil
	}
	if len(p.Steps) == 1 && p.Steps[0].Each {
		return "/" + itemPlaceholder, nil
	}
	size := 0
	for _, s := range p.Steps {
		size += 1 + len(s.Field)
	}
	var b strings.Builder
	b.Grow(size)
	for _, s := range p.Steps {
		b.WriteByte('/')
		if s.Each {
			if s.Field != "" {
				return "", fmt.Errorf("%w: a step is both a field (%q) and Each", ErrNotWritable, s.Field)
			}
			continue
		}
		if s.Field == "" || strings.ContainsAny(s.Field, "/[]") || strings.HasPrefix(s.Field, "$") {
			return "", fmt.Errorf("%w: the field %q", ErrNotWritable, s.Field)
		}
		b.WriteString(s.Field)
	}
	return b.String(), nil
}

// String is Format, for logs and messages. A path Format refuses is written with each field
// quoted, so it never reads as a valid path.
func (p Path) String() string {
	if s, err := p.Format(); err == nil {
		return s
	}
	parts := make([]string, len(p.Steps))
	for i, s := range p.Steps {
		if s.Each {
			parts[i] = "*"
		} else {
			parts[i] = fmt.Sprintf("%q", s.Field)
		}
	}
	return "!" + strings.Join(parts, ".")
}

// Equal reports whether two paths have the same steps.
func (p Path) Equal(o Path) bool {
	if len(p.Steps) != len(o.Steps) {
		return false
	}
	for i := range p.Steps {
		if p.Steps[i] != o.Steps[i] {
			return false
		}
	}
	return true
}
