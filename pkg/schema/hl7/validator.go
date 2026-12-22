package hl7

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wehubfusion/Icarus/pkg/schema/hl7/datatypes"
)

// ValidateMatchResult runs field-level validation on matched segments.
func ValidateMatchResult(match MatchResult, msg *Message, collectAll bool, reg *datatypes.Registry) []ValidationError {
	version := ""
	if msg != nil {
		version = strings.TrimSpace(msg.Get("MSH-12"))
	}
	v := fieldValidator{msg: msg, types: typesOf(reg, version)}

	// Count how many times each segment name appears in match.Matched so we can
	// include an instance suffix (e.g. "DG1[2]-6") whenever a segment repeats.
	// A single-occurrence segment keeps the plain name ("DG1-6") for backward compat.
	segCount := make(map[string]int)
	for _, m := range match.Matched {
		if m.Segment != nil {
			segCount[m.Segment.Name]++
		}
	}
	segInstance := make(map[string]int) // running per-name counter during iteration

	for _, m := range match.Matched {
		if m.Segment == nil || m.SchemaDef == nil {
			continue
		}
		name := m.Segment.Name
		segInstance[name]++
		instance := segInstance[name]
		total := segCount[name]

		// The path is "SEG" for a single-occurrence segment and "SEG[N]" for a repeated one,
		// matching the path style used by CEL violation paths.
		at := position{segment: name}
		if total > 1 {
			at.instance = instance
		}

		var fields []fieldPlan
		maxFieldNum := 0
		if m.plan != nil && m.plan.def == m.SchemaDef {
			fields, maxFieldNum = m.plan.fields, m.plan.maxFieldNum
		} else {
			fields, maxFieldNum = planFields(m.SchemaDef.Fields)
		}
		for fi := range fields {
			v.validateField(m.Segment, &fields[fi], at)
			if !collectAll && len(v.errs) > 0 {
				return v.errs[:1:1]
			}
		}
		for fn := maxFieldNum + 1; fn <= len(m.Segment.Fields); fn++ {
			f, ok := m.Segment.FieldAt(fn)
			if !ok || isFieldEffectivelyEmpty(f) {
				continue
			}
			at.field = fn
			v.fail(at, "segment has more fields than schema allows", "HL7_EXTRA_FIELD")
			if !collectAll {
				return v.errs
			}
		}
	}
	return v.errs
}

// fieldValidator checks the fields of one message, collecting what is wrong with them.
type fieldValidator struct {
	msg   *Message
	types *typeTable
	errs  []ValidationError
}

func (v *fieldValidator) fail(at position, message, code string) {
	v.errs = append(v.errs, ValidationError{Path: at.String(), Message: message, Code: code})
}

func isFieldEffectivelyEmpty(f Field) bool {
	for _, rep := range f.Repetitions {
		if repetitionHasNonEmptyValue(rep) {
			return false
		}
	}
	return true
}

func repetitionHasNonEmptyValue(rep Repetition) bool {
	for _, c := range rep.Components {
		for _, sc := range c.Subcomponents {
			if sc.Value != "" {
				return true
			}
		}
	}
	return false
}

// validateField checks one field of a segment, whose position but for the field is at.
func (v *fieldValidator) validateField(seg *Segment, p *fieldPlan, at position) {
	at.field = p.num
	f, ok := seg.FieldAt(p.num)
	if !ok {
		if p.required {
			v.fail(at, "required field missing", "HL7_MISSING_REQUIRED")
		}
		return
	}
	if p.notUsed && !isFieldEffectivelyEmpty(f) {
		v.fail(at, "field must not be present or must be empty (X/W)", "HL7_NOT_USED")
	}
	if p.required && isFieldEffectivelyEmpty(f) {
		v.fail(at, "required field must be non-empty", "HL7_REQUIRED")
	}
	if p.maxRep > 0 && len(f.Repetitions) > p.maxRep {
		v.fail(at, fmt.Sprintf("field has %d repetitions, max allowed is %s", len(f.Repetitions), p.def.Rpt), "HL7_REPETITION_VIOLATION")
	}
	// MSH-2 encoding length is message-defined (4 or 5 chars); skip schema length check.
	isMSH2 := at.segment == "MSH" && at.instance == 0 && p.num == 2
	if maxLen := p.def.Length; maxLen > 0 && !isMSH2 {
		for ri := range f.Repetitions {
			rep := &f.Repetitions[ri]
			if maxTextLen(rep) <= maxLen {
				continue
			}
			// Use message-specific delimiters when joining components, not the default '^'.
			val := truncateAtMarker(repetitionStringWithDelimiters(*rep, v.msg), v.msg)
			if n := utf8.RuneCountInString(val); n > maxLen {
				v.fail(at.repeat(ri, len(f.Repetitions)), fmt.Sprintf("length %d exceeds maximum %d", n, maxLen), "HL7_LENGTH")
			}
		}
	}
	for ri := range f.Repetitions {
		v.validateDataType(p.dataType, &f.Repetitions[ri], at.repeat(ri, len(f.Repetitions)))
	}
}

// repeat is the position of the field's repetition i of n, which is named only when there are several.
func (p position) repeat(i, n int) position {
	if n > 1 {
		p.rep = i + 1
	}
	return p
}

// maxTextLen is at least the number of characters in the repetition's text, found without joining it.
func maxTextLen(rep *Repetition) int {
	n := 0
	for i := range rep.Components {
		n++ // the separator before the next component
		for _, sc := range rep.Components[i].Subcomponents {
			n += 1 + len(sc.Value)
		}
	}
	return n
}

func parseFieldNumberFromPosition(position string) int {
	position = strings.TrimSpace(position)
	for _, sep := range []string{"-", "."} {
		if i := strings.LastIndex(position, sep); i >= 0 && i+1 < len(position) {
			tail := strings.TrimSpace(position[i+1:])
			// Compound forms like "PID-3.1" have a component suffix after the field
			// number. Strip it so Atoi sees just "3", not "3.1" (which would fail).
			if dot := strings.IndexByte(tail, '.'); dot >= 0 {
				tail = tail[:dot]
			}
			n, err := strconv.Atoi(tail)
			if err != nil || n <= 0 {
				continue // try next separator
			}
			return n
		}
	}
	n, _ := strconv.Atoi(position)
	return n
}

// truncateAtMarker removes content at and after the truncation delimiter from val.
// This implements the HL7 v2.7+ rule: content after '#' (or the configured truncation
// character) was intentionally shortened by the sender and must not be counted for
// length-conformance checks. If no truncation delimiter is configured, val is returned as-is.
func truncateAtMarker(val string, msg *Message) string {
	if msg == nil || msg.Delimiters.Truncation == 0 {
		return val
	}
	if idx := strings.IndexByte(val, msg.Delimiters.Truncation); idx >= 0 {
		return val[:idx]
	}
	return val
}

func parseComponentNumberFromPosition(position string) int {
	i := strings.LastIndex(position, ".")
	if i >= 0 && i+1 < len(position) {
		n, _ := strconv.Atoi(strings.TrimSpace(position[i+1:]))
		return n
	}
	n, _ := strconv.Atoi(position)
	return n
}
