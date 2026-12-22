package hl7

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var (
	ErrEmptyMessage      = errors.New("hl7: empty message")
	ErrInvalidMSH        = errors.New("hl7: message must start with MSH segment")
	ErrInvalidDelimiters = errors.New("hl7: invalid or missing delimiters in MSH segment")
	ErrMessageTooLarge   = errors.New("hl7: message exceeds maximum allowed size")
	ErrTooManySegments   = errors.New("hl7: message contains too many segments")
)

const (
	// maxMessageBytes is the hard size limit for a single HL7 v2 message.
	// Real-world HL7 v2 messages are rarely larger than a few hundred KB; 10 MB is a
	// generous upper bound that still prevents unbounded memory allocation on malformed input.
	maxMessageBytes = 10 * 1024 * 1024 // 10 MB

	// maxSegments is the maximum number of segments allowed in a single message.
	// This prevents a degenerate input from creating millions of Segment structs.
	maxSegments = 5_000
)

var bomUTF8 = []byte{0xEF, 0xBB, 0xBF}

func Tokenize(raw []byte) (Delimiters, []string, error) {
	if len(raw) > maxMessageBytes {
		return Delimiters{}, nil, ErrMessageTooLarge
	}
	s := string(raw)
	s = strings.ReplaceAll(s, "\r\n", "\r")
	s = strings.ReplaceAll(s, "\n", "\r")
	if len(s) >= 3 && s[0] == bomUTF8[0] && s[1] == bomUTF8[1] && s[2] == bomUTF8[2] {
		s = s[3:]
	}
	s = strings.TrimLeft(s, " \t\r\n")
	for len(s) > 0 && (s[len(s)-1] == '\r' || s[len(s)-1] == '\n' || s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	if len(s) == 0 {
		return Delimiters{}, nil, ErrEmptyMessage
	}
	if len(s) < 8 || s[0:3] != "MSH" {
		return Delimiters{}, nil, ErrInvalidMSH
	}
	d, err := parseDelimiters(s)
	if err != nil {
		return Delimiters{}, nil, err
	}
	out := make([]string, 0, strings.Count(s, "\r")+1)
	for more := true; more; {
		var seg string
		seg, s, more = strings.Cut(s, "\r")
		seg = strings.TrimLeft(seg, " \t")
		if seg != "" {
			out = append(out, seg)
		}
	}
	return d, out, nil
}

// ParseMessage parses raw HL7 message bytes into a Message.
func ParseMessage(raw []byte) (*Message, error) {
	d, segStrs, err := Tokenize(raw)
	if err != nil {
		return nil, err
	}
	return ParseMessageWithDelimiters(d, segStrs)
}

// ParseMessageWithDelimiters builds a Message from already-tokenized delimiters and segment strings.
func ParseMessageWithDelimiters(d Delimiters, segStrs []string) (*Message, error) {
	if len(segStrs) > maxSegments {
		return nil, ErrTooManySegments
	}
	msg := &Message{Delimiters: d}
	if len(segStrs) > 0 {
		msg.Segments = make([]Segment, 0, len(segStrs))
	}
	parts := newPartStore(segStrs, d)
	for _, segStr := range segStrs {
		seg, err := parts.parseSegment(segStr)
		if err != nil {
			return nil, fmt.Errorf("hl7: parse segment: %w", err)
		}
		msg.Segments = append(msg.Segments, seg)
	}
	if len(msg.Segments) > 0 {
		msg.CharacterSet = msg.Get("MSH-18")
	}
	return msg, nil
}

func parseDelimiters(data string) (Delimiters, error) {
	if len(data) < 8 {
		return Delimiters{}, ErrInvalidDelimiters
	}
	d := Delimiters{
		Field:        data[3],
		Component:    data[4],
		Repetition:   data[5],
		Escape:       data[6],
		Subcomponent: data[7],
	}
	if len(data) >= 9 && data[8] != d.Field {
		d.Truncation = data[8]
	}
	// All delimiter characters must be distinct per HL7 §2.5.1.
	chars := []struct {
		name  string
		value byte
	}{
		{"field", d.Field},
		{"component", d.Component},
		{"repetition", d.Repetition},
		{"escape", d.Escape},
		{"subcomponent", d.Subcomponent},
	}
	if d.Truncation != 0 {
		chars = append(chars, struct {
			name  string
			value byte
		}{"truncation", d.Truncation})
	}
	for i, c := range chars {
		for _, prev := range chars[:i] {
			if prev.value == c.value {
				return Delimiters{}, fmt.Errorf("hl7: delimiter %q (0x%02X) used for both %s and %s", c.value, c.value, prev.name, c.name)
			}
		}
	}
	return d, nil
}

// partStore holds the parts of one message's segments. A message has thousands of parts, nearly all of
// them lists of one, so each kind is cut from one array sized for the message instead of allocated
// on its own. Every list has the capacity of its length, so appending to one never reaches the next.
type partStore struct {
	d      Delimiters
	fields []Field
	reps   []Repetition
	comps  []Component
	subs   []Subcomponent
}

// newPartStore makes room for the segments' parts: each delimiter starts at most one more part of its
// kind and of the kinds inside it.
func newPartStore(segStrs []string, d Delimiters) *partStore {
	fields := len(segStrs) + 2 // the first field of each, and MSH's two that are not split
	reps, comps, subs := 0, 0, 0
	for _, s := range segStrs {
		fields += strings.Count(s, string(d.Field))
		reps += countByte(s, d.Repetition)
		comps += countByte(s, d.Component)
		subs += countByte(s, d.Subcomponent)
	}
	reps += fields
	comps += reps
	subs += comps
	return &partStore{
		d:      d,
		fields: make([]Field, 0, fields),
		reps:   make([]Repetition, 0, reps),
		comps:  make([]Component, 0, comps),
		subs:   make([]Subcomponent, 0, subs),
	}
}

func countByte(s string, c byte) int {
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] == c {
			n++
		}
	}
	return n
}

// take cuts a list of n zero values from store, which is replaced if it has no room left.
func take[T any](store *[]T, n int) []T {
	at := len(*store)
	if cap(*store)-at < n {
		*store, at = make([]T, 0, max(n, 64)), 0
	}
	*store = (*store)[:at+n]
	return (*store)[at : at+n : at+n]
}

func (p *partStore) parseSegment(segStr string) (Segment, error) {
	if len(segStr) < 3 {
		return Segment{}, fmt.Errorf("segment too short: length %d", len(segStr)) // the content is not echoed: it is message data
	}
	seg := Segment{Name: segStr[0:3]}
	if seg.Name == "MSH" {
		return p.parseMSHSegment(segStr), nil
	}
	if len(segStr) <= 3 {
		return seg, nil
	}
	seg.Fields = p.parseFields(segStr[4:], nil)
	return seg, nil
}

func (p *partStore) parseMSHSegment(segStr string) Segment {
	var encChars string
	if p.d.HasTruncation() {
		encChars = p.d.EncodingCharactersWithTruncation()
	} else {
		encChars = p.d.EncodingCharacters()
	}
	// MSH-1 and MSH-2 are the delimiters themselves, so they are not split.
	first := []Field{p.scalarField(string(p.d.Field)), p.scalarField(encChars)}
	headerLen := 4 + len(encChars)
	if len(segStr) > headerLen {
		first = p.parseFields(segStr[headerLen+1:], first)
	}
	return Segment{Name: "MSH", Fields: first}
}

// parseFields gives the fields of s after those in first.
func (p *partStore) parseFields(s string, first []Field) []Field {
	sep := string(p.d.Field)
	fields := take(&p.fields, len(first)+strings.Count(s, sep)+1)
	copy(fields, first)
	for i := len(first); i < len(fields); i++ {
		var fieldStr string
		fieldStr, s, _ = strings.Cut(s, sep)
		fields[i] = p.parseField(fieldStr)
	}
	return fields
}

// scalarField is a field holding value as it stands.
func (p *partStore) scalarField(value string) Field {
	subs := take(&p.subs, 1)
	subs[0].Value = value
	comps := take(&p.comps, 1)
	comps[0].Subcomponents = subs
	reps := take(&p.reps, 1)
	reps[0].Components = comps
	return Field{Repetitions: reps}
}

func (p *partStore) parseField(s string) Field {
	if s == "" {
		return p.scalarField("")
	}
	reps := take(&p.reps, p.pieces(s, p.d.Repetition))
	for i := range reps {
		end := p.pieceEnd(s, p.d.Repetition)
		reps[i] = p.parseRepetition(s[:end])
		s = s[min(end+1, len(s)):]
	}
	return Field{Repetitions: reps}
}

func (p *partStore) parseRepetition(s string) Repetition {
	comps := take(&p.comps, p.pieces(s, p.d.Component))
	for i := range comps {
		end := p.pieceEnd(s, p.d.Component)
		comps[i] = p.parseComponent(s[:end])
		s = s[min(end+1, len(s)):]
	}
	return Repetition{Components: comps}
}

func (p *partStore) parseComponent(s string) Component {
	subs := take(&p.subs, p.pieces(s, p.d.Subcomponent))
	for i := range subs {
		end := p.pieceEnd(s, p.d.Subcomponent)
		subs[i].Value = unescape(s[:end], p.d)
		s = s[min(end+1, len(s)):]
	}
	return Component{Subcomponents: subs}
}

// pieces is how many pieces delim splits s into (see pieceEnd).
func (p *partStore) pieces(s string, delim byte) int {
	n := 1
	for end := p.pieceEnd(s, delim); end < len(s); end = p.pieceEnd(s, delim) {
		n++
		s = s[end+1:]
	}
	return n
}

// pieceEnd is where the first piece of s ends: at delim, or at the end of s. A delimiter right after an
// escape character is part of the escape sequence, which runs to the next escape character or delim.
func (p *partStore) pieceEnd(s string, delim byte) int {
	for i := 0; i < len(s); {
		switch {
		case s[i] == p.d.Escape && i+1 < len(s):
			i += 2
			for i < len(s) && s[i] != p.d.Escape && s[i] != delim {
				i++
			}
			if i < len(s) && s[i] == p.d.Escape {
				i++
			}
		case s[i] == delim:
			return i
		default:
			i++
		}
	}
	return len(s)
}

func unescape(s string, d Delimiters) string {
	if !strings.ContainsRune(s, rune(d.Escape)) {
		return s
	}
	var result strings.Builder
	esc := string(d.Escape)
	i := 0
	for i < len(s) {
		if s[i] == d.Escape {
			end := strings.Index(s[i+1:], esc)
			if end == -1 {
				result.WriteByte(s[i])
				i++
				continue
			}
			seq := s[i+1 : i+1+end]
			if replacement, ok := decodeEscapeSequence(seq, d); ok {
				result.WriteString(replacement)
				i = i + 1 + end + 1
			} else {
				result.WriteByte(s[i])
				i++
			}
		} else {
			result.WriteByte(s[i])
			i++
		}
	}
	return result.String()
}

func decodeEscapeSequence(seq string, d Delimiters) (string, bool) {
	switch seq {
	case "F":
		return string(d.Field), true
	case "S":
		return string(d.Component), true
	case "T":
		return string(d.Subcomponent), true
	case "R":
		return string(d.Repetition), true
	case "E":
		return string(d.Escape), true
	case ".br", ".sp":
		return "\n", true
	case ".ce", ".sk", ".fi", ".nf", ".in", ".ti", "H", "N":
		// Formatting hints (highlight on/off, etc.) — strip to empty.
		return "", true
	case "C", "M":
		// Single-char \C\ / \M\ charset markers with no identifier — strip.
		return "", true
	default:
		if len(seq) >= 2 && (seq[0] == 'X' || seq[0] == 'x') {
			return decodeHexSequence(seq[1:]), true
		}
		if len(seq) >= 3 && seq[0] == '.' {
			if strings.HasPrefix(seq, ".sp") {
				if n, err := strconv.Atoi(seq[3:]); err == nil && n > 0 {
					return strings.Repeat("\n", n), true
				}
				return "\n", true
			}
			if strings.HasPrefix(seq, ".in") {
				return "", true
			}
		}
		// \Cxxx\ and \Mxxx\ introduce character-set switches. We do not have
		// charset support, so the escape sequence is preserved verbatim in the
		// output rather than being stripped. Callers that need proper charset
		// handling should detect the leading 'C'/'M' and process accordingly.
		if len(seq) >= 2 && (seq[0] == 'C' || seq[0] == 'M') {
			return string(d.Escape) + seq + string(d.Escape), true
		}
		// \Zxxx\ are vendor/site-defined custom escape sequences (HL7 §2.7).
		// They have no standard interpretation, so they are preserved verbatim.
		if len(seq) >= 2 && (seq[0] == 'Z' || seq[0] == 'z') {
			return string(d.Escape) + seq + string(d.Escape), true
		}
	}
	return "", false
}

func decodeHexSequence(hexStr string) string {
	if val, err := strconv.ParseInt(hexStr, 16, 32); err == nil {
		return string(rune(val))
	}
	var result strings.Builder
	for i := 0; i+1 < len(hexStr); i += 2 {
		if val, err := strconv.ParseInt(hexStr[i:i+2], 16, 32); err == nil {
			result.WriteByte(byte(val))
		}
	}
	return result.String()
}
