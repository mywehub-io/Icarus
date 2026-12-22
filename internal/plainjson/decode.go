package plainjson

import (
	"encoding/json"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// Decode decodes b as jsonnum.Unmarshal does: a number is a float64 when the float64 prints as the
// same text, and a json.Number otherwise. ok is false for anything it does not handle, including
// every invalid input; the caller then uses encoding/json. The value holds no part of b.
func Decode(b []byte) (v interface{}, ok bool) {
	d := decoder{b: b}
	return d.document()
}

// DecodeFloats is Decode with every number a float64, as json.Unmarshal gives it.
func DecodeFloats(b []byte) (v interface{}, ok bool) {
	d := decoder{b: b, floats: true}
	return d.document()
}

// DecodeRows decodes an array of objects (or nulls) as json.Unmarshal does into a
// []map[string]interface{}. ok is as in Decode.
func DecodeRows(b []byte) (rows []map[string]interface{}, ok bool) {
	d := decoder{b: b, floats: true}
	d.space()
	if !d.take('[') {
		return nil, false
	}
	rows = []map[string]interface{}{}
	d.space()
	if !d.take(']') {
		for {
			v, ok := d.value(1)
			if !ok {
				return nil, false
			}
			row, isObject := v.(map[string]interface{})
			if !isObject && v != nil {
				return nil, false
			}
			rows = append(rows, row)
			d.space()
			if d.take(']') {
				break
			}
			if !d.take(',') {
				return nil, false
			}
		}
	}
	return rows, d.atEnd()
}

// Members calls f with each member of the object b holds, in order: its name and its value's bytes as
// they stand in b. It reports false for anything it does not handle, including every invalid input,
// possibly after some calls. A repeated name is given each time.
func Members(b []byte, f func(name string, raw []byte)) bool {
	d := decoder{b: b}
	d.space()
	if !d.take('{') {
		return false
	}
	d.space()
	if d.take('}') {
		return d.atEnd()
	}
	for {
		d.space()
		name, ok := d.key()
		if !ok {
			return false
		}
		d.space()
		if !d.take(':') {
			return false
		}
		d.space()
		from := d.i
		if !d.skip(1) {
			return false
		}
		f(name, b[from:d.i:d.i])
		d.space()
		if d.take('}') {
			return d.atEnd()
		}
		if !d.take(',') {
			return false
		}
	}
}

// decoder reads one document.
type decoder struct {
	b      []byte
	i      int
	floats bool
	// keys shares the text of keys between the objects of a document, such as the rows of an array.
	// A key takes the place of any other that falls on its slot.
	keys [32]string
}

// maxSharedKey is the longest key shared.
const maxSharedKey = 64

func (d *decoder) document() (interface{}, bool) {
	v, ok := d.value(0)
	if !ok || !d.atEnd() {
		return nil, false
	}
	return v, true
}

func (d *decoder) atEnd() bool {
	d.space()
	return d.i == len(d.b)
}

func (d *decoder) take(c byte) bool {
	if d.i < len(d.b) && d.b[d.i] == c {
		d.i++
		return true
	}
	return false
}

func (d *decoder) space() {
	for d.i < len(d.b) {
		switch d.b[d.i] {
		case ' ', '\t', '\r', '\n':
			d.i++
		default:
			return
		}
	}
}

func (d *decoder) value(depth int) (interface{}, bool) {
	d.space()
	if d.i >= len(d.b) || depth > maxDepth {
		return nil, false
	}
	switch c := d.b[d.i]; {
	case c == '"':
		s, ok := d.str()
		if !ok {
			return nil, false
		}
		return s, true
	case c == '{':
		return d.object(depth)
	case c == '[':
		return d.array(depth)
	case c == '-' || (c >= '0' && c <= '9'):
		return d.number()
	case c == 't':
		return true, d.word("true")
	case c == 'f':
		return false, d.word("false")
	case c == 'n':
		return nil, d.word("null")
	}
	return nil, false
}

func (d *decoder) word(w string) bool {
	if len(d.b)-d.i < len(w) || string(d.b[d.i:d.i+len(w)]) != w {
		return false
	}
	d.i += len(w)
	return true
}

func (d *decoder) object(depth int) (interface{}, bool) {
	d.i++
	m := map[string]interface{}{}
	d.space()
	if d.take('}') {
		return m, true
	}
	for {
		d.space()
		k, ok := d.key()
		if !ok {
			return nil, false
		}
		d.space()
		if !d.take(':') {
			return nil, false
		}
		v, ok := d.value(depth + 1)
		if !ok {
			return nil, false
		}
		n := len(m)
		m[k] = v
		if len(m) == n {
			return nil, false // a repeated key is encoding/json's to settle
		}
		d.space()
		if d.take('}') {
			return m, true
		}
		if !d.take(',') {
			return nil, false
		}
	}
}

func (d *decoder) array(depth int) (interface{}, bool) {
	d.i++
	a := []interface{}{}
	d.space()
	if d.take(']') {
		return a, true
	}
	for {
		v, ok := d.value(depth + 1)
		if !ok {
			return nil, false
		}
		a = append(a, v)
		d.space()
		if d.take(']') {
			return a, true
		}
		if !d.take(',') {
			return nil, false
		}
	}
}

// skip reads a value without building it, refusing what value refuses, except that a repeated key
// inside it is not looked for: the caller keeps the bytes.
func (d *decoder) skip(depth int) bool {
	d.space()
	if d.i >= len(d.b) || depth > maxDepth {
		return false
	}
	switch c := d.b[d.i]; {
	case c == '"':
		return d.skipString()
	case c == '-' || (c >= '0' && c <= '9'):
		end := scanNumber(d.b, d.i)
		ok := end > d.i
		d.i = end
		return ok
	case c == 't':
		return d.word("true")
	case c == 'f':
		return d.word("false")
	case c == 'n':
		return d.word("null")
	case c == '[':
		d.i++
		d.space()
		if d.take(']') {
			return true
		}
		for {
			if !d.skip(depth + 1) {
				return false
			}
			d.space()
			if d.take(']') {
				return true
			}
			if !d.take(',') {
				return false
			}
		}
	case c == '{':
		d.i++
		d.space()
		if d.take('}') {
			return true
		}
		for {
			d.space()
			if !d.skipString() {
				return false
			}
			d.space()
			if !d.take(':') || !d.skip(depth+1) {
				return false
			}
			d.space()
			if d.take('}') {
				return true
			}
			if !d.take(',') {
				return false
			}
		}
	}
	return false
}

func (d *decoder) skipString() bool {
	tok, plain, ok := d.token()
	if !ok || plain {
		return ok
	}
	if !utf8.Valid(tok) {
		return false
	}
	for i := 0; i < len(tok); i++ {
		if tok[i] != '\\' {
			continue
		}
		i++ // token never ends on a lone backslash
		switch tok[i] {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		case 'u':
			if _, ok := hex4(tok[i+1:]); !ok {
				return false
			}
			i += 4
		default:
			return false
		}
	}
	return true
}

// token reads a string's bytes, between its quotes. plain is whether they are the string itself.
func (d *decoder) token() (tok []byte, plain, ok bool) {
	if !d.take('"') {
		return nil, false, false
	}
	start := d.i
	plain, ascii := true, true
	for i := start; i < len(d.b); i++ {
		switch c := d.b[i]; {
		case c == '"':
			d.i = i + 1
			tok = d.b[start:i]
			if !ascii && !utf8.Valid(tok) {
				plain = false
			}
			return tok, plain, true
		case c == '\\':
			plain = false
			i++
		case c < 0x20:
			return nil, false, false
		case c >= utf8.RuneSelf:
			ascii = false
		}
	}
	return nil, false, false
}

func (d *decoder) str() (string, bool) {
	from := d.i
	tok, plain, ok := d.token()
	if !ok {
		return "", false
	}
	if plain {
		return string(tok), true
	}
	if utf8.Valid(tok) {
		return unescape(tok)
	}
	var s string
	err := json.Unmarshal(d.b[from:d.i], &s)
	return s, err == nil
}

// unescape gives the text of a string of valid UTF-8 with escapes in it.
func unescape(tok []byte) (string, bool) {
	var few [128]byte
	out := few[:0]
	if len(tok) > len(few) {
		// Escapes only shrink a string, so this is enough.
		out = make([]byte, 0, len(tok))
	}
	start := 0
	for i := 0; i < len(tok); {
		if tok[i] != '\\' {
			i++
			continue
		}
		out = append(out, tok[start:i]...)
		c := tok[i+1] // token never ends on a lone backslash
		i += 2
		switch c {
		case '"', '\\', '/':
			out = append(out, c)
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			r, ok := hex4(tok[i:])
			if !ok {
				return "", false
			}
			i += 4
			if utf16.IsSurrogate(r) {
				// A pair is one character; half a pair is the replacement character.
				pair := rune(utf8.RuneError)
				if i+1 < len(tok) && tok[i] == '\\' && tok[i+1] == 'u' {
					if low, ok := hex4(tok[i+2:]); ok {
						pair = utf16.DecodeRune(r, low)
					}
				}
				if r = pair; r != utf8.RuneError {
					i += 6
				}
			}
			out = utf8.AppendRune(out, r)
		default:
			return "", false
		}
		start = i
	}
	return string(append(out, tok[start:]...)), true
}

func hex4(b []byte) (rune, bool) {
	if len(b) < 4 {
		return 0, false
	}
	var r rune
	for _, c := range b[:4] {
		switch {
		case c >= '0' && c <= '9':
			c -= '0'
		case c >= 'a' && c <= 'f':
			c -= 'a' - 10
		case c >= 'A' && c <= 'F':
			c -= 'A' - 10
		default:
			return 0, false
		}
		r = r<<4 | rune(c)
	}
	return r, true
}

func (d *decoder) key() (string, bool) {
	from := d.i
	tok, plain, ok := d.token()
	if !ok {
		return "", false
	}
	if !plain {
		d.i = from
		return d.str()
	}
	if len(tok) == 0 || len(tok) > maxSharedKey {
		return string(tok), true
	}
	slot := &d.keys[(len(tok)+int(tok[0])*3+int(tok[len(tok)-1])*7+int(tok[len(tok)/2])*5)%len(d.keys)]
	if *slot != string(tok) {
		*slot = string(tok)
	}
	return *slot, true
}

func (d *decoder) number() (interface{}, bool) {
	start := d.i
	end := scanNumber(d.b, start)
	if end == start {
		return nil, false
	}
	d.i = end
	tok := d.b[start:end]
	if n, ok := shortInt(tok); ok {
		return n, true
	}
	f, err := strconv.ParseFloat(string(tok), 64)
	if err != nil {
		return nil, false
	}
	if d.floats {
		return f, true
	}
	var tmp [32]byte
	if string(AppendFloat(tmp[:0], f)) == string(tok) {
		return f, true
	}
	return json.Number(tok), true
}

// shortInt reads an integer of up to 15 characters, which a float64 holds exactly and prints as the
// same text. It leaves -0 to the caller.
func shortInt[T string | []byte](tok T) (float64, bool) {
	if len(tok) == 0 || len(tok) > 15 {
		return 0, false
	}
	i := 0
	if tok[0] == '-' {
		if len(tok) == 1 || tok[1] == '0' {
			return 0, false
		}
		i = 1
	}
	if tok[i] == '0' && len(tok) > 1 {
		return 0, false
	}
	n := int64(0)
	for ; i < len(tok); i++ {
		c := tok[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	if tok[0] == '-' {
		n = -n
	}
	return float64(n), true
}

// ExactFloat parses the number s and reports whether the float64 is written back as exactly s, and
// whether s is within the float64 range at all.
func ExactFloat(s string) (f float64, exact, inRange bool) {
	if n, ok := shortInt(s); ok {
		return n, true, true
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false, false
	}
	var buf [32]byte
	return f, string(AppendFloat(buf[:0], f)) == s, true
}

// scanNumber returns where the JSON number at i ends, or i when there is none.
func scanNumber[T string | []byte](b T, i int) int {
	start := i
	if i < len(b) && b[i] == '-' {
		i++
	}
	if i < len(b) && b[i] == '0' {
		i++
	} else {
		from := i
		if i = digits(b, from); i == from {
			return start
		}
	}
	if i < len(b) && b[i] == '.' {
		from := i + 1
		if i = digits(b, from); i == from {
			return start
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		from := i
		if i = digits(b, from); i == from {
			return start
		}
	}
	return i
}

func digits[T string | []byte](b T, i int) int {
	for i < len(b) && b[i] >= '0' && b[i] <= '9' {
		i++
	}
	return i
}
