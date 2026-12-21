// Package plainjson encodes and decodes the plain values JSON data is made of (maps, lists, strings,
// numbers, booleans and null) without encoding/json's reflection.
//
// It never decides anything encoding/json would decide differently. Whatever it does not handle
// itself (another Go type, an input it would have to refuse) it reports, and the caller uses
// encoding/json, so an error is always encoding/json's.
package plainjson

import (
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"sync"
	"unicode/utf8"
)

// maxDepth is the nesting handled here; anything deeper goes to encoding/json, which finds cycles
// and enforces its own limit.
const maxDepth = 200

// scratch holds the buffers values are encoded into, so a value costs one allocation of its exact
// size, not every step of a growing slice.
var scratch = sync.Pool{New: func() interface{} { return new([]byte) }}

// maxScratch is the largest buffer kept, so one large document does not stay in memory.
const maxScratch = 64 << 10

// Marshal is json.Marshal.
func Marshal(v interface{}) ([]byte, error) {
	buf := scratch.Get().(*[]byte)
	b, ok := Append((*buf)[:0], v)
	if !ok {
		scratch.Put(buf)
		return json.Marshal(v)
	}
	return release(buf, b), nil
}

// MarshalRows is json.Marshal of rows.
func MarshalRows(rows []map[string]interface{}) ([]byte, error) {
	if rows == nil {
		return []byte("null"), nil
	}
	buf := scratch.Get().(*[]byte)
	b := append((*buf)[:0], '[')
	for i, row := range rows {
		if i > 0 {
			b = append(b, ',')
		}
		var ok bool
		if b, ok = Append(b, row); !ok {
			scratch.Put(buf)
			return json.Marshal(rows)
		}
	}
	return release(buf, append(b, ']')), nil
}

// Scratch lends f an empty buffer for the call. f returns it as it grew, and keeps nothing of it.
func Scratch(f func(buf []byte) []byte) {
	buf := scratch.Get().(*[]byte)
	if b := f((*buf)[:0]); cap(b) <= maxScratch {
		*buf = b
	}
	scratch.Put(buf)
}

// release returns b, encoded into buf, as a slice the caller owns, and gives buf back to the pool.
func release(buf *[]byte, b []byte) []byte {
	if cap(b) > maxScratch {
		scratch.Put(buf)
		return b
	}
	out := append(make([]byte, 0, len(b)), b...)
	*buf = b
	scratch.Put(buf)
	return out
}

// Append appends v as json.Marshal encodes it. It reports false for a value it does not handle; buf
// is then lost.
func Append(buf []byte, v interface{}) ([]byte, bool) { return appendValue(buf, v, 0) }

func appendValue(buf []byte, v interface{}, depth int) ([]byte, bool) {
	if depth > maxDepth {
		return nil, false
	}
	switch t := v.(type) {
	case nil:
		return append(buf, "null"...), true
	case string:
		return AppendString(buf, t), true
	case bool:
		return strconv.AppendBool(buf, t), true
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return nil, false
		}
		return AppendFloat(buf, t), true
	case int:
		return strconv.AppendInt(buf, int64(t), 10), true
	case int64:
		return strconv.AppendInt(buf, t, 10), true
	case int32:
		return strconv.AppendInt(buf, int64(t), 10), true
	case json.Number:
		if end := scanNumber(string(t), 0); end != len(t) || end == 0 {
			return nil, false
		}
		return append(buf, t...), true
	case []interface{}:
		if t == nil {
			return append(buf, "null"...), true
		}
		buf = append(buf, '[')
		for i, x := range t {
			if i > 0 {
				buf = append(buf, ',')
			}
			var ok bool
			if buf, ok = appendValue(buf, x, depth+1); !ok {
				return nil, false
			}
		}
		return append(buf, ']'), true
	case map[string]interface{}:
		if t == nil {
			return append(buf, "null"...), true
		}
		var few [16]string
		keys := few[:0]
		if len(t) > len(few) {
			keys = make([]string, 0, len(t))
		}
		for k := range t {
			keys = append(keys, k)
		}
		SortStrings(keys)
		buf = append(buf, '{')
		for i, k := range keys {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = append(AppendString(buf, k), ':')
			var ok bool
			if buf, ok = appendValue(buf, t[k], depth+1); !ok {
				return nil, false
			}
		}
		return append(buf, '}'), true
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, false
	}
	return append(buf, b...), true
}

// SortStrings sorts s. A few strings are sorted without the interface value sort.Strings needs,
// which would put the caller's array on the heap.
func SortStrings(s []string) {
	if len(s) > 16 {
		sort.Strings(s)
		return
	}
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// AppendString appends s as json.Marshal encodes it.
func AppendString(buf []byte, s string) []byte {
	const hex = "0123456789abcdef"
	from := len(buf)
	buf = append(buf, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
				i++
				continue
			}
			buf = append(buf, s[start:i]...)
			switch c {
			case '"', '\\':
				buf = append(buf, '\\', c)
			case '\b':
				buf = append(buf, '\\', 'b')
			case '\f':
				buf = append(buf, '\\', 'f')
			case '\n':
				buf = append(buf, '\\', 'n')
			case '\r':
				buf = append(buf, '\\', 'r')
			case '\t':
				buf = append(buf, '\\', 't')
			default:
				buf = append(buf, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			// How invalid UTF-8 is written differs between Go versions.
			b, _ := json.Marshal(s)
			return append(buf[:from], b...)
		}
		if r == '\u2028' || r == '\u2029' {
			buf = append(buf, s[start:i]...)
			buf = append(buf, '\\', 'u', '2', '0', '2', hex[r&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	return append(append(buf, s[start:]...), '"')
}

// AppendFloat appends f, which must be finite, as encoding/json writes a float64 (encode.go
// floatEncoder): the shortest text, in 'f' form unless the magnitude is below 1e-6 or at least 1e21,
// where it uses 'e' form with a leading zero dropped from a negative exponent (1e-7, not 1e-07).
func AppendFloat(buf []byte, f float64) []byte {
	abs := math.Abs(f)
	if abs < 1<<53 && f == math.Trunc(f) && (f != 0 || !math.Signbit(f)) {
		return strconv.AppendInt(buf, int64(f), 10)
	}
	format := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	buf = strconv.AppendFloat(buf, f, format, -1, 64)
	if format == 'e' {
		if n := len(buf); n >= 4 && buf[n-4] == 'e' && buf[n-3] == '-' && buf[n-2] == '0' {
			buf[n-2] = buf[n-1]
			buf = buf[:n-1]
		}
	}
	return buf
}
