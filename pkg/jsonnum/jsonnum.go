// Package jsonnum decodes JSON numbers exactly.
//
// encoding/json decodes every number into interface{} as a float64, so 9007199254740993 reads back
// as 9007199254740992 and 7.50 comes back as 7.5. A node output travels between nodes as JSON, and
// each hop that decodes it that way can change a value the producer wrote. This package applies one
// rule instead: a decoded number is a float64 when the float64 holds it exactly and encoding/json
// prints that float64 back as the same text; otherwise it is a json.Number holding the original
// text. Most numbers (42, -1, 0.5, 1.25) keep today's Go type, so code that switches on float64
// sees no change, and the numbers a float64 would change travel as text and marshal back byte for
// byte.
//
// The comparison is on text, not on value, because the archive promises bytes. It uses the text
// json.Marshal gives for the float64, which is the text a re-marshal would write: 1e+20 and
// 100000000000000000000 are the same float64, but only the second is what json.Marshal prints, so
// only that one stays a float64.
//
// Exactness holds between nodes (archive, resolver, records, JSON operations). A JavaScript or
// JSONata node computes in float64 by its language's definition, and Float64 is the way such code
// reads a number of either kind.
package jsonnum

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/wehubfusion/Icarus/internal/plainjson"
)

// Unmarshal decodes b like json.Unmarshal into interface{}, except that a number the float64 cannot
// carry exactly (integers beyond ±2^53, decimals whose shortest float text differs from the source,
// for example "7.50" or "0.1000000000000000055511") stays a json.Number with its original text.
//
// Every input json.Unmarshal refuses is refused with json.Unmarshal's own error, including a number
// outside the float64 range (1e400), so a caller's error handling and messages do not change.
func Unmarshal(b []byte, v *interface{}) error {
	if v == nil {
		return json.Unmarshal(b, v)
	}
	if out, ok := plainjson.Decode(b); ok {
		*v = out
		return nil
	}
	return unmarshalStd(b, v)
}

// unmarshalStd is Unmarshal with encoding/json, for what plainjson leaves to it: an input to refuse,
// a repeated key, very deep nesting.
func unmarshalStd(b []byte, v *interface{}) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var out interface{}
	if err := dec.Decode(&out); err != nil {
		return unmarshalError(b, err)
	}
	if len(bytes.TrimLeft(b[dec.InputOffset():], " \t\r\n")) != 0 {
		return unmarshalError(b, errors.New("jsonnum: data after the top-level value"))
	}
	out, ok := normalise(out, true)
	if !ok {
		return unmarshalError(b, errors.New("jsonnum: number out of range"))
	}
	*v = out
	return nil
}

// Marshal is json.Marshal, without its reflection for the values Unmarshal gives (maps, lists,
// strings, numbers, booleans and nil).
func Marshal(v interface{}) ([]byte, error) { return plainjson.Marshal(v) }

// unmarshalError is the error json.Unmarshal gives for b, so a refusal reads exactly as it did
// before this package. fallback is used only if json.Unmarshal unexpectedly accepts b.
func unmarshalError(b []byte, fallback error) error {
	var discard interface{}
	if err := json.Unmarshal(b, &discard); err != nil {
		return err
	}
	return fallback
}

// Normalise applies the same rule to a value decoded with UseNumber: each json.Number becomes a
// float64 when that is exact, and stays a json.Number otherwise. Maps and slices are rewritten in
// place and returned. A number outside the float64 range stays a json.Number: there is no error to
// return, and its text is still exact.
func Normalise(v interface{}) interface{} {
	out, _ := normalise(v, false)
	return out
}

// normalise rewrites v in place. With strict set it stops and reports false at a number outside the
// float64 range, as json.Unmarshal would refuse it.
func normalise(v interface{}, strict bool) (interface{}, bool) {
	switch t := v.(type) {
	case json.Number:
		f, exact, inRange := plainjson.ExactFloat(string(t))
		if !inRange && strict {
			return v, false
		}
		if exact {
			return f, true
		}
		return t, true
	case map[string]interface{}:
		for k, x := range t {
			n, changed, ok := normaliseItem(x, strict)
			if !ok {
				return v, false
			}
			if changed {
				t[k] = n
			}
		}
		return t, true
	case []interface{}:
		for i, x := range t {
			n, changed, ok := normaliseItem(x, strict)
			if !ok {
				return v, false
			}
			if changed {
				t[i] = n
			}
		}
		return t, true
	default:
		return v, true
	}
}

// normaliseItem is normalise for an item of a map or list. changed is whether the item must be stored
// again: only a number is, as a map or list inside is rewritten in place.
func normaliseItem(x interface{}, strict bool) (n interface{}, changed, ok bool) {
	switch x.(type) {
	case json.Number, map[string]interface{}, []interface{}:
		n, ok = normalise(x, strict)
		_, changed = n.(float64)
		return n, changed, ok
	}
	return x, false, true
}

// Float64 reads a number of either kind, for code that compares or does arithmetic. It accepts a
// float64, a json.Number, and the Go integer and float types a value built in memory can hold. A
// json.Number that does not parse, or is outside the float64 range, gives false.
func Float64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case json.Number:
		f, err := strconv.ParseFloat(string(n), 64)
		if err != nil {
			return 0, false
		}
		return f, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	default:
		return 0, false
	}
}
