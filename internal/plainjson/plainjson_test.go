package plainjson

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

var seeds = []string{
	``, ` `, `null`, `true`, `false`, `tru`, `nullx`, `"a"`, `"a`, `{}`, `[]`, `[1,]`, `{"a":1,}`, `{"a" 1}`, `{"a":1}x`, ` {"a" : [ 1 , 2 ] } `,
	`0`, `-0`, `00`, `01`, `-`, `-01`, `1.`, `.5`, `1e`, `1e5`, `1E+2`, `1e-7`, `1e-07`, `1e21`, `1e400`, `-1e400`, `7.50`, `0.1`, `123456789012345`, `-123456789012345`,
	`9007199254740993`, `999999999999999999999`, `100000000000000000000`, `0.000001`, `0.0000001`, `-12`, `-1.5`,
	`{"a":1,"a":2}`, `{"a":{"x":1},"a":{"y":2}}`, `{"a":{"x":1,"x":2}}`, `"\u00e9\n\"\\\/\b\f\r\t"`, `"\ud83d\ude00"`, `"\ud83d"`, `"\ud83d\u0041"`, `"\ud83d\ud83d\ude00"`, `"\ude00\ud83d"`,
	`"\ud83dx"`, `"\ud83d\n"`, `"\ud83d\u12"`, `"\ufffd"`, `"\ud83d\ufffd"`, `"\u12"`, `"\u00zz"`, `"\x"`, `"\`, `"\"`, "\"\x01\"", "\"\\\x01\"", "\"\xff\"", "\"\\n\xff\"", "\"\\u00\xe9\xe9\"", "{\"\xff\":1}", `{"\u0061":1,"a":2}`,
	"\"é<>&\u2028\u2029\"", `{"":1}`, `[[[[]]]]`, `{"a":[{"b":null},{"b":7.10}]}`, "\"\x7f\"", "[1\x00]", `[{"a":1},null,{}]`, `[{"a":1},2]`, `[null]`, `[{"a":1.50}] `,
	`{"n-/a":"x\r\n","n-/b": {"k" : [1, 2.50]} ,"n-/c":null}`,
}

func sameErr(a, b error) bool {
	return (a == nil) == (b == nil) && (a == nil || a.Error() == b.Error())
}

// check requires every decoder, when it takes in, to give what encoding/json gives.
func check(t *testing.T, in []byte) {
	t.Helper()
	orig := bytes.Clone(in)
	var want interface{}
	err := json.Unmarshal(in, &want)
	got, ok := DecodeFloats(in)
	if ok && (err != nil || !reflect.DeepEqual(got, want)) {
		t.Fatalf("%q: DecodeFloats gave %#v, want %#v (%v)", in, got, want, err)
	}
	exact, ok := Decode(in)
	if ok {
		if err != nil {
			t.Fatalf("%q: Decode took what encoding/json refuses: %v", in, err)
		}
		checkEncode(t, exact)
	}

	var wantRows []map[string]interface{}
	err = json.Unmarshal(in, &wantRows)
	rows, ok := DecodeRows(in)
	if ok {
		if err != nil || !reflect.DeepEqual(rows, wantRows) {
			t.Fatalf("%q: DecodeRows gave %#v, want %#v (%v)", in, rows, wantRows, err)
		}
		a, errA := json.Marshal(rows)
		b, errB := MarshalRows(rows)
		if !sameErr(errA, errB) || !bytes.Equal(a, b) {
			t.Fatalf("%q: MarshalRows gave %s, want %s", in, b, a)
		}
	}

	var wantRaw map[string]json.RawMessage
	err = json.Unmarshal(in, &wantRaw)
	raw := map[string]json.RawMessage{}
	if Members(in, func(name string, v []byte) { raw[name] = v }) {
		if err != nil || len(raw) != len(wantRaw) {
			t.Fatalf("%q: Members gave %q, want %q (%v)", in, raw, wantRaw, err)
		}
		for k, v := range wantRaw {
			if !bytes.Equal(raw[k], v) {
				t.Fatalf("%q: Members gave %q, want %q", in, raw, wantRaw)
			}
		}
	}
	if !bytes.Equal(in, orig) {
		t.Fatalf("%q was changed to %q", orig, in)
	}
}

func checkEncode(t *testing.T, v interface{}) {
	t.Helper()
	want, wantErr := json.Marshal(v)
	got, gotErr := Marshal(v)
	if !sameErr(wantErr, gotErr) || !bytes.Equal(got, want) {
		t.Fatalf("%#v:\n got %s (%v)\nwant %s (%v)", v, got, gotErr, want, wantErr)
	}
}

func TestDecodeMatchesEncodingJSON(t *testing.T) {
	for _, s := range seeds {
		check(t, []byte(s))
	}
	check(t, []byte(strings.Repeat("[", 300)+strings.Repeat("]", 300)))
	check(t, []byte(strings.Repeat("[", 10050)+strings.Repeat("]", 10050)))
	check(t, []byte(`"`+strings.Repeat(`line\r\n`, 100)+`"`))
}

// The plain documents a caller sends must not need encoding/json.
func TestDecodeTakesPlainDocuments(t *testing.T) {
	in := []byte(`{"a":[{"b":null,"c":7.10},{"b":true}],"d":"x\ry\ud83d\ude00é"}`)
	if _, ok := Decode(in); !ok {
		t.Error("Decode refused it")
	}
	if !Members(in, func(string, []byte) {}) {
		t.Error("Members refused it")
	}
	if _, ok := DecodeRows([]byte(`[{"a":1},null]`)); !ok {
		t.Error("DecodeRows refused it")
	}
}

func FuzzDecodeMatchesEncodingJSON(f *testing.F) {
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(check)
}

func FuzzMarshalMatchesEncodingJSON(f *testing.F) {
	f.Add("k", "a<b>&\u2028\xff\x00\b\f\r\n\t\"\\", 1.5, int64(3))
	f.Fuzz(func(t *testing.T, k, s string, x float64, n int64) {
		checkEncode(t, map[string]interface{}{k: s, s: x, "n": n, "l": []interface{}{x, s, nil, json.Number(s)}})
		checkEncode(t, map[string]interface{}{k: s, s: x})
	})
}

func TestMarshalMatchesEncodingJSON(t *testing.T) {
	cycle := map[string]interface{}{}
	cycle["self"] = cycle
	wide := map[string]interface{}{}
	for _, c := range "qwertyuiopasdfghjklzxcvbnm" {
		wide[string(c)] = string(c)
	}
	for _, v := range []interface{}{
		nil, "", 0.0, math.Copysign(0, -1), 1e20, 1e21, 1e-6, 1e-7, -2.5, float64(1 << 53), float64(1<<53 + 2), math.MaxFloat64, math.SmallestNonzeroFloat64,
		math.NaN(), math.Inf(1), []interface{}{math.NaN()}, 5, int32(-5), int64(math.MinInt64), uint8(3), float32(0.1), true,
		json.Number("1.50"), json.Number(""), json.Number("x"), map[string]interface{}(nil), []interface{}(nil), []interface{}{}, map[string]interface{}{},
		[]byte("bytes"), []string{"a<b"}, map[string]string{"b": "<", "a": "é"}, time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC),
		map[string]interface{}{"t": struct {
			A string `json:"a"`
		}{"<x>"}}, map[string]interface{}{"c": make(chan int)}, cycle, wide,
		[]interface{}{json.RawMessage(` { "a" : "<" } `)}, []interface{}{json.RawMessage(`{`)}, strings.Repeat("x", 70<<10),
	} {
		checkEncode(t, v)
	}
	for _, rows := range [][]map[string]interface{}{nil, {}, {nil}, {{"a": 1.5}, {}}, {{"a": math.NaN()}}} {
		want, wantErr := json.Marshal(rows)
		got, gotErr := MarshalRows(rows)
		if !sameErr(wantErr, gotErr) || !bytes.Equal(got, want) {
			t.Errorf("%v: got %s (%v), want %s (%v)", rows, got, gotErr, want, wantErr)
		}
	}
}

func TestDecodeKeepsNothingOfTheInput(t *testing.T) {
	const doc = `{"key":"value","esc":"a\nb","n":7.50}`
	in := []byte(doc)
	first, ok := Decode(in)
	if !ok {
		t.Fatal("not decoded")
	}
	copy(in, bytes.Repeat([]byte("x"), len(in)))
	if second, _ := Decode([]byte(doc)); !reflect.DeepEqual(first, second) {
		t.Fatalf("got %v, want %v", first, second)
	}
}
