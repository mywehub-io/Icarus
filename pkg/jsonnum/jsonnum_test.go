package jsonnum

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/wehubfusion/Icarus/internal/plainjson"
)

// exactCases stay json.Number: a float64 would change their text.
var exactCases = []string{
	"9007199254740993",
	"-9007199254740993",
	"7.50",
	"1000000000000000000000", // a float64 holds it, but json.Marshal prints it as 1e+21
	"0.1000000000000000055511",
	"123456789012345678901234567890",
	"1e+20", // json.Marshal prints 100000000000000000000
	"1E5",
	"0.0",
	"1e-05", // json.Marshal prints 0.00001
}

// floatCases become float64: json.Marshal prints the float64 back as the same text.
var floatCases = map[string]float64{
	"42":               42,
	"-1":               -1,
	"0":                0,
	"0.5":              0.5,
	"1.25":             1.25,
	"9007199254740992": 9007199254740992,
	"1e+21":            1e21, // the literal json.Marshal writes for 10^21
	"1e-7":             1e-7,
	"0.000001":         0.000001,
}

func TestUnmarshalKeepsInexactNumbersAsText(t *testing.T) {
	for _, s := range exactCases {
		var v interface{}
		if err := Unmarshal([]byte(s), &v); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		n, ok := v.(json.Number)
		if !ok || string(n) != s {
			t.Fatalf("%s: got %T %v, want json.Number with the same text", s, v, v)
		}
	}
}

func TestUnmarshalKeepsExactNumbersAsFloat64(t *testing.T) {
	for s, want := range floatCases {
		var v interface{}
		if err := Unmarshal([]byte(s), &v); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		f, ok := v.(float64)
		if !ok || f != want {
			t.Fatalf("%s: got %T %v, want float64 %v", s, v, v, want)
		}
	}
}

// The promise the archive makes: what was written marshals back byte for byte.
func TestMarshalOfResultEqualsInput(t *testing.T) {
	all := append([]string{}, exactCases...)
	for s := range floatCases {
		all = append(all, s)
	}
	for _, s := range all {
		var v interface{}
		if err := Unmarshal([]byte(s), &v); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		got, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: marshal: %v", s, err)
		}
		if string(got) != s {
			t.Fatalf("%s: marshalled back as %s", s, got)
		}
	}
}

func TestUnmarshalNestedMapsAndArrays(t *testing.T) {
	in := []byte(`{"a":[1,9007199254740993,{"b":7.50,"c":"text"}],"d":{"e":[0.5,[1e+21,1000000000000000000000]]},"f":null,"g":true}`)
	var v interface{}
	if err := Unmarshal(in, &v); err != nil {
		t.Fatal(err)
	}
	want := map[string]interface{}{
		"a": []interface{}{float64(1), json.Number("9007199254740993"), map[string]interface{}{"b": json.Number("7.50"), "c": "text"}},
		"d": map[string]interface{}{"e": []interface{}{0.5, []interface{}{1e21, json.Number("1000000000000000000000")}}},
		"f": nil,
		"g": true,
	}
	if !reflect.DeepEqual(v, want) {
		t.Fatalf("got %#v\nwant %#v", v, want)
	}
	got, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, in) {
		t.Fatalf("marshal changed the bytes\n got %s\nwant %s", got, in)
	}
}

// Everything json.Unmarshal refuses is refused with its own error text.
func TestUnmarshalRefusesWhatJSONRefuses(t *testing.T) {
	for _, in := range []string{"", "  ", "{", `{"a":1}x`, "1 2", "[1,]", "1e400", `{"a":[-1e400]}`, "nul"} {
		var discard interface{}
		want := json.Unmarshal([]byte(in), &discard)
		if want == nil {
			t.Fatalf("%q: json.Unmarshal accepted it; the case is wrong", in)
		}
		var v interface{}
		got := Unmarshal([]byte(in), &v)
		if got == nil || got.Error() != want.Error() {
			t.Fatalf("%q: got error %v, want %v", in, got, want)
		}
		if v != nil {
			t.Fatalf("%q: v was set to %v on error", in, v)
		}
	}
}

func TestUnmarshalNonNumbersAsJSONDoes(t *testing.T) {
	for _, in := range []string{`"7.50"`, `null`, `true`, `[]`, `{}`, ` {"k" : "v"} `} {
		var want, got interface{}
		if err := json.Unmarshal([]byte(in), &want); err != nil {
			t.Fatal(err)
		}
		if err := Unmarshal([]byte(in), &got); err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: got %#v, want %#v", in, got, want)
		}
	}
}

func TestNormaliseAppliesTheSameRule(t *testing.T) {
	in := []byte(`{"a":[42,9007199254740993,7.50,1e400],"b":{"c":1.25}}`)
	dec := json.NewDecoder(bytes.NewReader(in))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		t.Fatal(err)
	}
	got := Normalise(v)
	want := map[string]interface{}{
		// Out of range stays text: Normalise has no error to return, and the text is exact.
		"a": []interface{}{float64(42), json.Number("9007199254740993"), json.Number("7.50"), json.Number("1e400")},
		"b": map[string]interface{}{"c": 1.25},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v\nwant %#v", got, want)
	}
	if Normalise(json.Number("3")) != float64(3) || Normalise("x") != "x" || Normalise(nil) != nil {
		t.Fatal("scalars are not normalised")
	}
}

func TestFloat64ReadsBothKinds(t *testing.T) {
	cases := []struct {
		in   interface{}
		want float64
		ok   bool
	}{
		{float64(7.5), 7.5, true},
		{json.Number("7.50"), 7.5, true},
		{json.Number("9007199254740993"), 9007199254740992, true},
		{json.Number("-1"), -1, true},
		{json.Number("1e400"), 0, false},
		{json.Number("abc"), 0, false},
		{int(3), 3, true},
		{int64(-4), -4, true},
		{int32(5), 5, true},
		{float32(0.5), 0.5, true},
		{"7.5", 0, false},
		{nil, 0, false},
		{true, 0, false},
	}
	for _, c := range cases {
		got, ok := Float64(c.in)
		if ok != c.ok || got != c.want {
			t.Fatalf("Float64(%#v) = %v, %v; want %v, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestAppendJSONFloatMatchesEncodingJSON(t *testing.T) {
	for _, f := range []float64{0, 1, -1, 0.1, 1e-6, 1e-7, 9.99e-7, 1e20, 1e21, 1.5e300, -2.5e-300, 123456.789, 9007199254740993} {
		want, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if got := plainjson.AppendFloat(nil, f); string(got) != string(want) {
			t.Fatalf("%v: got %s, encoding/json writes %s", f, got, want)
		}
	}
}

// Unmarshal must give what the encoding/json path gives, value or error.
func FuzzUnmarshalMatchesStd(f *testing.F) {
	for _, s := range []string{
		`{"a":7.50,"b":[1,9007199254740993,1e-7,1e-07,-0,1e400]}`, `{"a":1,"a":2.0}`, `"\ud83d\ude00\r"`, "\"\xff\"", `[1,]`, `{} x`, ` 1 `, `01`,
		strings.Repeat("[", 300) + strings.Repeat("]", 300),
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		var want, got interface{}
		wantErr, gotErr := unmarshalStd(in, &want), Unmarshal(in, &got)
		if (wantErr == nil) != (gotErr == nil) || (wantErr != nil && wantErr.Error() != gotErr.Error()) {
			t.Fatalf("%q: error %v, want %v", in, gotErr, wantErr)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: got %#v, want %#v", in, got, want)
		}
	})
}
