package jsonops

import (
	"encoding/json"
	"reflect"
	"testing"
)

// decodeObject keeps numbers exact and accepts and refuses exactly what json.Unmarshal into a map
// does.
func TestDecodeObjectKeepsNumbersAndJSONsRefusals(t *testing.T) {
	m, err := decodeObject([]byte(`{"big":9007199254740993,"price":7.50,"n":42,"o":{"a":[0.5]}}`))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]interface{}{
		"big": json.Number("9007199254740993"), "price": json.Number("7.50"), "n": float64(42),
		"o": map[string]interface{}{"a": []interface{}{0.5}},
	}
	if !reflect.DeepEqual(m, want) {
		t.Fatalf("got %#v", m)
	}
	if m, err := decodeObject([]byte(`null`)); err != nil || m != nil {
		t.Fatalf("null: %#v, %v", m, err)
	}
	for _, in := range []string{`[1]`, `"x"`, `3`, `{`, ``} {
		var ref map[string]interface{}
		want := json.Unmarshal([]byte(in), &ref)
		_, got := decodeObject([]byte(in))
		if want == nil || got == nil || got.Error() != want.Error() {
			t.Fatalf("%q: got %v, json.Unmarshal gives %v", in, got, want)
		}
	}
}
