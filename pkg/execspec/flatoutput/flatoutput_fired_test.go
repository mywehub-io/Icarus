package flatoutput

import (
	"reflect"
	"testing"
)

// A node whose output is one root key (Stage Object) still reads as that value when its fired set is
// beside it, and the set comes with it.
func TestExtractNodeDataRootKeyWithFiredSet(t *testing.T) {
	flat := map[string]interface{}{
		"S-/":       map[string]interface{}{"a": "x", "b": "y"},
		"S-/@fired": []interface{}{},
		"T-/z":      1,
	}
	got := ExtractNodeData(flat, "S")
	want := map[string]interface{}{"a": "x", "b": "y", FiredKey: []interface{}{}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if _, leaked := flat["S-/"].(map[string]interface{})[FiredKey]; leaked {
		t.Fatal("the root value was changed")
	}
}

// Per-field keys and a fired set: the fields as before, plus the set.
func TestExtractNodeDataFieldsWithFiredSet(t *testing.T) {
	flat := map[string]interface{}{"S-/a": "x", "S-/@fired": []interface{}{"true"}}
	got := ExtractNodeData(flat, "S")
	want := map[string]interface{}{"a": "x", FiredKey: []interface{}{"true"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
