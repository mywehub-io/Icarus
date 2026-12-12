package flatoutput

import (
	"reflect"
	"testing"
)

// An array index in a flat key is bounded: one above MaxArrayIndex, or with more digits than any int
// holds, is skipped like any other malformed index, so a key cannot make the reader allocate an
// array of that size or panic with "makeslice: len out of range". The rest of the node's keys are
// read as before.
func TestExtractNodeData_RefusesAnOutOfRangeIndex(t *testing.T) {
	for _, key := range []string{
		"n-/a[99999999999999999999]", // 20 digits: wraps an int
		"n-/a[9223372036854775807]",  // the largest int64: index+1 overflows
		"n-/a[10000001]",             // above the bound
		"n-/a[0]/b[99999999999999999999]",
	} {
		t.Run(key, func(t *testing.T) {
			var got map[string]interface{}
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("panicked: %v", r)
					}
				}()
				got = ExtractNodeData(map[string]interface{}{key: 1.0, "n-/ok": "kept"}, "n")
			}()
			if got["ok"] != "kept" {
				t.Fatalf("the node's other keys were not read: %v", got)
			}
			if a, ok := got["a"].([]interface{}); ok && len(a) > 1 {
				t.Fatalf("allocated an array of %d for an out-of-range index", len(a))
			}
		})
	}
}

// An index at the bound is read; the bound sits above any real list position.
func TestExtractNodeData_ReadsAnIndexAtTheBound(t *testing.T) {
	if MaxArrayIndex < 10_000_000 {
		t.Fatalf("MaxArrayIndex %d is below a real list's length", MaxArrayIndex)
	}
	got := ExtractNodeData(map[string]interface{}{"n-/a[2]": "x", "n-/a[0]": "y"}, "n")
	want := map[string]interface{}{"a": []interface{}{"y", nil, "x"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if v, ok := parseIndex("10000000"); !ok || v != MaxArrayIndex {
		t.Fatalf("parseIndex at the bound: %d %v", v, ok)
	}
}
