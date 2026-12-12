package flatoutput

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// flatCases pins what the flat output reader returns. The expected values were checked
// against pkg/resolver's own implementation at Icarus 3c83596, before it moved here.
var flatCases = []struct {
	name   string
	flat   map[string]interface{}
	nodeID string
	want   map[string]interface{}
}{
	{
		name:   "plain keys",
		flat:   map[string]interface{}{"n-/a": 1.0, "n-/b": "x", "other-/a": 2.0},
		nodeID: "n",
		want:   map[string]interface{}{"a": 1.0, "b": "x"},
	},
	{
		name:   "nested plain path",
		flat:   map[string]interface{}{"n-/obj/inner/leaf": true},
		nodeID: "n",
		want:   map[string]interface{}{"obj": map[string]interface{}{"inner": map[string]interface{}{"leaf": true}}},
	},
	{
		name:   "one index level",
		flat:   map[string]interface{}{"n-/rows[0]/id": 1.0, "n-/rows[1]/id": 2.0, "n-/rows[2]": "z"},
		nodeID: "n",
		want: map[string]interface{}{"rows": []interface{}{
			map[string]interface{}{"id": 1.0},
			map[string]interface{}{"id": 2.0},
			"z",
		}},
	},
	{
		name:   "two index levels",
		flat:   map[string]interface{}{"n-/rows[0]/cells[1]/v": "b", "n-/rows[0]/cells[0]/v": "a"},
		nodeID: "n",
		want: map[string]interface{}{"rows": []interface{}{
			map[string]interface{}{"cells": []interface{}{
				map[string]interface{}{"v": "a"},
				map[string]interface{}{"v": "b"},
			}},
		}},
	},
	{
		name:   "redundant row index on a scalar field",
		flat:   map[string]interface{}{"n-/data[0]/Date[0]": "2026-01-01", "n-/data[1]/Date[1]": "2026-01-02"},
		nodeID: "n",
		want: map[string]interface{}{"data": []interface{}{
			map[string]interface{}{"Date": "2026-01-01"},
			map[string]interface{}{"Date": "2026-01-02"},
		}},
	},
	{
		name:   "root key holding an object",
		flat:   map[string]interface{}{"n-/": map[string]interface{}{"k": "v"}},
		nodeID: "n",
		want:   map[string]interface{}{"k": "v"},
	},
	{
		name:   "root key holding an array",
		flat:   map[string]interface{}{"n-/": []interface{}{1.0, 2.0}},
		nodeID: "n",
		want:   map[string]interface{}{"": []interface{}{1.0, 2.0}},
	},
	{
		name:   "root key holding a scalar",
		flat:   map[string]interface{}{"n-/": "s"},
		nodeID: "n",
		want:   map[string]interface{}{"": "s"},
	},
	{
		name:   "root key beside other keys is ignored",
		flat:   map[string]interface{}{"n-/": "s", "n-/a": 1.0},
		nodeID: "n",
		want:   map[string]interface{}{"a": 1.0},
	},
	{
		// Elysium counts and warns about such keys but leaves them as they are: a "/" inside a
		// field name reads back as nesting.
		name:   "key holding a slash as phase 1 left it",
		flat:   map[string]interface{}{"n-/obj/a/b": 1.0},
		nodeID: "n",
		want:   map[string]interface{}{"obj": map[string]interface{}{"a": map[string]interface{}{"b": 1.0}}},
	},
	{
		name:   "no key for the node",
		flat:   map[string]interface{}{"other-/a": 1.0},
		nodeID: "n",
		want:   map[string]interface{}{},
	},
	{
		name:   "node id that prefixes another",
		flat:   map[string]interface{}{"n-/a": 1.0, "n2-/a": 2.0},
		nodeID: "n",
		want:   map[string]interface{}{"a": 1.0},
	},
}

func TestExtractNodeData(t *testing.T) {
	for _, tc := range flatCases {
		t.Run(tc.name, func(t *testing.T) {
			got := ExtractNodeData(tc.flat, tc.nodeID)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("ExtractNodeData = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestPriorOutputsFromFlat(t *testing.T) {
	if got := PriorOutputsFromFlat(nil); got != nil {
		t.Fatalf("nil flat: got %#v, want nil", got)
	}
	if got := PriorOutputsFromFlat(map[string]interface{}{"plain": 1.0}); got != nil {
		t.Fatalf("no node keys: got %#v, want nil", got)
	}
	flat := map[string]interface{}{
		"a-/x":       1.0,
		"a-/rows[0]": "r0",
		"b-/":        map[string]interface{}{"k": "v"},
		"-/nobody":   true, // an empty node id is not a node
	}
	want := map[string]map[string]interface{}{
		"a": {"x": 1.0, "rows": []interface{}{"r0"}},
		"b": {"k": "v"},
	}
	if got := PriorOutputsFromFlat(flat); !reflect.DeepEqual(got, want) {
		t.Fatalf("PriorOutputsFromFlat = %#v, want %#v", got, want)
	}
}

// TestLongKeysSurvive pins a fixed defect: a flat path over 1000 characters used to be dropped without a log.
// The key shapes match the e2e pin (tests/e2e/segments/test_edge_values.py, E2): an object output "obj"
// holding a long key, plain and inside an indexed row.
func TestLongKeysSurvive(t *testing.T) {
	for _, n := range []int{512, 1000, 5000} {
		long := strings.Repeat("k", n)
		t.Run(fmt.Sprintf("%d characters", n), func(t *testing.T) {
			flat := map[string]interface{}{
				"n-/obj/" + long:               "v-long",
				"n-/obj/short":                 "v-short",
				"n-/rows[0]/" + long:           "r0",
				"n-/rows[1]/" + long + "/leaf": "r1",
			}
			want := map[string]interface{}{
				"obj": map[string]interface{}{long: "v-long", "short": "v-short"},
				"rows": []interface{}{
					map[string]interface{}{long: "r0"},
					map[string]interface{}{long: map[string]interface{}{"leaf": "r1"}},
				},
			}
			if got := ExtractNodeData(flat, "n"); !reflect.DeepEqual(got, want) {
				t.Fatalf("ExtractNodeData lost or changed a long key: got keys %v", keysOf(got))
			}
			if got := PriorOutputsFromFlat(flat)["n"]; !reflect.DeepEqual(got, want) {
				t.Fatalf("PriorOutputsFromFlat lost or changed a long key: got keys %v", keysOf(got))
			}
		})
	}
}

func keysOf(m map[string]interface{}) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		if sub, ok := v.(map[string]interface{}); ok {
			for sk := range sub {
				out = append(out, fmt.Sprintf("%s/%d chars", k, len(sk)))
			}
			continue
		}
		out = append(out, k)
	}
	return out
}
