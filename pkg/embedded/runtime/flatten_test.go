package runtime

import (
	"testing"

	"github.com/wehubfusion/Icarus/pkg/fileref"
)

func TestParseNestedArrayPath_RootArray(t *testing.T) {
	testCases := []struct {
		path     string
		expected []ArrayPathSegment
	}{
		{
			path: "//name",
			expected: []ArrayPathSegment{
				{Path: RootArrayKey, IsArray: true},
				{Path: "name", IsArray: false},
			},
		},
		{
			path: "/data//name",
			expected: []ArrayPathSegment{
				{Path: "data", IsArray: true},
				{Path: "name", IsArray: false},
			},
		},
		{
			path: "//assignments//name",
			expected: []ArrayPathSegment{
				{Path: RootArrayKey, IsArray: true},
				{Path: "assignments", IsArray: true},
				{Path: "name", IsArray: false},
			},
		},
		{
			path: "/name",
			expected: []ArrayPathSegment{
				{Path: "name", IsArray: false},
			},
		},
		{
			path: "//contact/email",
			expected: []ArrayPathSegment{
				{Path: RootArrayKey, IsArray: true},
				{Path: "contact/email", IsArray: false},
			},
		},
		// Trailing slash tests - for primitive array iteration
		{
			path: "//chapters/",
			expected: []ArrayPathSegment{
				{Path: RootArrayKey, IsArray: true},
				{Path: "chapters", IsArray: true}, // trailing slash marks this as array
			},
		},
		{
			path: "//assignments//details/topics//chapters/",
			expected: []ArrayPathSegment{
				{Path: RootArrayKey, IsArray: true},
				{Path: "assignments", IsArray: true},
				{Path: "details/topics", IsArray: true},
				{Path: "chapters", IsArray: true}, // trailing slash marks this as array
			},
		},
		{
			path: "/data//items/",
			expected: []ArrayPathSegment{
				{Path: "data", IsArray: true},
				{Path: "items", IsArray: true}, // trailing slash
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.path, func(t *testing.T) {
			segments := ParseNestedArrayPath(tc.path)
			if len(segments) != len(tc.expected) {
				t.Errorf("ParseNestedArrayPath(%q) returned %d segments, expected %d: got %+v", tc.path, len(segments), len(tc.expected), segments)
				return
			}
			for i, seg := range segments {
				if seg.Path != tc.expected[i].Path || seg.IsArray != tc.expected[i].IsArray {
					t.Errorf("ParseNestedArrayPath(%q) segment %d: got {Path: %q, IsArray: %v}, expected {Path: %q, IsArray: %v}",
						tc.path, i, seg.Path, seg.IsArray, tc.expected[i].Path, tc.expected[i].IsArray)
				}
			}
		})
	}
}

func TestNormalizeRootArrayEndpoint(t *testing.T) {
	testCases := []struct {
		input    string
		expected string
	}{
		// Root-array patterns (should be normalized)
		{"//name", "/$items//name"},
		{"//chapters/", "/$items//chapters/"}, // Trailing slash preserved
		{"//assignments//name", "/$items//assignments//name"},
		{"//data//items/", "/$items//data//items/"}, // Trailing slash preserved

		// Non-root-array patterns (should remain unchanged)
		{"/name", "/name"},
		{"/data//name", "/data//name"},
		{"/data//items/", "/data//items/"}, // Trailing slash preserved, not root-array
		{"", ""},
	}

	for _, tc := range testCases {
		t.Run(tc.input, func(t *testing.T) {
			result := NormalizeRootArrayEndpoint(tc.input)
			if result != tc.expected {
				t.Errorf("NormalizeRootArrayEndpoint(%q) = %q, expected %q", tc.input, result, tc.expected)
			}
		})
	}
}

func TestFindAmbiguousKeys(t *testing.T) {
	// A file reference's own key is "$file", and its inner object may carry any keys: neither is a
	// field of the node's output.
	ref := fileref.Value(fileref.FileRef{Path: "wf/run/node/a.json", Size: 3})
	ref[fileref.Key].(map[string]interface{})["odd/key"] = 1
	cases := []struct {
		name string
		data map[string]interface{}
		want []OutputKeyFinding
	}{
		{"slash", map[string]interface{}{"a/b": 1}, []OutputKeyFinding{{Path: "/a/b", Name: "a/b"}}},
		{"index", map[string]interface{}{"x[0]": 1}, []OutputKeyFinding{{Path: "/x[0]", Name: "x[0]"}}},
		{"close bracket", map[string]interface{}{"]": 1}, []OutputKeyFinding{{Path: "/]", Name: "]"}}},
		{"dollar", map[string]interface{}{"$item": 1}, []OutputKeyFinding{{Path: "/$item", Name: "$item"}}},
		{"empty", map[string]interface{}{"": 1}, []OutputKeyFinding{{Path: "/", Name: ""}}},
		{"url", map[string]interface{}{"system": map[string]interface{}{"http://loinc.org": "1234-5"}},
			[]OutputKeyFinding{{Path: "/system/http://loinc.org", Name: "http://loinc.org"}}},
		{"in array element", map[string]interface{}{"rows": []interface{}{
			map[string]interface{}{"ok": 1},
			map[string]interface{}{"a/b": 2},
			map[string]interface{}{"a/b": 3},
		}}, []OutputKeyFinding{{Path: "/rows//a/b", Name: "a/b"}}},
		{"nested arrays", map[string]interface{}{"m": []interface{}{[]interface{}{map[string]interface{}{"[": 1}}}},
			[]OutputKeyFinding{{Path: "/m///[", Name: "["}}},
		{"root array key is the runtime's own", map[string]interface{}{RootArrayKey: []interface{}{
			map[string]interface{}{"a/b": 1},
		}}, []OutputKeyFinding{{Path: "//a/b", Name: "a/b"}}},
		{"file reference not descended", map[string]interface{}{"file": ref}, nil},
		{"clean", map[string]interface{}{"a": map[string]interface{}{"b": []interface{}{1, "x", map[string]interface{}{"c": nil}}}}, nil},
		{"sorted", map[string]interface{}{"z/": 1, "a": map[string]interface{}{"$x": 1}, "": 2},
			[]OutputKeyFinding{{Path: "/", Name: ""}, {Path: "/a/$x", Name: "$x"}, {Path: "/z/", Name: "z/"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "file reference not descended" && !fileref.IsRef(ref) {
				t.Fatal("fixture is not recognised as a file reference by fileref.IsRef")
			}
			got := FindAmbiguousKeys(tc.data)
			if len(got) != len(tc.want) {
				t.Fatalf("got %#v, want %#v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got %#v, want %#v", got, tc.want)
				}
			}
		})
	}
}
