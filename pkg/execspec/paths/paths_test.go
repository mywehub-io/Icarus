package paths

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func each() Step           { return Step{Each: true} }
func f(name string) Step   { return Step{Field: name} }
func p(steps ...Step) Path { return Path{Steps: append([]Step{}, steps...)} }

// How today's text compiles (Olympus/docs/architecture/shared-contracts.md "Compiled paths").
func TestParseContractRows(t *testing.T) {
	cases := []struct {
		in   string
		want Path
	}{
		{"/", p()},
		{"", p()},
		{"/a/b", p(f("a"), f("b"))},
		{"a/b", p(f("a"), f("b"))},
		{"/data//status", p(f("data"), each(), f("status"))},
		{"/data/", p(f("data"), each())},
		{"/codes/$item", p(f("codes"), each())},
		{"//name", p(each(), f("name"))},
		{"/$item", p(each())},
		{"/a//b//c", p(f("a"), each(), f("b"), each(), f("c"))},
		{"/field with space/x.y", p(f("field with space"), f("x.y"))},
	}
	for _, c := range cases {
		got, err := Parse(c.in)
		if err != nil {
			t.Fatalf("Parse(%q): %v", c.in, err)
		}
		if !got.Equal(c.want) {
			t.Errorf("Parse(%q) = %+v, want %+v", c.in, got.Steps, c.want.Steps)
		}
	}
}

func TestParseRefusesWhatCannotBeWrittenBack(t *testing.T) {
	for _, in := range []string{"/a[3]/b", "/a]", "/$x", "/a/$ref", "nodeId-/a[3]/b"} {
		if _, err := Parse(in); !errors.Is(err, ErrNotWritable) {
			t.Errorf("Parse(%q) error = %v, want ErrNotWritable", in, err)
		}
	}
}

// String(Parse(s)) == s for every writable path in its canonical form ("$item" inside a path is an
// alias of the empty step; its canonical form is the empty step).
func TestRoundTrip(t *testing.T) {
	for _, s := range []string{"/", "/a", "/a/b", "/data//status", "/data/", "//name", "/$item", "/a//b//c", "/a//", "/x/y/z/"} {
		got := MustParse(s).String()
		if got != s {
			t.Errorf("String(Parse(%q)) = %q", s, got)
		}
	}
	if got := MustParse("/codes/$item").String(); got != "/codes/" {
		t.Errorf("canonical form of /codes/$item = %q, want /codes/", got)
	}
}

func TestFormatRefusesAmbiguousFields(t *testing.T) {
	for _, field := range []string{"a/b", "a[0]", "x]", "$ref", ""} {
		_, err := p(f("ok"), f(field)).Format()
		if !errors.Is(err, ErrNotWritable) {
			t.Errorf("Format with field %q: error = %v, want ErrNotWritable", field, err)
		}
		if s := p(f(field)).String(); !strings.HasPrefix(s, "!") {
			t.Errorf("String with field %q = %q; an unwritable path must not read as a path", field, s)
		}
	}
}

func TestListLevels(t *testing.T) {
	if n := MustParse("/a//b//c").ListLevels(); n != 2 {
		t.Fatalf("ListLevels = %d, want 2", n)
	}
	if n := MustParse("/a/b").ListLevels(); n != 0 {
		t.Fatalf("ListLevels = %d, want 0", n)
	}
}

func TestJSONShape(t *testing.T) {
	b, err := json.Marshal(MustParse("/data//status"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"steps":[{"f":"data"},{"e":true},{"f":"status"}]}` {
		t.Fatalf("JSON = %s", b)
	}
	b, _ = json.Marshal(Root())
	if string(b) != `{"steps":[]}` {
		t.Fatalf("root JSON = %s", b)
	}
}

func decode(t *testing.T, s string) any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestGet(t *testing.T) {
	v := decode(t, `{"a":{"b":{"c":1.10}},"n":null,"list":[1,2],"big":12345678901234567890}`)
	cases := []struct {
		path  string
		want  any
		found bool
	}{
		{"/a/b/c", json.Number("1.10"), true},
		{"/big", json.Number("12345678901234567890"), true},
		{"/n", nil, true},
		{"/missing", nil, false},
		{"/a/missing/c", nil, false},
		{"/list/x", nil, false},
		{"/n/x", nil, false},
	}
	for _, c := range cases {
		got, ok := Get(v, MustParse(c.path))
		if ok != c.found || got != c.want {
			t.Errorf("Get(%s) = %v, %v; want %v, %v", c.path, got, ok, c.want, c.found)
		}
	}
	if got, ok := Get(v, Root()); !ok || got == nil {
		t.Errorf("Get(root) = %v, %v", got, ok)
	}
	if _, ok := Get(v, MustParse("/list/")); ok {
		t.Error("Get with an Each step must report not found")
	}
	if _, ok := Get(nil, MustParse("/a")); ok {
		t.Error("Get on nil must report not found")
	}
}

func TestSet(t *testing.T) {
	m := map[string]any{"keep": 1}
	if err := Set(m, MustParse("/a/b"), "x"); err != nil {
		t.Fatal(err)
	}
	if got, _ := Get(m, MustParse("/a/b")); got != "x" {
		t.Fatalf("after Set, /a/b = %v", got)
	}
	if err := Set(m, Root(), map[string]any{"c": 2}); err != nil || m["c"] != 2 || m["keep"] != 1 {
		t.Fatalf("Set root merge: %v %v", err, m)
	}
	if err := Set(m, Root(), "scalar"); err == nil {
		t.Fatal("Set root from a scalar must be refused")
	}
	if err := Set(m, MustParse("/keep/x"), 3); err == nil {
		t.Fatal("Set through a non-object must be refused")
	}
	if err := Set(m, MustParse("/list//x"), 3); !errors.Is(err, ErrHasEach) {
		t.Fatalf("Set with Each: %v", err)
	}
}
