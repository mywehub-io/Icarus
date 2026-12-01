package strings

import (
	"encoding/json"
	"testing"
)

// getInt reads a json.Number as the float64 it equals, as it reads a float64.
func TestGetIntReadsJSONNumber(t *testing.T) {
	for _, c := range []struct {
		exact   json.Number
		rounded float64
	}{{"5", 5}, {"5.0", 5}, {"-3", -3}, {"7.50", 7.5}} {
		got := getInt(map[string]interface{}{"n": c.exact}, "n", -99)
		want := getInt(map[string]interface{}{"n": c.rounded}, "n", -99)
		if got != want || got == -99 {
			t.Fatalf("%s: json.Number gives %d, float64 gives %d", c.exact, got, want)
		}
	}
	if getInt(map[string]interface{}{"n": json.Number("1e400")}, "n", -99) != -99 {
		t.Fatal("a number out of range must give the default")
	}
}

// Format and substring give the same result for a json.Number as for the equal float64.
func TestFormatAndSubstringWithJSONNumber(t *testing.T) {
	format := func(v interface{}) interface{} {
		t.Helper()
		out, err := executeAction("n", 0, "format",
			map[string]interface{}{"template": "total {amount} for {name}"},
			map[string]interface{}{"amount": v, "name": "x"})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	if got, want := format(json.Number("7.50")), format(7.5); got != want {
		t.Fatalf("format: json.Number gives %v, float64 gives %v", got, want)
	}

	substring := func(start, end interface{}) interface{} {
		t.Helper()
		out, err := executeAction("n", 0, "substring",
			map[string]interface{}{"string": "hello world", "start": start, "end": end},
			map[string]interface{}{})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	if got, want := substring(json.Number("0"), json.Number("5.0")), substring(0.0, 5.0); got != want || got != "hello" {
		t.Fatalf("substring: json.Number gives %v, float64 gives %v", got, want)
	}
}
