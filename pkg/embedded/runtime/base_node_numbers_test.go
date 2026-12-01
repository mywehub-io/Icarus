package runtime

import (
	"encoding/json"
	"testing"
)

// The config getters read a json.Number as the float64 it equals.
func TestConfigGettersReadJSONNumber(t *testing.T) {
	exact := BaseNode{config: map[string]interface{}{"n": json.Number("7.50"), "bad": json.Number("1e400")}}
	rounded := BaseNode{config: map[string]interface{}{"n": 7.5}}
	if exact.GetConfigInt("n") != rounded.GetConfigInt("n") || exact.GetConfigInt("n") != 7 {
		t.Fatalf("GetConfigInt: %d vs %d", exact.GetConfigInt("n"), rounded.GetConfigInt("n"))
	}
	if exact.GetConfigIntWithDefault("n", -1) != 7 || exact.GetConfigIntWithDefault("bad", -1) != -1 {
		t.Fatal("GetConfigIntWithDefault")
	}
	if exact.GetConfigFloat("n") != 7.5 || exact.GetConfigFloat("bad") != 0 {
		t.Fatal("GetConfigFloat")
	}
	if exact.GetConfigFloatWithDefault("n", -1) != 7.5 || exact.GetConfigFloatWithDefault("bad", -1) != -1 {
		t.Fatal("GetConfigFloatWithDefault")
	}
}
