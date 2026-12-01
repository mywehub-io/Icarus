package tests

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/embedded/processors/jsrunner"
	"github.com/wehubfusion/Icarus/pkg/embedded/runtime"
)

// A number read exactly reaches a script as a JavaScript number, the float64 it equals, so a script
// gives the same result for json.Number input as for the equal float64. Without the conversion goja
// sees a json.Number as a Go string type and "input.price + 1" joins text ("7.501").
func TestJSONNumberInputIsAJavaScriptNumber(t *testing.T) {
	node, err := jsrunner.NewJSRunnerNode(runtime.EmbeddedNodeConfig{NodeId: "js", PluginType: "plugin-js"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]interface{}{
		"script": `return {
			kind: typeof input.price,
			sum: input.price + 1,
			nested: input.rows[0].big * 1,
			text: JSON.stringify(input.rows),
			name: input.name
		};`,
		"timeout": "5s",
	})
	run := func(data map[string]interface{}) map[string]interface{} {
		t.Helper()
		out := node.Process(runtime.ProcessInput{Ctx: context.Background(), Data: data, RawConfig: raw, ItemIndex: -1})
		if out.Error != nil {
			t.Fatalf("Process: %v", out.Error)
		}
		return out.Data
	}

	exact := map[string]interface{}{
		"price": json.Number("7.50"),
		"rows":  []interface{}{map[string]interface{}{"big": json.Number("9007199254740993")}},
		"name":  "unchanged",
	}
	rounded := map[string]interface{}{
		"price": 7.5,
		"rows":  []interface{}{map[string]interface{}{"big": float64(9007199254740992)}},
		"name":  "unchanged",
	}
	got, want := run(exact), run(rounded)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("json.Number input gave %#v, float64 input gave %#v", got, want)
	}
	if got["kind"] != "number" || got["sum"] != 8.5 {
		t.Fatalf("script did not see a number: %#v", got)
	}
	// The caller's input is not rewritten: the exact values stay exact for the rest of the run.
	if exact["price"] != json.Number("7.50") ||
		exact["rows"].([]interface{})[0].(map[string]interface{})["big"] != json.Number("9007199254740993") {
		t.Fatalf("input was changed in place: %#v", exact)
	}
}
