package jsonops

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/embedded/runtime"
	"github.com/wehubfusion/Icarus/pkg/fileref"
	"github.com/wehubfusion/Icarus/pkg/filestore"
	"github.com/wehubfusion/Icarus/pkg/filestore/memfs"
)

// Phase 1 step 1.5, widened by question 3 (01/12/2026): JSON Parse keeps a number a float64 would
// change as the text it arrived with, on the object path and on the root-array path, strict or not.

const exactDoc = `{"big":9007199254740993,"money":7.50,"tiny":0.1000000000000000055511,"plain":42}`

var exactWant = map[string]string{"big": "9007199254740993", "money": "7.50", "tiny": "0.1000000000000000055511", "plain": "42"}

func assertExact(t *testing.T, obj map[string]interface{}) {
	t.Helper()
	for k, want := range exactWant {
		b, err := json.Marshal(obj[k])
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != want {
			t.Errorf("%s marshals as %s, want %s (value %#v)", k, b, want, obj[k])
		}
	}
	if _, ok := obj["plain"].(float64); !ok {
		t.Errorf("plain = %#v, want a float64 (exact numbers keep today's type)", obj["plain"])
	}
}

const exactObjectSchema = `{"type":"OBJECT","properties":{"big":{"type":"NUMBER"},"money":{"type":"NUMBER","validation":{"minimum":7.5,"maximum":7.5}},"tiny":{"type":"NUMBER"},"plain":{"type":"NUMBER"}}}`

func TestParseObjectKeepsNumbersExact(t *testing.T) {
	out := (&JsonOpsNode{}).executeParse(rootArrayInput(t, exactDoc), &Config{Action: "parse", Schema: json.RawMessage(exactObjectSchema)})
	if out.Error != nil {
		t.Fatal(out.Error) // 7.50 is validated as 7.5: inside [7.5, 7.5]
	}
	assertExact(t, out.Data)
}

func TestParseObjectNumberRulesJudgeTheFloatValue(t *testing.T) {
	schema := `{"type":"OBJECT","properties":{"money":{"type":"NUMBER","validation":{"maximum":7.4}}}}`
	out := (&JsonOpsNode{}).executeParse(rootArrayInput(t, `{"money":7.50}`), &Config{Action: "parse", Schema: json.RawMessage(schema)})
	if out.Error == nil {
		t.Fatalf("7.50 against maximum 7.4 passed: %#v", out.Data)
	}
}

func TestParseRootArrayKeepsNumbersExact(t *testing.T) {
	schema := `{"type":"ARRAY","items":{"type":"OBJECT","properties":{"big":{"type":"NUMBER"},"money":{"type":"NUMBER"},"tiny":{"type":"NUMBER"},"plain":{"type":"NUMBER"}}}}`
	for _, strict := range []bool{true, false} {
		strict := strict
		out := (&JsonOpsNode{}).executeParse(rootArrayInput(t, "["+exactDoc+","+exactDoc+"]"),
			&Config{Action: "parse", Schema: json.RawMessage(schema), StrictValidation: &strict})
		if out.Error != nil {
			t.Fatalf("strict=%v: %v", strict, out.Error)
		}
		items, _ := out.Data[runtime.RootArrayKey].([]interface{})
		if len(items) != 2 {
			t.Fatalf("strict=%v: items %#v", strict, out.Data)
		}
		for _, it := range items {
			assertExact(t, it.(map[string]interface{}))
		}
	}
}

// uniqueItems judges numbers by the float64 they equal, as before: 7.50 and 7.5 are duplicates.
func TestParseUniqueItemsUnchangedForExactNumbers(t *testing.T) {
	schema := `{"type":"OBJECT","properties":{"xs":{"type":"ARRAY","validation":{"uniqueItems":true},"items":{"type":"NUMBER"}}}}`
	out := (&JsonOpsNode{}).executeParse(rootArrayInput(t, `{"xs":[7.50,7.5]}`), &Config{Action: "parse", Schema: json.RawMessage(schema)})
	if out.Error == nil {
		t.Fatalf("[7.50, 7.5] passed uniqueItems: %#v", out.Data)
	}
}

// An out-of-range item is refused on the root-array path with json.Unmarshal's error, as before.
func TestParseRootArrayRefusesOutOfRangeAsBefore(t *testing.T) {
	schema := `{"type":"ARRAY","items":{"type":"NUMBER"}}`
	out := (&JsonOpsNode{}).executeParse(rootArrayInput(t, `[1e400]`), &Config{Action: "parse", Schema: json.RawMessage(schema)})
	if out.Error == nil {
		t.Fatal("1e400 accepted")
	}
}

// JSON Produce writes a number read exactly (a json.Number from the resolver) with its text.
func TestProduceWritesNumbersExact(t *testing.T) {
	b := memfs.New()
	store, _ := filestore.New(b, "w", "r")
	in := runtime.ProcessInput{Ctx: context.Background(), Files: store, WorkflowID: "w", RunID: "r", ParentNodeID: "p", NodeId: "j1",
		ItemIndex: -1, Data: map[string]interface{}{"big": json.Number("9007199254740993"), "money": json.Number("7.50"),
			"tiny": json.Number("0.1000000000000000055511"), "plain": float64(42)}}
	out := (&JsonOpsNode{}).executeProduce(in, &Config{Action: "produce", Schema: json.RawMessage(exactObjectSchema)})
	if out.Error != nil {
		t.Fatal(out.Error)
	}
	ref, ok := fileref.Parse(out.Data["encoded"])
	if !ok {
		t.Fatalf("encoded is not a file: %#v", out.Data["encoded"])
	}
	body, err := b.DownloadRange(context.Background(), b.URLFor(ref.Path), 0, ref.Size)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	for k, want := range exactWant {
		if string(got[k]) != want {
			t.Errorf("%s written as %s, want %s", k, got[k], want)
		}
	}
}
