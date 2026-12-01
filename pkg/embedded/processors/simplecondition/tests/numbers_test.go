package tests

import (
	"encoding/json"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/embedded/processors/simplecondition"
)

// A number read exactly (json.Number) gives the same verdict as the float64 it equals, for every
// operator, so a value that stops being rounded on read does not change a branch.
func TestJSONNumberComparesAsTheEqualFloat64(t *testing.T) {
	cases := []struct {
		exact   json.Number
		rounded float64
	}{
		{"7.50", 7.5},
		{"9007199254740993", 9007199254740992},
		{"0.0", 0},
		{"-1", -1},
		{"1000000000000000000000", 1e21},
	}
	ops := []struct {
		op    simplecondition.ComparisonOperator
		typ   simplecondition.DataType
		value string
	}{
		{simplecondition.OpEquals, simplecondition.DataTypeNumber, "7.5"},
		{simplecondition.OpEquals, simplecondition.DataTypeString, "7.5"},
		{simplecondition.OpEquals, simplecondition.DataTypeString, "9007199254740992"},
		{simplecondition.OpNotEquals, simplecondition.DataTypeNumber, "0"},
		{simplecondition.OpGreaterThan, simplecondition.DataTypeNumber, "7"},
		{simplecondition.OpLessThan, simplecondition.DataTypeNumber, "0"},
		{simplecondition.OpGreaterThanOrEqual, simplecondition.DataTypeNumber, "9007199254740992"},
		{simplecondition.OpLessThanOrEqual, simplecondition.DataTypeNumber, "-1"},
		{simplecondition.OpContains, simplecondition.DataTypeString, ".5"},
		{simplecondition.OpStartsWith, simplecondition.DataTypeString, "9007"},
		{simplecondition.OpEndsWith, simplecondition.DataTypeString, "0"},
		{simplecondition.OpIsEmpty, simplecondition.DataTypeNumber, ""},
		{simplecondition.OpIsNotEmpty, simplecondition.DataTypeNumber, ""},
	}
	node := createConditionNode(t, "test-condition-node")
	verdict := func(v interface{}, op simplecondition.ComparisonOperator, typ simplecondition.DataType, value string) string {
		t.Helper()
		cfg := simplecondition.Config{
			LogicOperator: simplecondition.LogicAnd,
			ManualInputs:  []simplecondition.ManualInput{{Name: "amount", Type: typ, Value: value, Operator: op}},
		}
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		out := node.Process(createProcessInput(map[string]interface{}{"amount": v}, raw))
		if out.Error != nil {
			return "error: " + out.Error.Error()
		}
		switch {
		case out.Data["warning"] != nil:
			return "warning"
		case out.Data["true"] != nil:
			return "true"
		default:
			return "false"
		}
	}
	for _, c := range cases {
		for _, o := range ops {
			got := verdict(c.exact, o.op, o.typ, o.value)
			want := verdict(c.rounded, o.op, o.typ, o.value)
			if got != want {
				t.Errorf("%s %s %q: json.Number gives %s, float64 %v gives %s", c.exact, o.op, o.value, got, c.rounded, want)
			}
		}
	}
	// Guard against a vacuous pass: the cases do reach both verdicts.
	if verdict(json.Number("7.50"), simplecondition.OpEquals, simplecondition.DataTypeNumber, "7.5") != "true" ||
		verdict(json.Number("0.0"), simplecondition.OpIsEmpty, simplecondition.DataTypeNumber, "") != "true" ||
		verdict(json.Number("7.50"), simplecondition.OpLessThan, simplecondition.DataTypeNumber, "0") != "false" {
		t.Fatal("the comparison does not cover both verdicts")
	}
}
