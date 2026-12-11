package json

import (
	"testing"
)

// Stop-on-first-error stops at the same field on every run: an object's fields are checked by name,
// not in a map's order, which changes from run to run. With every error collected, they come in the
// same order every time too.
func TestValidateObjectFieldsInNameOrder(t *testing.T) {
	names := []string{"score", "age", "zone", "band", "mid"}
	props := map[string]*Property{}
	data := map[string]interface{}{}
	for _, n := range names {
		props[n] = &Property{Type: TypeNumber}
		data[n] = "not a number"
	}
	s := &Schema{Type: TypeObject, Properties: props}
	v := NewValidator()
	for i := 0; i < 200; i++ {
		first := v.ValidateWithOptions(data, s, false)
		if len(first.Errors) != 1 || first.Errors[0].Path != "root.age" {
			t.Fatalf("run %d: stop on first error gave %+v, want one error at root.age", i, first.Errors)
		}
		all := v.ValidateWithOptions(data, s, true)
		want := []string{"root.age", "root.band", "root.mid", "root.score", "root.zone"}
		if len(all.Errors) != len(want) {
			t.Fatalf("run %d: %d errors, want %d", i, len(all.Errors), len(want))
		}
		for j, w := range want {
			if all.Errors[j].Path != w {
				t.Fatalf("run %d: error %d at %s, want %s", i, j, all.Errors[j].Path, w)
			}
		}
	}
}
