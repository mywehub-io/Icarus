package flatoutput

import "testing"

// A taken condition branch fires whatever it carries; the branch not taken is null (bugs 2 and 60).
func TestBranchPortFiresOnAnyCarriedValue(t *testing.T) {
	for _, carried := range []interface{}{"", false, float64(0), map[string]interface{}{}, []interface{}{}, "x"} {
		flat := map[string]interface{}{"c-/true": carried, "c-/false": nil}
		if !EventFired(flat, "c", "/true") {
			t.Errorf("/true carrying %#v: not fired", carried)
		}
		if EventFired(flat, "c", "/false") {
			t.Errorf("/false (null) fired with /true carrying %#v", carried)
		}
	}
}

// Per item: every item true but carrying an empty value (bug 2's run, primitive and object lists).
func TestBranchPortFiresPerItemOnEmptyValues(t *testing.T) {
	prim := map[string]interface{}{"c-/list[0]/true": "", "c-/list[1]/true": "", "c-/list[0]/false": nil, "c-/list[1]/false": nil}
	if !EventFired(prim, "c", "/true") || EventFired(prim, "c", "/false") {
		t.Errorf("primitive list: true %v false %v", EventFired(prim, "c", "/true"), EventFired(prim, "c", "/false"))
	}
	obj := map[string]interface{}{"c-/list[0]/true/name[0]": "", "c-/list[1]/true/name[1]": ""}
	if !EventFired(obj, "c", "/true") {
		t.Error("object list with empty fields: /true not fired")
	}
	none := map[string]interface{}{"c-/list[0]/true": nil, "c-/list[1]/true": nil}
	if EventFired(none, "c", "/true") {
		t.Error("every item false: /true fired")
	}
}

// Other ports keep plan v2's rule: false and "" are not fired (a success envelope's error event).
func TestOtherPortsKeepTheTruthyRule(t *testing.T) {
	flat := map[string]interface{}{"n-/error": false, "n-/errorDescription": "", "n-/triggered": true}
	if EventFired(flat, "n", "/error") || EventFired(flat, "n", "/errorDescription") {
		t.Error("error false or errorDescription empty fired")
	}
	if !EventFired(flat, "n", "/triggered") {
		t.Error("triggered true not fired")
	}
	if v, fired := EventValue(flat, "n", "/triggered"); v != true || !fired {
		t.Errorf("EventValue triggered = %v, %v", v, fired)
	}
}

func TestIsBranchPort(t *testing.T) {
	for e, want := range map[string]bool{"/true": true, "/false": true, "true": true, "/true/ref": false, "/error": false, "/triggered": false} {
		if IsBranchPort(e) != want {
			t.Errorf("IsBranchPort(%q) = %v", e, !want)
		}
	}
}
