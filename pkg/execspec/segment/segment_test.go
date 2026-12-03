package segment

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestRowJSONHasNoPayloadField(t *testing.T) {
	r := NodeStatusRow{NodeID: "n", Status: StatusSuccess, Attempt: 1, OutputDocument: "documents/x",
		Events: []EventValue{{Port: "/true", Fired: true}}}
	b, _ := json.Marshal(r)
	want := `{"nodeId":"n","status":"success","attempt":1,"outputDocument":"documents/x","events":[{"port":"/true","fired":true}]}`
	if string(b) != want {
		t.Fatalf("row JSON = %s", b)
	}
	if !r.Fired("/true") || r.Fired("/false") {
		t.Fatal("Fired")
	}
}

func TestBoundErrorMessage(t *testing.T) {
	s := strings.Repeat("é", MaxErrorMessageBytes) // 2 bytes each
	got := BoundErrorMessage(s)
	if len(got) > MaxErrorMessageBytes || !utf8.ValidString(got) {
		t.Fatalf("bounded to %d bytes, valid %v", len(got), utf8.ValidString(got))
	}
	if BoundErrorMessage("short") != "short" {
		t.Fatal("short message changed")
	}
}

func TestCapability(t *testing.T) {
	c := Capability{PlanFormats: []int{2, 3}, ArchiveFormats: []int{1}, InlinePluginTypes: []string{"plugin-js", "plugin-strings"}}
	if !c.HasPlanFormat(3) || c.HasPlanFormat(4) || !c.HasArchiveFormat(1) || c.HasArchiveFormat(2) {
		t.Fatal("formats")
	}
	if miss, ok := c.CoversPluginTypes([]string{"plugin-js", "plugin-sftp-client"}); ok || miss != "plugin-sftp-client" {
		t.Fatalf("CoversPluginTypes = %q, %v", miss, ok)
	}
	if _, ok := c.CoversPluginTypes([]string{"plugin-strings"}); !ok {
		t.Fatal("CoversPluginTypes refused a covered type")
	}
}

func TestDispatchScheduleDefault(t *testing.T) {
	var d *Dispatch
	if d.ScheduleOrDefault() != "levels" || (&Dispatch{Schedule: "ready"}).ScheduleOrDefault() != "ready" {
		t.Fatal("ScheduleOrDefault")
	}
}
