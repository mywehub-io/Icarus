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

// Phase 9 step 2: an entry from an older image (no inlineMemberTypes) runs only the legacy types
// inline, even when inlinePluginTypes lists more (its entry types since phase 7c step 9).
func TestCapabilityRunsInline(t *testing.T) {
	legacy := func(t string) bool { return t == "plugin-js" }
	old := Capability{InlinePluginTypes: []string{"plugin-js", "plugin-transform"}}
	if !old.RunsInline("plugin-js", legacy) || old.RunsInline("plugin-transform", legacy) {
		t.Fatal("an older entry runs only the legacy types inline")
	}
	if old.RunsInline("plugin-js", nil) {
		t.Fatal("no legacy set: nothing inline on an older entry")
	}
	cur := Capability{InlinePluginTypes: []string{"plugin-js", "plugin-transform", "plugin-hl7-operations"},
		InlineMemberTypes: []string{"plugin-js", "plugin-transform"}}
	if !cur.RunsInline("plugin-transform", legacy) || cur.RunsInline("plugin-hl7-operations", legacy) {
		t.Fatal("a current entry runs exactly its inlineMemberTypes inline")
	}
	gap := Capability{InlinePluginTypes: []string{"plugin-js"}, InlineMemberTypes: []string{"plugin-js", "plugin-redis"}}
	if gap.RunsInline("plugin-redis", legacy) {
		t.Fatal("a type missing from inlinePluginTypes is not inline")
	}
	b, err := json.Marshal(Capability{})
	if err != nil || strings.Contains(string(b), "inlineMemberTypes") {
		t.Fatalf("an entry without the list omits it: %s %v", b, err)
	}
}

func TestDispatchScheduleDefault(t *testing.T) {
	var d *Dispatch
	if d.ScheduleOrDefault() != "levels" || (&Dispatch{Schedule: "ready"}).ScheduleOrDefault() != "ready" {
		t.Fatal("ScheduleOrDefault")
	}
}

func TestEngineAndNativeEngineRoundTrip(t *testing.T) {
	var d Dispatch
	if err := json.Unmarshal([]byte(`{"planFormat":3,"segmentId":"s"}`), &d); err != nil {
		t.Fatal(err)
	}
	if d.Engine != "" || d.IsNative() {
		t.Fatal("an absent engine must read as stage 1")
	}
	b, _ := json.Marshal(d)
	if strings.Contains(string(b), "engine") {
		t.Fatalf("a stage 1 dispatch must not write engine: %s", b)
	}
	d.Engine = EngineNative
	b, _ = json.Marshal(d)
	var back Dispatch
	if err := json.Unmarshal(b, &back); err != nil || !back.IsNative() {
		t.Fatalf("native did not round trip: %s", b)
	}

	var c Capability
	if err := json.Unmarshal([]byte(`{"version":1,"planFormats":[2,3]}`), &c); err != nil || c.NativeEngine {
		t.Fatal("an absent nativeEngine must read as false")
	}
	b, _ = json.Marshal(c)
	if strings.Contains(string(b), "nativeEngine") {
		t.Fatalf("false nativeEngine must not be written: %s", b)
	}
	c.NativeEngine = true
	b, _ = json.Marshal(c)
	var cb Capability
	if err := json.Unmarshal(b, &cb); err != nil || !cb.NativeEngine || cb.Version != 1 {
		t.Fatalf("nativeEngine did not round trip: %s", b)
	}
}

func TestCheckpointKeyAndArchivePath(t *testing.T) {
	if got := CheckpointKey("", "wf", "run", "seg"); got != "wf.run.seg" {
		t.Fatalf("cloud key %q", got)
	}
	if got := CheckpointKey("r1", "wf", "run", "seg"); got != "r1.wf.run.seg" {
		t.Fatalf("runner key %q", got)
	}
	if got := NodeArchivePath("wf", "run", "seg", "n/1"); got != "results/wf/run/_checkpoints/seg/n-1.zip" {
		t.Fatalf("archive path %q", got)
	}
}

func TestDispatchTimeoutRetryLimit(t *testing.T) {
	var nilD *Dispatch
	if got := nilD.TimeoutRetryLimit(); got != 2 {
		t.Fatalf("nil dispatch: %d, want 2", got)
	}
	if got := (&Dispatch{}).TimeoutRetryLimit(); got != 2 {
		t.Fatalf("absent: %d, want 2", got)
	}
	zero, five := 0, 5
	if got := (&Dispatch{TimeoutRetries: &zero}).TimeoutRetryLimit(); got != 0 {
		t.Fatalf("0: %d", got)
	}
	if got := (&Dispatch{TimeoutRetries: &five}).TimeoutRetryLimit(); got != 5 {
		t.Fatalf("5: %d", got)
	}
	b, _ := json.Marshal(Dispatch{})
	if strings.Contains(string(b), "timeoutRetries") {
		t.Fatalf("absent field marshalled: %s", b)
	}
}
