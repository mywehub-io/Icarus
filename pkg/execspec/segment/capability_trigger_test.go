package segment

import (
	"encoding/json"
	"strings"
	"testing"
)

// Phase 9 step 5: triggerEntry is optional, false when absent, and written only when true, so an
// entry from an older image reads as a pod that cannot run a trigger with folded members.
func TestCapabilityTriggerEntryRoundTrip(t *testing.T) {
	var c Capability
	if err := json.Unmarshal([]byte(`{"version":1,"planFormats":[2,3],"nativeEngine":true}`), &c); err != nil || c.TriggerEntry {
		t.Fatalf("an absent triggerEntry must read as false: %v %+v", err, c)
	}
	b, _ := json.Marshal(c)
	if strings.Contains(string(b), "triggerEntry") {
		t.Fatalf("false triggerEntry must not be written: %s", b)
	}
	c.TriggerEntry = true
	b, _ = json.Marshal(c)
	var back Capability
	if err := json.Unmarshal(b, &back); err != nil || !back.TriggerEntry || back.Version != 1 || !back.NativeEngine {
		t.Fatalf("triggerEntry did not round trip: %s", b)
	}
}
