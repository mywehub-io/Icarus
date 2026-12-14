package segment

import (
	"encoding/json"
	"testing"
)

// connectorStepInline round-trips and is left out when false, so an older Zeus reads an entry from a
// newer pod unchanged and a newer Zeus reads an older pod's entry as false.
func TestCapabilityConnectorStepInlineJSON(t *testing.T) {
	data, err := json.Marshal(Capability{PodID: "p", ConnectorStepInline: true})
	if err != nil {
		t.Fatal(err)
	}
	var back Capability
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if !back.ConnectorStepInline {
		t.Fatalf("connectorStepInline lost: %s", data)
	}
	data, _ = json.Marshal(Capability{PodID: "p"})
	var raw map[string]any
	_ = json.Unmarshal(data, &raw)
	if _, ok := raw["connectorStepInline"]; ok {
		t.Fatalf("false connectorStepInline written: %s", data)
	}
}
