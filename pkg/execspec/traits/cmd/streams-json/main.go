// Command streams-json prints the per-plugin stream table (traits.Streams) as a JSON object from base
// stream to durable prefix, the shape of the Atlas runner template's EXECUTOR_STREAMS. Atlas keeps
// its output as scripts/nats-keys/tests/testdata/executor_streams.json and tests that the template's
// map equals it (segments-and-arrays phase 8 step 1):
//
//	go run github.com/wehubfusion/Icarus/pkg/execspec/traits/cmd/streams-json@<tag> \
//	  > scripts/nats-keys/tests/testdata/executor_streams.json
package main

import (
	"encoding/json"
	"os"

	"github.com/wehubfusion/Icarus/pkg/execspec/traits"
)

func main() {
	out := map[string]string{}
	for _, r := range traits.Streams() {
		out[r.BaseStream] = r.DurablePrefix
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", "  ")
	if err := e.Encode(out); err != nil {
		os.Exit(1)
	}
}
