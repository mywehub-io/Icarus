package flatoutput

import (
	"fmt"
	"testing"
)

func BenchmarkExtractNodeData(b *testing.B) {
	plain := map[string]interface{}{}
	for n := 0; n < 3; n++ {
		for f := 0; f < 5; f++ {
			plain[fmt.Sprintf("0f8b3c1e-node-%d-/field%d", n, f)] = "value"
			plain[fmt.Sprintf("0f8b3c1e-node-%d-/data/field%d", n, f)] = "value"
		}
	}
	rows := map[string]interface{}{}
	for i := 0; i < 200; i++ {
		rows[fmt.Sprintf("0f8b3c1e-node-1-/rows[%d]/name", i)] = "value"
		rows[fmt.Sprintf("0f8b3c1e-node-1-/rows[%d]/address/city", i)] = "value"
	}
	root := map[string]interface{}{"0f8b3c1e-node-1-/": map[string]interface{}{"a": 1}, "0f8b3c1e-node-1-/@fired": []interface{}{"out"}}
	for name, flat := range map[string]map[string]interface{}{"plain": plain, "rows": rows, "root": root} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				ExtractNodeData(flat, "0f8b3c1e-node-1")
			}
		})
	}
}
