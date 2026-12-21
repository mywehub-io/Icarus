package paths

import "testing"

var sink interface{}

func BenchmarkParse(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = Parse("/patient/address/city")
	}
}

func BenchmarkFormat(b *testing.B) {
	p := Fields("patient", "address", "city")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = p.Format()
	}
}

func BenchmarkGet(b *testing.B) {
	p := Fields("patient", "address", "city")
	v := map[string]any{"patient": map[string]any{"address": map[string]any{"city": "Example"}}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = Get(v, p)
	}
}
