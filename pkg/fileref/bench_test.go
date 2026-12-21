package fileref

import (
	"strings"
	"testing"
)

var benchID = strings.Repeat("a", 36)

func BenchmarkParse(b *testing.B) {
	ref := Value(FileRef{Path: "results/w/r/n/a.csv", Size: 10, ContentType: ContentTypeCSV})
	other := map[string]interface{}{"id": 1, "name": "x"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		Parse(ref)
		Parse(other)
	}
}

func BenchmarkPathFor(b *testing.B) {
	n := 7
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		PathFor(benchID, benchID, benchID, "/payload", PathOptions{ParentNodeID: benchID, Index: &n, Ext: "csv"})
	}
}

func BenchmarkInRun(b *testing.B) {
	ref := FileRef{Path: PathFor(benchID, benchID, benchID, "/payload", PathOptions{Ext: "csv"})}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		InRun(ref, benchID, benchID)
	}
}

func BenchmarkExtensionFor(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ExtensionFor("text/csv; charset=utf-8")
		ExtensionFor("application/pdf")
	}
}
