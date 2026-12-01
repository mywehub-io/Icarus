package resolver

import (
	"bytes"
	"context"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/message"
)

// A mapping from an archive entry delivers each number with the text the producer wrote. Before
// archive.Reader.Flat decoded with jsonnum, 9007199254740993 reached the consumer as
// 9007199254740992 and 7.50 as 7.5.
func TestArchiveMappingDeliversNumbersExactly(t *testing.T) {
	doc := []byte(`{"src-/big":9007199254740993,"src-/price":7.50,"src-/tiny":0.1000000000000000055511,` +
		`"src-/count":42,"src-/rows":[{"id":9007199254740993},{"id":1}]}`)
	mappings := []message.FieldMapping{
		{SourceNodeID: "src", SourceEndpoint: "/big", DestinationEndpoints: []string{"/big"}},
		{SourceNodeID: "src", SourceEndpoint: "/price", DestinationEndpoints: []string{"/price"}},
		{SourceNodeID: "src", SourceEndpoint: "/tiny", DestinationEndpoints: []string{"/tiny"}},
		{SourceNodeID: "src", SourceEndpoint: "/count", DestinationEndpoints: []string{"/count"}},
		{SourceNodeID: "src", SourceEndpoint: "/rows//id", DestinationEndpoints: []string{"/ids"}},
	}
	fake, url := serveArchive(t, doc)
	svc := NewService(fake)
	results, err := svc.downloadAndParseBlobFiles(context.Background(),
		[]*RequiredBlobFile{{BlobURL: url, ContainsNodes: []string{"src"}}}, mappings)
	if err != nil {
		t.Fatalf("archive read: %v", err)
	}
	got := resolveVia(t, results, mappings)
	for _, want := range []string{
		`"big":9007199254740993`,
		`"price":7.50`,
		`"tiny":0.1000000000000000055511`,
		`"count":42`,
		`"ids":9007199254740993`, // the // mapping fans the rows out, one item per row
	} {
		if !bytes.Contains(got, []byte(want)) {
			t.Fatalf("resolved input lacks %s: %s", want, got)
		}
	}
}
