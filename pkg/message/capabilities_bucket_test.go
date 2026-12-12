package message

import (
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/segment"
)

func TestCapabilitiesBucketConfigMatchesSegmentConstants(t *testing.T) {
	c := CapabilitiesBucketConfig()
	if c.Bucket != segment.CapabilitiesBucket || c.TTL != segment.CapabilityTTL || c.History != 1 {
		t.Fatalf("config %+v", c)
	}
}
