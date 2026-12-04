package httpclient

import (
	"errors"
	"testing"
)

// The address classes are tested in pkg/egress. This checks the node's wiring: guardDial applies
// that policy with the ports AllowLoopbackPorts stored, and its refusals match EgressError.
func TestGuardDial(t *testing.T) {
	AllowLoopbackPorts([]uint16{8999})
	defer AllowLoopbackPorts(nil)
	for addr, wantRefused := range map[string]bool{
		"127.0.0.1:8999":          false, // a listed local-estate port
		"127.0.0.1:19094":         true,
		"[::ffff:127.0.0.1]:8999": false,
		"[64:ff9b::7f00:1]:8999":  true, // never through a translator
		"169.254.169.254:80":      true,
		"[64:ff9b::a9fe:a9fe]:80": true,
		"168.63.129.16:80":        true,
		"[2001:db8::1]:443":       true,
		"[64:ff9b::1402:301]:443": false,
		"10.0.4.17:443":           false,
		"20.90.1.1:443":           false,
	} {
		err := guardDial("tcp", addr, nil)
		if refused := err != nil; refused != wantRefused {
			t.Errorf("%s: refused %v, want %v (%v)", addr, refused, wantRefused, err)
			continue
		}
		var e *EgressError
		if wantRefused && !errors.As(err, &e) {
			t.Errorf("%s: want *EgressError, got %T", addr, err)
		}
	}
	AllowLoopbackPorts(nil)
	if guardDial("tcp", "127.0.0.1:8999", nil) == nil {
		t.Fatal("after AllowLoopbackPorts(nil), port 8999 must be refused")
	}
}
