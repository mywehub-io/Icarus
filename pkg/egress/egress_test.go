package egress

import (
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"
)

func TestRefusal(t *testing.T) {
	allow := PortSet([]uint16{8999})
	for _, tc := range []struct {
		addr, reason, via string
	}{
		// Unchanged classes.
		{"127.0.0.1:19094", "loopback", ""},
		{"127.0.0.1:8999", "", ""}, // a listed local-estate port
		{"127.1.2.3:80", "loopback", ""},
		{"[::1]:80", "loopback", ""},
		{"[::ffff:127.0.0.1]:80", "loopback", ""},
		{"[::ffff:127.0.0.1]:8999", "", ""},
		{"0.0.0.0:80", "unspecified", ""},
		{"[::]:80", "unspecified", ""},
		{"169.254.169.254:80", "link-local", ""},
		{"[fe80::1]:80", "link-local", ""},
		{"224.0.0.1:80", "link-local", ""},
		{"239.1.1.1:80", "multicast", ""},
		{"[ff05::1]:80", "multicast", ""},

		// New classes.
		{"168.63.129.16:80", "Azure platform", ""},
		{"168.63.129.16:32526", "Azure platform", ""},
		{"[::ffff:168.63.129.16]:80", "Azure platform", ""},
		{"100.64.1.1:443", "carrier-grade NAT", ""},
		{"100.127.255.254:443", "carrier-grade NAT", ""},
		{"0.1.2.3:80", "reserved", ""},
		{"192.0.0.8:80", "reserved", ""},
		{"192.0.2.1:80", "reserved", ""},
		{"198.51.100.7:80", "reserved", ""},
		{"203.0.113.10:80", "reserved", ""},
		{"198.18.0.1:80", "reserved", ""},
		{"240.0.0.1:80", "reserved", ""},
		{"255.255.255.255:80", "reserved", ""},
		{"[fec0::1]:80", "reserved", ""},
		{"[2001:db8::1]:443", "reserved", ""},
		{"[100::1]:80", "reserved", ""},

		// NAT64: the IPv4 address inside decides.
		{"[64:ff9b::1402:301]:443", "", ""},                                     // 20.2.3.1, public
		{"[64:ff9b::a00:1]:443", "", ""},                                        // 10.0.0.1, private, as plain
		{"[64:ff9b::a9fe:a9fe]:80", "link-local", "NAT64 of 169.254.169.254"},   // metadata
		{"[64:ff9b::7f00:1]:8999", "loopback", "NAT64 of 127.0.0.1"},            // no port exception through a translator
		{"[64:ff9b::a83f:8110]:80", "Azure platform", "NAT64 of 168.63.129.16"}, // WireServer
		{"[64:ff9b::6440:101]:80", "carrier-grade NAT", "NAT64 of 100.64.1.1"},  // CGNAT
		{"[64:ff9b::]:80", "unspecified", "NAT64 of 0.0.0.0"},                   // the prefix itself
		{"[64:ff9b::c000:201]:80", "reserved", "NAT64 of 192.0.2.1"},            // documentation
		{"[64:ff9b::e000:1]:80", "link-local", "NAT64 of 224.0.0.1"},            // link-local multicast
		{"[64:ff9b::ef01:101]:80", "multicast", "NAT64 of 239.1.1.1"},           // multicast

		// Local-use NAT64: where the IPv4 address sits is the operator's choice, so it is refused.
		{"[64:ff9b:1::1402:301]:443", "local-use NAT64", ""},
		{"[64:ff9b:1:abcd::1]:443", "local-use NAT64", ""},

		// 6to4: IPv4 in bits 16-47.
		{"[2002:1402:301::1]:443", "", ""},
		{"[2002:a9fe:a9fe::]:80", "link-local", "6to4 of 169.254.169.254"},
		{"[2002:7f00:1::1]:80", "loopback", "6to4 of 127.0.0.1"},

		// Teredo: server in bits 32-63, client inverted in the last 32 bits; either refuses.
		{"[2001:0:4136:e378:8000:63bf:ebfd:fcfe]:443", "", ""},                         // server 65.54.227.120, client 20.2.3.1
		{"[2001:0:7f00:1:8000:63bf:ebfd:fcfe]:443", "loopback", "Teredo of 127.0.0.1"}, // server loopback
		{"[2001:0:4136:e378:8000:63bf:5601:5601]:443", "link-local", "Teredo of 169.254.169.254"},
		{"[2001:0:4136:e378::1]:443", "reserved", "Teredo of 255.255.255.254"}, // client inverted from 0.0.0.1

		// Allowed, as before.
		{"10.0.4.17:443", "", ""},
		{"192.168.1.10:443", "", ""},
		{"172.16.0.1:443", "", ""},
		{"20.90.1.1:443", "", ""},
		{"[::ffff:10.0.0.5]:443", "", ""},
		{"[fd00::1]:443", "", ""},
		{"[2001:4860:4860::8888]:443", "", ""}, // 2001: but not 2001:0::/32
		{"[2a01:111::1]:443", "", ""},
	} {
		reason, via := Refusal(netip.MustParseAddrPort(tc.addr), allow)
		if reason != tc.reason || via != tc.via {
			t.Errorf("%s: got (%q, %q), want (%q, %q)", tc.addr, reason, via, tc.reason, tc.via)
		}
	}
}

func TestRefusalNilAllowRefusesEveryLoopbackPort(t *testing.T) {
	if reason, _ := Refusal(netip.MustParseAddrPort("127.0.0.1:8999"), nil); reason != "loopback" {
		t.Fatalf("nil allowLoopbackPort must refuse loopback, got %q", reason)
	}
	if reason, _ := Refusal(netip.MustParseAddrPort("127.0.0.1:8999"), PortSet(nil)); reason != "loopback" {
		t.Fatalf("an empty PortSet must refuse loopback, got %q", reason)
	}
}

func TestControl(t *testing.T) {
	control := Control(nil)
	err := control("tcp6", "[64:ff9b::a9fe:a9fe]:80", nil)
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("want *Error, got %T %v", err, err)
	}
	want := "blocked by SSRF egress policy: 64:ff9b::a9fe:a9fe is a link-local address (NAT64 of 169.254.169.254)"
	if err.Error() != want {
		t.Fatalf("message:\n got %q\nwant %q", err.Error(), want)
	}
	if e.Transient() {
		t.Fatal("a refusal must not be transient")
	}
	if err := control("tcp4", "169.254.169.254:80", nil); err == nil ||
		err.Error() != "blocked by SSRF egress policy: 169.254.169.254 is a link-local address" {
		t.Fatalf("plain refusal message: %v", err)
	}
	if err := control("tcp4", "20.90.1.1:443", nil); err != nil {
		t.Fatalf("public address refused: %v", err)
	}
	if err := control("tcp", "not-an-address", nil); err == nil || !strings.Contains(err.Error(), "blocked by SSRF egress policy") {
		t.Fatalf("unparseable address: %v", err)
	}
}

// TestControlThroughDialer proves the hook refuses before any packet leaves: the dial of the NAT64
// metadata address fails with *Error, not with a network error.
func TestControlThroughDialer(t *testing.T) {
	d := net.Dialer{Control: Control(nil)}
	_, err := d.Dial("tcp", "[64:ff9b::a9fe:a9fe]:80")
	var e *Error
	if !errors.As(err, &e) || e.Via != "NAT64 of 169.254.169.254" {
		t.Fatalf("want the NAT64 refusal, got %v", err)
	}
}
