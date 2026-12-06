package httpclient

import (
	"net/netip"
	"testing"
)

func TestRefusal(t *testing.T) {
	AllowLoopbackPorts([]uint16{8999})
	defer AllowLoopbackPorts(nil)
	for addr, want := range map[string]string{
		"127.0.0.1:19094":          "loopback",
		"127.0.0.1:8999":           "",
		"127.1.2.3:80":             "loopback",
		"[::1]:80":                 "loopback",
		"[::ffff:127.0.0.1]:80":    "loopback",
		"[::ffff:127.0.0.1]:8999":  "",
		"0.0.0.0:80":               "unspecified",
		"[::]:80":                  "unspecified",
		"169.254.169.254:80":       "link-local",
		"[fe80::1]:80":             "link-local",
		"224.0.0.1:80":             "link-local",
		"239.1.1.1:80":             "multicast",
		"[64:ff9b::a9fe:a9fe]:80":  "link-local", // NAT64 of 169.254.169.254
		"[64:ff9b::7f00:1]:8999":   "loopback",   // never the port exception through NAT64
		"[64:ff9b::1402:301]:443":  "",           // NAT64 of 20.2.3.1
		"[64:ff9b::a00:1]:443":     "",           // NAT64 of 10.0.0.1
		"[64:ff9b:1::a00:1]:80":    "translated IPv4",
		"[2002:a9fe:a9fe::]:80":    "translated IPv4",
		"[2001:0:4136:e378::1]:80": "translated IPv4",
		"[2001:db8::1]:443":        "",
		"[2a01:111::1]:443":        "",
		"10.0.4.17:443":            "",
		"192.168.1.10:443":         "",
		"172.16.0.1:443":           "",
		"20.90.1.1:443":            "",
	} {
		if got := refusal(netip.MustParseAddrPort(addr)); got != want {
			t.Errorf("%s: got %q, want %q", addr, got, want)
		}
	}
}
