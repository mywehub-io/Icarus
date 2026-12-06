package httpclient

import (
	"fmt"
	"net/netip"
	"sync/atomic"
	"syscall"
)

// The HTTP Client node takes its URL from a connection or from the run's data, so whoever can
// author or trigger a workflow chooses where the host connects. The dial refuses the addresses that
// reach the host itself or its platform rather than a system the workflow is meant to call:
// loopback (the pod, its sidecars, the services beside a host-run process), link-local (cloud
// instance metadata at 169.254.169.254), unspecified (0.0.0.0 dials the local host), multicast, and
// the IPv6 prefixes that carry an IPv4 address inside them (NAT64, 6to4, Teredo).
// The check runs on the resolved address of every connection, so a hostname that resolves to one of
// them, or a redirect to one, is refused too.
//
// Private ranges stay reachable: calling a system inside the customer's own network is what the
// node is for. With HTTP_PROXY or HTTPS_PROXY set, the dial is to the proxy, and the proxy decides.

// EgressError is a connection the egress policy refused.
type EgressError struct {
	Addr   netip.AddrPort
	Reason string
}

func (e *EgressError) Error() string {
	return fmt.Sprintf("blocked by SSRF egress policy: %s is a %s address", e.Addr.Addr(), e.Reason)
}

// Transient reports false (message.TransientClassifier): the refusal arrives as a failed dial,
// which the runner otherwise retries as a dependency outage, but the same URL is refused every
// time.
func (e *EgressError) Transient() bool { return false }

// translationPrefixes carry an IPv4 address inside an IPv6 one. netip classifies the wrapper, not
// the address inside, so 64:ff9b::a9fe:a9fe, the NAT64 form of the metadata endpoint
// 169.254.169.254, reads as an ordinary global address, and on a NAT64 network the gateway
// delivers it there. These three are refused outright: nothing a workflow legitimately calls needs
// one. The same list as Elysium's MLLP Send guard and nyx-agent's TCP tester.
var translationPrefixes = []netip.Prefix{
	netip.MustParsePrefix("64:ff9b:1::/48"), // RFC 8215 local-use NAT64: where the IPv4 sits varies
	netip.MustParsePrefix("2002::/16"),      // RFC 3056 6to4
	netip.MustParsePrefix("2001::/32"),      // RFC 4380 Teredo
}

// nat64 is the RFC 6052 well-known prefix, with the IPv4 address in its last 32 bits. On an
// IPv6-only network DNS64 answers every IPv4-only host with one, so it is judged by that IPv4
// address rather than refused: 64:ff9b::1402:301 (20.2.3.1) passes, 64:ff9b::a9fe:a9fe does not.
var nat64 = netip.MustParsePrefix("64:ff9b::/96")

var loopbackPorts atomic.Pointer[map[uint16]bool]

// AllowLoopbackPorts re-permits loopback destinations on these ports, and nothing else. It exists
// for a host-run local estate, whose test doubles listen on 127.0.0.1; a deployed Elysium leaves it
// empty. Call it once, during startup. An empty list refuses every loopback port.
func AllowLoopbackPorts(ports []uint16) {
	m := make(map[uint16]bool, len(ports))
	for _, p := range ports {
		m[p] = true
	}
	loopbackPorts.Store(&m)
}

// refusal is why ap may not be dialed, or "" when it may.
func refusal(ap netip.AddrPort) string {
	a := ap.Addr().Unmap()
	if a.IsLoopback() {
		if m := loopbackPorts.Load(); m != nil && (*m)[ap.Port()] {
			return ""
		}
	}
	if r := addrRefusal(a); r != "" {
		return r
	}
	if nat64.Contains(a) {
		b := a.As16()
		// The loopback port exception never applies through a translator.
		return addrRefusal(netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]}))
	}
	for _, p := range translationPrefixes {
		if p.Contains(a) {
			return "translated IPv4"
		}
	}
	return ""
}

// addrRefusal is the refused class a belongs to, or "". It knows nothing of ports.
func addrRefusal(a netip.Addr) string {
	switch {
	case a.IsLoopback():
		return "loopback"
	case a.IsUnspecified():
		return "unspecified"
	case a.IsLinkLocalUnicast(), a.IsLinkLocalMulticast():
		return "link-local"
	case a.IsMulticast():
		return "multicast"
	}
	return ""
}

// guardDial is the dialer's Control hook: it runs after resolution, on the address about to be
// connected to.
func guardDial(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		// Control always receives a literal ip:port; anything else is refused rather than dialed.
		return fmt.Errorf("blocked by SSRF egress policy: cannot parse %q: %w", address, err)
	}
	if reason := refusal(ap); reason != "" {
		return &EgressError{Addr: ap, Reason: reason}
	}
	return nil
}
