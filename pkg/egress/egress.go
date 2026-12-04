// Package egress is the dial guard for a connection whose destination a workflow author or a
// workflow's data chooses: the HTTP Client node, and through it every service that runs one.
//
// Control is a net.Dialer Control hook. It runs after name resolution, on the address about to be
// connected to, so a hostname that resolves to a refused address, or a redirect to one, is refused
// too. It refuses the addresses that reach the host itself or its platform rather than a system the
// workflow is meant to call:
//
//   - loopback (the pod, its sidecars, the services beside a host-run process);
//   - link-local (cloud instance metadata at 169.254.169.254);
//   - unspecified (0.0.0.0 dials the local host) and multicast;
//   - Azure's platform address 168.63.129.16 (DNS, health probes, WireServer);
//   - carrier-grade NAT (100.64.0.0/10) and ranges reserved for documentation, benchmarking and
//     future use, where no real endpoint lives;
//   - an IPv6 address that carries an IPv4 address inside (NAT64, 6to4, Teredo), when the IPv4
//     address inside is any of the above (embeddedIPv4).
//
// Private ranges (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, fc00::/7) stay reachable: calling a
// system inside the customer's own network is what these nodes are for. Keeping a deployment's own
// cluster out of reach is the job of the network around it.
//
// The package imports only the standard library.
package egress

import (
	"fmt"
	"net/netip"
	"syscall"
)

// Error is a connection the egress policy refused.
type Error struct {
	Addr   netip.AddrPort
	Reason string
	// Via names the IPv4 address an IPv6 translation address leads to, when that is what was
	// refused, such as "NAT64 of 169.254.169.254".
	Via string
}

func (e *Error) Error() string {
	msg := fmt.Sprintf("blocked by SSRF egress policy: %s is a %s address", e.Addr.Addr(), e.Reason)
	if e.Via != "" {
		msg += " (" + e.Via + ")"
	}
	return msg
}

// Transient reports false (Icarus message.TransientClassifier): the refusal arrives as a failed
// dial, which a runner otherwise retries as a dependency outage, but the same destination is
// refused every time.
func (e *Error) Transient() bool { return false }

// azurePlatform is Azure's virtual public address for platform services: DNS, load balancer health
// probes and the WireServer that hands VM agents their configuration. It is reachable from every
// Azure VM and pod, and nothing a workflow calls lives there.
var azurePlatform = netip.MustParseAddr("168.63.129.16")

// carrierGradeNAT is RFC 6598. Cluster and cloud networks route internal traffic through it, so a
// destination in it is treated as internal, never as a public endpoint.
var carrierGradeNAT = netip.MustParsePrefix("100.64.0.0/10")

// reservedPrefixes are ranges where no real endpoint lives and that netip has no predicate for.
// Several are used to slip past filters. The list is nyx-agent's (Olympus
// nyx/agent/pkg/safehttp/guard.go reservedPrefixes) plus 0.0.0.0/8, so the connection tester and
// the nodes agree.
var reservedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),          // RFC 1122 "this network"
	netip.MustParsePrefix("192.0.0.0/24"),       // RFC 6890 IETF protocol assignments
	netip.MustParsePrefix("192.0.2.0/24"),       // RFC 5737 documentation
	netip.MustParsePrefix("198.51.100.0/24"),    // RFC 5737 documentation
	netip.MustParsePrefix("203.0.113.0/24"),     // RFC 5737 documentation
	netip.MustParsePrefix("198.18.0.0/15"),      // RFC 2544 benchmarking
	netip.MustParsePrefix("240.0.0.0/4"),        // RFC 1112 reserved
	netip.MustParsePrefix("255.255.255.255/32"), // limited broadcast
	netip.MustParsePrefix("fec0::/10"),          // RFC 3879 deprecated site-local
	netip.MustParsePrefix("2001:db8::/32"),      // RFC 3849 documentation
	netip.MustParsePrefix("100::/64"),           // RFC 6666 discard-only
}

// Some IPv6 prefixes carry an IPv4 address, and the network delivers the connection to that IPv4
// address. netip classifies the wrapper, not the address inside, so 64:ff9b::a9fe:a9fe, the NAT64
// form of the metadata endpoint 169.254.169.254, reads as an ordinary global address.
var (
	nat64WellKnown = netip.MustParsePrefix("64:ff9b::/96")   // RFC 6052: IPv4 in the last 32 bits
	nat64LocalUse  = netip.MustParsePrefix("64:ff9b:1::/48") // RFC 8215: see embeddedIPv4
	sixToFour      = netip.MustParsePrefix("2002::/16")      // RFC 3056: IPv4 in bits 16-47
	teredo         = netip.MustParsePrefix("2001::/32")      // RFC 4380: server and client IPv4
)

// embeddedIPv4 returns the IPv4 addresses a translation address leads to, with the name of its
// scheme, and ok false for any other address. Teredo gives two, its server and its client (stored
// with every bit inverted), and both must pass. A local-use NAT64 address gives none: the operator
// chooses its prefix length, which RFC 6052 lets be 48, 56, 64 or 96, and the IPv4 address sits in
// a different place for each. Reading every place would refuse good addresses (20.2.3.127 under a
// /64 reads as 127.0.0.0 at the /96 place), so it is refused whole.
func embeddedIPv4(a netip.Addr) (scheme string, v4 []netip.Addr, ok bool) {
	if !a.Is6() || a.Is4In6() {
		return "", nil, false
	}
	b := a.As16()
	at := func(i int) netip.Addr { return netip.AddrFrom4([4]byte{b[i], b[i+1], b[i+2], b[i+3]}) }
	switch {
	case nat64WellKnown.Contains(a):
		return "NAT64", []netip.Addr{at(12)}, true
	case nat64LocalUse.Contains(a):
		return "local-use NAT64", nil, true
	case sixToFour.Contains(a):
		return "6to4", []netip.Addr{at(2)}, true
	case teredo.Contains(a):
		client := netip.AddrFrom4([4]byte{^b[12], ^b[13], ^b[14], ^b[15]})
		return "Teredo", []netip.Addr{at(4), client}, true
	}
	return "", nil, false
}

// addrRefusal is the refused class a belongs to, or "". It knows nothing of ports.
func addrRefusal(a netip.Addr) string {
	switch {
	case !a.IsValid():
		return "invalid"
	case a.IsLoopback():
		return "loopback"
	case a.IsUnspecified():
		return "unspecified"
	case a.IsLinkLocalUnicast(), a.IsLinkLocalMulticast():
		return "link-local"
	case a.IsMulticast():
		return "multicast"
	case a == azurePlatform:
		return "Azure platform"
	case carrierGradeNAT.Contains(a):
		return "carrier-grade NAT"
	}
	for _, p := range reservedPrefixes {
		if p.Contains(a) {
			return "reserved"
		}
	}
	return ""
}

// Refusal is why ap may not be dialed, or "" when it may. via names the IPv4 address an IPv6
// translation address leads to, when that is what was refused. allowLoopbackPort, when not nil,
// re-permits plain loopback on the ports it accepts; it never applies to an address reached
// through a translator.
func Refusal(ap netip.AddrPort, allowLoopbackPort func(port uint16) bool) (reason, via string) {
	a := ap.Addr().Unmap()
	if a.IsLoopback() && allowLoopbackPort != nil && allowLoopbackPort(ap.Port()) {
		return "", ""
	}
	if r := addrRefusal(a); r != "" {
		return r, ""
	}
	scheme, v4s, ok := embeddedIPv4(a)
	if !ok {
		return "", ""
	}
	if len(v4s) == 0 {
		return scheme, ""
	}
	for _, v4 := range v4s {
		if r := addrRefusal(v4); r != "" {
			return r, scheme + " of " + v4.String()
		}
	}
	return "", ""
}

// Control returns a net.Dialer Control hook that applies the policy to every connection attempt.
// allowLoopbackPort is as for Refusal; a deployed service passes nil.
func Control(allowLoopbackPort func(port uint16) bool) func(network, address string, c syscall.RawConn) error {
	return func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil {
			// Control always receives a literal ip:port; anything else is refused rather than dialed.
			return fmt.Errorf("blocked by SSRF egress policy: cannot parse %q: %w", address, err)
		}
		if reason, via := Refusal(ap, allowLoopbackPort); reason != "" {
			return &Error{Addr: ap, Reason: reason, Via: via}
		}
		return nil
	}
}

// PortSet returns an allowLoopbackPort that accepts exactly these ports. It exists for a host-run
// local estate, whose test doubles listen on 127.0.0.1. An empty list accepts none.
func PortSet(ports []uint16) func(port uint16) bool {
	m := make(map[uint16]bool, len(ports))
	for _, p := range ports {
		m[p] = true
	}
	return func(port uint16) bool { return m[port] }
}
