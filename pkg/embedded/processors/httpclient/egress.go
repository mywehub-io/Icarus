package httpclient

import (
	"sync/atomic"
	"syscall"

	"github.com/wehubfusion/Icarus/pkg/egress"
)

// The HTTP Client node takes its URL from a connection or from the run's data, so whoever can
// author or trigger a workflow chooses where the host connects. Every dial, the request's and the
// OAuth2 sign-in's, goes through the egress policy of pkg/egress: loopback, link-local (cloud
// instance metadata), unspecified, multicast, Azure's platform address, carrier-grade NAT, reserved
// ranges, and an IPv6 address whose IPv4 address inside (NAT64, 6to4, Teredo) is one of them, are
// refused. The check runs on the resolved address of every connection, so a hostname that resolves
// to one of them, or a redirect to one, is refused too.
//
// Private ranges stay reachable: calling a system inside the customer's own network is what the
// node is for. With HTTP_PROXY or HTTPS_PROXY set, the dial is to the proxy, and the proxy decides.

// EgressError is a connection the egress policy refused. It is egress.Error, kept under this name
// for callers that match it with errors.As.
type EgressError = egress.Error

var loopbackPorts atomic.Pointer[map[uint16]bool]

// AllowLoopbackPorts re-permits loopback destinations on these ports, and nothing else. It exists
// for a host-run local estate, whose test doubles listen on 127.0.0.1; a deployed Elysium leaves it
// empty. Call it once, during startup. An empty list refuses every loopback port. It never
// re-permits an address reached through an IPv6 translation prefix.
func AllowLoopbackPorts(ports []uint16) {
	m := make(map[uint16]bool, len(ports))
	for _, p := range ports {
		m[p] = true
	}
	loopbackPorts.Store(&m)
}

func loopbackPortAllowed(port uint16) bool {
	m := loopbackPorts.Load()
	return m != nil && (*m)[port]
}

// guardDial is the dialer's Control hook: it runs after resolution, on the address about to be
// connected to.
var guardDial func(network, address string, c syscall.RawConn) error = egress.Control(loopbackPortAllowed)
