package httpclient

import (
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// PoolLimits bounds the process-wide connection pool of the HTTP Client (segments-and-arrays phase
// 2 step 2.3). A zero field keeps its default.
type PoolLimits struct {
	// IdleTimeout closes a pooled connection that has been idle this long. Default 30 s.
	IdleTimeout time.Duration
	// MaxIdlePerHost is how many idle connections are kept per host. Default 16.
	MaxIdlePerHost int
	// MaxIdle is how many idle connections are kept across all hosts. Default 256.
	MaxIdle int
}

// DefaultPoolLimits are the pool's limits when SetPoolLimits is not called.
var DefaultPoolLimits = PoolLimits{IdleTimeout: 30 * time.Second, MaxIdlePerHost: 16, MaxIdle: 256}

// ErrPoolInUse is returned by SetPoolLimits once a request has used the pool: the limits are fixed
// at first use, and a later call changes nothing.
var ErrPoolInUse = errors.New("httpclient: the connection pool is already in use; the limits were not changed")

var (
	poolMu      sync.Mutex
	poolLimits  = DefaultPoolLimits
	poolStarted bool

	requestTransportOnce sync.Once
	requestTransport     *http.Transport
	tokenTransportOnce   sync.Once
	tokenTransport       *http.Transport
)

// SetPoolLimits sets the pool's limits. Call it once at start-up, before the first request; once the
// pool is in use it returns ErrPoolInUse and changes nothing.
func SetPoolLimits(l PoolLimits) error {
	poolMu.Lock()
	defer poolMu.Unlock()
	if poolStarted {
		return ErrPoolInUse
	}
	if l.IdleTimeout <= 0 {
		l.IdleTimeout = DefaultPoolLimits.IdleTimeout
	}
	if l.MaxIdlePerHost <= 0 {
		l.MaxIdlePerHost = DefaultPoolLimits.MaxIdlePerHost
	}
	if l.MaxIdle <= 0 {
		l.MaxIdle = DefaultPoolLimits.MaxIdle
	}
	poolLimits = l
	return nil
}

// limitsForUse marks the pool in use and returns its limits.
func limitsForUse() PoolLimits {
	poolMu.Lock()
	defer poolMu.Unlock()
	poolStarted = true
	return poolLimits
}

// newPooledTransport is http.DefaultTransport's settings with the egress policy at dial, the given
// timeouts and the pool's limits. The policy runs on every dial, after resolution, so a pooled
// connection was checked for the same scheme, host and port it is reused for.
func newPooledTransport(dialTimeout, headerTimeout time.Duration) *http.Transport {
	l := limitsForUse()
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DialContext = (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second, Control: guardDial}).DialContext
	t.ResponseHeaderTimeout = headerTimeout
	t.IdleConnTimeout = l.IdleTimeout
	t.MaxIdleConnsPerHost = l.MaxIdlePerHost
	t.MaxIdleConns = l.MaxIdle
	return t
}

// sharedRequestTransport is the one transport every HTTP Client request uses, across tenants. A
// connection carries no credential: headers, credentials and tokens are set on each request, and
// redirect rules live on each request's own http.Client.
func sharedRequestTransport() *http.Transport {
	requestTransportOnce.Do(func() {
		requestTransport = newPooledTransport(30*time.Second, responseHeaderTimeout)
	})
	return requestTransport
}

// sharedTokenTransport is the OAuth2 sign-in's transport. It is separate because its response header
// timeout is the sign-in's (a transport setting).
func sharedTokenTransport() *http.Transport {
	tokenTransportOnce.Do(func() {
		tokenTransport = newPooledTransport(tokenTimeout, tokenTimeout)
	})
	return tokenTransport
}
