package storage

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"golang.org/x/net/http2"
)

// MaxConnsPerStorageHost is the most connections the blob clients of one process open to one
// storage account, and also how many they keep open to reuse. A request past it waits for a
// connection to come free.
//
// The two are one number on purpose. When more connections may be open than are kept, a burst
// closes the extra ones as soon as they are idle and opens them again a moment later, and every
// request that opens one pays for a TLS handshake just when the process has most to do.
//
// Everything in the process that uses the account shares it. Code that runs storage requests in the
// background should size itself as a share of it, so that a request a caller waits for does not
// queue behind background work.
//
// A request must not hold a connection to the account while it waits for another one: enough of
// them at once would wait for each other. The downloads of this package read the whole body before
// they return, so they never do.
//
// azcore's default transport keeps 10 and has no cap.
const MaxConnsPerStorageHost = 256

// sharedHTTPClient is the one HTTP client every blob client in the process uses: the service
// client and the per-URL clients built for ranged reads, so all of them draw on one pool of warm
// connections.
var sharedHTTPClient = newSharedHTTPClient()

// newSharedHTTPClient copies azcore's default HTTP client (azcore runtime
// transport_default_http_client.go), HTTP/2 health-check ping included, except for the pool:
// MaxConnsPerStorageHost per host, and an idle total that leaves room for a second host.
func newSharedHTTPClient() *http.Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          2 * MaxConnsPerStorageHost,
		MaxIdleConnsPerHost:   MaxConnsPerStorageHost,
		MaxConnsPerHost:       MaxConnsPerStorageHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion:    tls.VersionTLS12,
			Renegotiation: tls.RenegotiateFreelyAsClient,
		},
	}
	if h2, err := http2.ConfigureTransports(transport); err == nil {
		// As azcore: ping a connection idle for 10 s, and close it if the ping gets no answer in 5 s.
		h2.ReadIdleTimeout = 10 * time.Second
		h2.PingTimeout = 5 * time.Second
	}
	return &http.Client{Transport: transport}
}

// clientOptions returns the azcore options every blob client is built with. insecureHTTP allows a
// shared key over plain HTTP, which only Azurite uses.
func clientOptions(insecureHTTP bool) azcore.ClientOptions {
	return azcore.ClientOptions{
		Transport:                       sharedHTTPClient,
		InsecureAllowCredentialWithHTTP: insecureHTTP,
	}
}
