package httpclient

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// resetPoolForTest gives the next request a fresh pool with lim (zero: the defaults).
func resetPoolForTest(t *testing.T, lim PoolLimits) {
	t.Helper()
	poolMu.Lock()
	poolStarted = false
	poolLimits = DefaultPoolLimits
	poolMu.Unlock()
	requestTransportOnce = sync.Once{}
	tokenTransportOnce = sync.Once{}
	requestTransport, tokenTransport = nil, nil
	if lim != (PoolLimits{}) {
		if err := SetPoolLimits(lim); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if requestTransport != nil {
			requestTransport.CloseIdleConnections()
		}
	})
}

// countingServer counts the new connections it accepts.
func countingServer(t *testing.T, h http.Handler) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var conns atomic.Int32
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, &conns
}

func allowServerPort(t *testing.T, srv *httptest.Server) {
	t.Helper()
	u, _ := url.Parse(srv.URL)
	p, _ := strconv.Atoi(u.Port())
	AllowLoopbackPorts([]uint16{uint16(p)})
	t.Cleanup(func() { AllowLoopbackPorts(nil) })
}

func get(t *testing.T, c *http.Client, u string) (int, error) {
	t.Helper()
	resp, err := c.Get(u)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func TestPoolReusesOneConnectionAcrossCalls(t *testing.T) {
	resetPoolForTest(t, PoolLimits{})
	srv, conns := countingServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") }))
	allowServerPort(t, srv)
	for i := 0; i < 2; i++ {
		// A new client per request, as the node makes, over the shared transport.
		if _, err := get(t, streamingClient("n", nil, false), srv.URL); err != nil {
			t.Fatal(err)
		}
	}
	if n := conns.Load(); n != 1 {
		t.Fatalf("new connections = %d for two sequential calls, want 1", n)
	}
}

func TestPoolStillRefusesALoopbackPortNotAllowed(t *testing.T) {
	resetPoolForTest(t, PoolLimits{})
	allowed, _ := countingServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	other, _ := countingServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	allowServerPort(t, allowed)
	if _, err := get(t, streamingClient("n", nil, false), allowed.URL); err != nil {
		t.Fatal(err)
	}
	_, err := get(t, streamingClient("n", nil, false), other.URL)
	var egress *EgressError
	if !errors.As(err, &egress) {
		t.Fatalf("call to a loopback port not allowed: %v, want the egress refusal", err)
	}
}

func TestPoolKeepsTheRedirectPolicyPerRequest(t *testing.T) {
	resetPoolForTest(t, PoolLimits{})
	srv, _ := countingServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/end", http.StatusTemporaryRedirect)
			return
		}
		_, _ = io.WriteString(w, "end")
	}))
	allowServerPort(t, srv)
	// A request that carried a body does not follow a redirect (redirectPolicy).
	status, err := get(t, streamingClient("n", nil, true), srv.URL+"/start")
	if err != nil || status != http.StatusTemporaryRedirect {
		t.Fatalf("with a body: status %d, err %v; want the 307 itself", status, err)
	}
	status, err = get(t, streamingClient("n", nil, false), srv.URL+"/start")
	if err != nil || status != http.StatusOK {
		t.Fatalf("without a body: status %d, err %v; want the redirect followed", status, err)
	}
}

func TestSetPoolLimitsAppliesBeforeFirstUseOnly(t *testing.T) {
	resetPoolForTest(t, PoolLimits{IdleTimeout: 7 * time.Second, MaxIdlePerHost: 3, MaxIdle: 9})
	tr := sharedRequestTransport()
	if tr.IdleConnTimeout != 7*time.Second || tr.MaxIdleConnsPerHost != 3 || tr.MaxIdleConns != 9 {
		t.Fatalf("limits not applied: %v %d %d", tr.IdleConnTimeout, tr.MaxIdleConnsPerHost, tr.MaxIdleConns)
	}
	if err := SetPoolLimits(PoolLimits{MaxIdle: 1}); !errors.Is(err, ErrPoolInUse) {
		t.Fatalf("SetPoolLimits after first use: %v, want ErrPoolInUse", err)
	}
	if tr.MaxIdleConns != 9 {
		t.Fatal("a late SetPoolLimits changed the pool")
	}
}

func TestPoolClosesAnIdleConnectionAfterTheIdleTimeout(t *testing.T) {
	resetPoolForTest(t, PoolLimits{IdleTimeout: 100 * time.Millisecond})
	srv, conns := countingServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	allowServerPort(t, srv)
	if _, err := get(t, streamingClient("n", nil, false), srv.URL); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := get(t, streamingClient("n", nil, false), srv.URL); err != nil {
		t.Fatal(err)
	}
	if n := conns.Load(); n != 2 {
		t.Fatalf("new connections = %d, want 2: the idle one must have been closed", n)
	}
}

func TestPoolConcurrentCallsAcrossServers(t *testing.T) {
	resetPoolForTest(t, PoolLimits{})
	var ports []uint16
	var servers []*httptest.Server
	for i := 0; i < 3; i++ {
		srv, _ := countingServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") }))
		u, _ := url.Parse(srv.URL)
		p, _ := strconv.Atoi(u.Port())
		ports = append(ports, uint16(p))
		servers = append(servers, srv)
	}
	AllowLoopbackPorts(ports)
	t.Cleanup(func() { AllowLoopbackPorts(nil) })
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if status, err := get(t, streamingClient("n", nil, false), servers[i%3].URL); err != nil || status != 200 {
				errs <- errors.New("call failed")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
