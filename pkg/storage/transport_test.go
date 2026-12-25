package storage

import (
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBlobClientsShareOneTunedTransport(t *testing.T) {
	for _, insecure := range []bool{false, true} {
		opts := clientOptions(insecure)
		if opts.Transport != sharedHTTPClient {
			t.Fatalf("insecure=%v: transport is not the shared client", insecure)
		}
		if opts.InsecureAllowCredentialWithHTTP != insecure {
			t.Fatalf("insecure=%v: InsecureAllowCredentialWithHTTP = %v", insecure, opts.InsecureAllowCredentialWithHTTP)
		}
	}
	tr := sharedHTTPClient.Transport.(*http.Transport)
	if tr.MaxIdleConnsPerHost != MaxConnsPerStorageHost || tr.MaxConnsPerHost != MaxConnsPerStorageHost {
		t.Fatalf("MaxIdleConnsPerHost = %d, MaxConnsPerHost = %d, want %d for both: a cap above the idle pool closes connections it needs again",
			tr.MaxIdleConnsPerHost, tr.MaxConnsPerHost, MaxConnsPerStorageHost)
	}
	if tr.MaxIdleConns < MaxConnsPerStorageHost {
		t.Fatalf("MaxIdleConns = %d closes one host's connections below %d", tr.MaxIdleConns, MaxConnsPerStorageHost)
	}
}

// Bursts of twice the cap: every request is answered, and no connection is closed and opened again.
func TestBurstsPastTheCapReuseConnections(t *testing.T) {
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		time.Sleep(5 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			opened.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()

	client := newSharedHTTPClient()
	defer client.CloseIdleConnections()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	client.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots

	for burst := 0; burst < 4; burst++ {
		var wg sync.WaitGroup
		for i := 0; i < 2*MaxConnsPerStorageHost; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := client.Get(srv.URL)
				if err != nil {
					t.Errorf("request failed: %v", err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusCreated {
					t.Errorf("status %d", resp.StatusCode)
				}
			}()
		}
		wg.Wait()
	}
	if n := opened.Load(); n > MaxConnsPerStorageHost {
		t.Fatalf("%d connections opened over four bursts, want at most %d", n, MaxConnsPerStorageHost)
	}
}
