package svid

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

var t0 = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	der  []byte
}

func newCA(t *testing.T, cn string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             t0.Add(-365 * 24 * time.Hour),
		NotAfter:              t0.Add(365 * 24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{cert: cert, key: key, der: der}
}

type leafOpts struct {
	uris      []string
	eku       []x509.ExtKeyUsage
	notBefore time.Time
	notAfter  time.Time
	serial    int64
}

func defaultLeaf() leafOpts {
	return leafOpts{
		uris:      []string{"spiffe://runners.uat.example/runner/r-123"},
		eku:       []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		notBefore: t0.Add(-time.Minute),
		notAfter:  t0.Add(24 * time.Hour),
		serial:    2,
	}
}

// issue returns the PEM Proxenos writes: certificate, CA certificate, PKCS #8 key.
func (ca *testCA) issue(t *testing.T, o leafOpts) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	return ca.issueWithKey(t, o, key, key)
}

func (ca *testCA) issueWithKey(t *testing.T, o leafOpts, certKey, pemKey *ecdsa.PrivateKey) []byte {
	t.Helper()
	var uris []*url.URL
	for _, s := range o.uris {
		u, err := url.Parse(s)
		require.NoError(t, err)
		uris = append(uris, u)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(o.serial),
		NotBefore:    o.notBefore,
		NotAfter:     o.notAfter,
		URIs:         uris,
		ExtKeyUsage:  o.eku,
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &certKey.PublicKey, ca.key)
	require.NoError(t, err)
	pk, err := x509.MarshalPKCS8PrivateKey(pemKey)
	require.NoError(t, err)
	var b strings.Builder
	require.NoError(t, pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: der}))
	require.NoError(t, pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: ca.der}))
	require.NoError(t, pem.Encode(&b, &pem.Block{Type: "PRIVATE KEY", Bytes: pk}))
	return []byte(b.String())
}

func TestParseAcceptsProxenosFormat(t *testing.T) {
	ca := newCA(t, "runner CA")
	id, err := Parse(ca.issue(t, defaultLeaf()), t0)
	require.NoError(t, err)
	assert.Equal(t, "spiffe://runners.uat.example/runner/r-123", id.ID)
	assert.Equal(t, t0.Add(24*time.Hour), id.NotAfter)
	assert.Len(t, id.Certificate.Certificate, 2, "chain carries the certificate and the runner CA")
	assert.NotNil(t, id.Certificate.Leaf)
}

func TestParseRefuses(t *testing.T) {
	ca := newCA(t, "runner CA")
	keyA, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	keyB, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)

	mod := func(f func(*leafOpts)) []byte {
		o := defaultLeaf()
		f(&o)
		return ca.issue(t, o)
	}
	good := ca.issue(t, defaultLeaf())
	blocks := splitPEM(t, good)

	cases := map[string]struct {
		pem  []byte
		want string
	}{
		"empty":            {nil, "got 0 certificates"},
		"no key":           {join(blocks[0], blocks[1]), "no private key"},
		"no CA":            {join(blocks[0], blocks[2]), "got 1 certificates"},
		"key mismatch":     {ca.issueWithKey(t, defaultLeaf(), keyA, keyB), "does not match"},
		"two URIs":         {mod(func(o *leafOpts) { o.uris = append(o.uris, "spiffe://x/runner/y") }), "exactly one URI"},
		"no URI":           {mod(func(o *leafOpts) { o.uris = nil }), "exactly one URI"},
		"not spiffe":       {mod(func(o *leafOpts) { o.uris = []string{"https://runners.uat.example/runner/r"} }), "not a SPIFFE id"},
		"not a runner":     {mod(func(o *leafOpts) { o.uris = []string{"spiffe://cluster.local/ns/x/sa/y"} }), "does not name a runner"},
		"empty runner id":  {mod(func(o *leafOpts) { o.uris = []string{"spiffe://runners.uat.example/runner/"} }), "does not name a runner"},
		"server auth only": {mod(func(o *leafOpts) { o.eku = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth} }), "client authentication"},
		"expired":          {mod(func(o *leafOpts) { o.notAfter = t0 }), "not valid now"},
		"not yet valid":    {mod(func(o *leafOpts) { o.notBefore = t0.Add(time.Minute) }), "not valid now"},
		"RSA key header":   {join(blocks[0], blocks[1], pemBlock("EC PRIVATE KEY", []byte{1})), "unexpected PEM block"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(tc.pem, t0)
			require.Error(t, err)
			if tc.want != "" {
				assert.Contains(t, err.Error(), tc.want)
			}
			assert.NotContains(t, err.Error(), "BEGIN", "errors never quote the PEM")
		})
	}
}

func TestParseRefusesCertificateNotSignedByCABeside(t *testing.T) {
	ca := newCA(t, "runner CA")
	other := newCA(t, "other CA")
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leaf := splitPEM(t, other.issueWithKey(t, defaultLeaf(), key, key))
	pemBytes := join(leaf[0], splitPEM(t, ca.issue(t, defaultLeaf()))[1], leaf[2])
	_, err := Parse(pemBytes, t0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not signed by the CA beside it")
}

func splitPEM(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var out [][]byte
	for {
		var blk *pem.Block
		blk, b = pem.Decode(b)
		if blk == nil {
			break
		}
		out = append(out, pem.EncodeToMemory(blk))
	}
	require.Len(t, out, 3)
	return out
}

func join(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func pemBlock(typ string, b []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: b})
}

type fakeReader struct {
	mu    sync.Mutex
	value string
	err   error
	calls int
	names []string
}

func (f *fakeReader) set(v string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.value, f.err = v, err
}

func (f *fakeReader) ReadSecret(_ context.Context, name string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.names = append(f.names, name)
	return f.value, f.err
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) get() time.Time  { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *clock) set(t time.Time) { c.mu.Lock(); defer c.mu.Unlock(); c.now = t }

func TestNewFailsClosed(t *testing.T) {
	ctx := context.Background()

	_, err := New(ctx, Config{})
	require.Error(t, err, "no source configured")

	r := &fakeReader{}
	r.set("", errors.New("vault down"))
	_, err = New(ctx, Config{Reader: r, now: func() time.Time { return t0 }})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "vault down")

	r.set("not a pem", nil)
	_, err = New(ctx, Config{Reader: r, now: func() time.Time { return t0 }})
	require.Error(t, err)

	_, err = New(ctx, Config{File: filepath.Join(t.TempDir(), "missing.pem")})
	require.Error(t, err)
}

func TestSourceReadsDefaultSecret(t *testing.T) {
	ca := newCA(t, "runner CA")
	r := &fakeReader{}
	r.set(string(ca.issue(t, defaultLeaf())), nil)
	s, err := New(context.Background(), Config{Reader: r, now: func() time.Time { return t0 }})
	require.NoError(t, err)
	assert.Equal(t, []string{"svid--pem"}, r.names)
	assert.Equal(t, "spiffe://runners.uat.example/runner/r-123", s.Current().ID)
}

func TestReloadKeepsLastGoodUntilExpiry(t *testing.T) {
	ca := newCA(t, "runner CA")
	clk := &clock{now: t0}
	r := &fakeReader{}
	first := defaultLeaf()
	first.notAfter = t0.Add(time.Hour)
	r.set(string(ca.issue(t, first)), nil)

	s, err := New(context.Background(), Config{Reader: r, now: clk.get})
	require.NoError(t, err)
	got, err := s.GetClientCertificate(nil)
	require.NoError(t, err)
	assert.Equal(t, first.notAfter, got.Leaf.NotAfter)

	// The vault is unreachable: the held certificate stays in use.
	r.set("", errors.New("vault down"))
	require.Error(t, s.Reload(context.Background()))
	_, err = s.GetClientCertificate(nil)
	require.NoError(t, err)

	// A renewal arrives and replaces it.
	second := defaultLeaf()
	second.serial = 3
	second.notAfter = t0.Add(25 * time.Hour)
	r.set(string(ca.issue(t, second)), nil)
	require.NoError(t, s.Reload(context.Background()))
	got, err = s.GetClientCertificate(nil)
	require.NoError(t, err)
	assert.Equal(t, second.notAfter, got.Leaf.NotAfter)

	// No more renewals and the held one expires: handshakes fail.
	r.set("", errors.New("vault down"))
	clk.set(second.notAfter)
	require.Error(t, s.Reload(context.Background()))
	_, err = s.GetClientCertificate(nil)
	assert.ErrorIs(t, err, ErrNoCertificate)
}

func TestReloadRefusesExpiredRenewal(t *testing.T) {
	ca := newCA(t, "runner CA")
	clk := &clock{now: t0}
	r := &fakeReader{}
	r.set(string(ca.issue(t, defaultLeaf())), nil)
	s, err := New(context.Background(), Config{Reader: r, now: clk.get})
	require.NoError(t, err)

	stale := defaultLeaf()
	stale.notAfter = t0.Add(-time.Second)
	stale.notBefore = t0.Add(-time.Hour)
	r.set(string(ca.issue(t, stale)), nil)
	require.Error(t, s.Reload(context.Background()))
	assert.Equal(t, t0.Add(24*time.Hour), s.Current().NotAfter, "the good certificate is kept")
}

func TestRunPicksUpRenewalFromFile(t *testing.T) {
	ca := newCA(t, "runner CA")
	path := filepath.Join(t.TempDir(), "svid.pem")
	require.NoError(t, os.WriteFile(path, ca.issue(t, defaultLeaf()), 0o600))

	s, err := New(context.Background(), Config{File: path, Refresh: 10 * time.Millisecond, now: func() time.Time { return t0 }})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	renewed := defaultLeaf()
	renewed.serial = 9
	renewed.notAfter = t0.Add(30 * time.Hour)
	require.NoError(t, os.WriteFile(path, ca.issue(t, renewed), 0o600))

	require.Eventually(t, func() bool {
		return s.Current().NotAfter.Equal(renewed.notAfter)
	}, 2*time.Second, 5*time.Millisecond)
}

// TestTLSHandshakePresentsCertificate checks the config end to end: a server that requires a
// certificate from the runner CA accepts the client, and sees the SPIFFE id.
func TestTLSHandshakePresentsCertificate(t *testing.T) {
	now := time.Now()
	ca := newCA(t, "runner CA")
	o := defaultLeaf()
	o.notBefore, o.notAfter = now.Add(-time.Minute), now.Add(time.Hour)
	r := &fakeReader{}
	r.set(string(ca.issue(t, o)), nil)

	var gotURI string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if len(req.TLS.PeerCertificates) > 0 && len(req.TLS.PeerCertificates[0].URIs) == 1 {
			gotURI = req.TLS.PeerCertificates[0].URIs[0].String()
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}
	srv.StartTLS()
	defer srv.Close()

	s, err := New(context.Background(), Config{Reader: r, RootCAs: srvPool(srv)})
	require.NoError(t, err)

	cfg := s.TLSConfig()
	assert.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}
	resp, err := client.Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	assert.Equal(t, "spiffe://runners.uat.example/runner/r-123", gotURI)
}

func TestTLSHandshakeFailsWithoutValidCertificate(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	srv.StartTLS()
	defer srv.Close()

	s := &Source{cfg: Config{RootCAs: srvPool(srv), now: time.Now}} // holds nothing
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: s.TLSConfig()}}
	_, err := client.Get(srv.URL)
	require.Error(t, err)
	assert.Contains(t, err.Error(), ErrNoCertificate.Error())
}

func srvPool(srv *httptest.Server) *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(srv.Certificate())
	return p
}

func TestFromEnvOffReturnsNil(t *testing.T) {
	for _, v := range []string{"", "false", "0"} {
		t.Setenv("TEST_SVID_ENABLED", v)
		s, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
		require.NoError(t, err)
		assert.Nil(t, s)
	}
}

func TestFromEnvRejectsBadSwitch(t *testing.T) {
	t.Setenv("TEST_SVID_ENABLED", "yes please")
	_, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.Error(t, err)
}

func TestFromEnvOnFailsClosed(t *testing.T) {
	t.Setenv("TEST_SVID_ENABLED", "true")
	_, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.Error(t, err, "no file and no vault")

	_, err = FromEnv(context.Background(), "TEST_SVID_", EnvOptions{DefaultVaultURL: "https://v.vault.azure.net/"})
	require.Error(t, err, "vault but no reader")

	t.Setenv("TEST_SVID_REFRESH", "soon")
	_, err = FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.Error(t, err)
}

func TestFromEnvUsesNATSVaultAndSecretOverride(t *testing.T) {
	ca := newCA(t, "runner CA")
	o := defaultLeaf()
	o.notBefore, o.notAfter = time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	r := &fakeReader{}
	r.set(string(ca.issue(t, o)), nil)

	t.Setenv("TEST_SVID_ENABLED", "true")
	t.Setenv("TEST_SVID_SECRET", "custom--pem")
	t.Setenv("TEST_SVID_REFRESH", "1m")
	var gotVault string
	s, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{
		DefaultVaultURL: "https://natskv.vault.azure.net/",
		NewReader:       func(u string) (SecretReader, error) { gotVault = u; return r, nil },
	})
	require.NoError(t, err)
	require.NotNil(t, s)
	assert.Equal(t, "https://natskv.vault.azure.net/", gotVault)
	assert.Equal(t, []string{"custom--pem"}, r.names)
	assert.Equal(t, time.Minute, s.cfg.Refresh)

	t.Setenv("TEST_SVID_KEYVAULT_URL", "https://other.vault.azure.net/")
	_, err = FromEnv(context.Background(), "TEST_SVID_", EnvOptions{
		DefaultVaultURL: "https://natskv.vault.azure.net/",
		NewReader:       func(u string) (SecretReader, error) { gotVault = u; return r, nil },
	})
	require.NoError(t, err)
	assert.Equal(t, "https://other.vault.azure.net/", gotVault)
}

func TestFromEnvServerCAFile(t *testing.T) {
	ca := newCA(t, "runner CA")
	o := defaultLeaf()
	o.notBefore, o.notAfter = time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	dir := t.TempDir()
	svidPath := filepath.Join(dir, "svid.pem")
	require.NoError(t, os.WriteFile(svidPath, ca.issue(t, o), 0o600))

	t.Setenv("TEST_SVID_ENABLED", "true")
	t.Setenv("TEST_SVID_FILE", svidPath)

	bad := filepath.Join(dir, "bad.pem")
	require.NoError(t, os.WriteFile(bad, []byte("nothing"), 0o600))
	t.Setenv("TEST_SVID_SERVER_CA_FILE", bad)
	_, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.Error(t, err)

	good := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(good, pemBlock("CERTIFICATE", ca.der), 0o600))
	t.Setenv("TEST_SVID_SERVER_CA_FILE", good)
	s, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.NoError(t, err)
	assert.NotNil(t, s.TLSConfig().RootCAs)
}

func TestFromEnvServerCAText(t *testing.T) {
	ca := newCA(t, "runner CA")
	o := defaultLeaf()
	o.notBefore, o.notAfter = time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	dir := t.TempDir()
	svidPath := filepath.Join(dir, "svid.pem")
	require.NoError(t, os.WriteFile(svidPath, ca.issue(t, o), 0o600))

	t.Setenv("TEST_SVID_ENABLED", "true")
	t.Setenv("TEST_SVID_FILE", svidPath)

	t.Setenv("TEST_SVID_SERVER_CA", "nothing")
	_, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.Error(t, err)

	gatewayCA := string(pemBlock("CERTIFICATE", ca.der))
	t.Setenv("TEST_SVID_SERVER_CA", gatewayCA)
	s, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.NoError(t, err)
	assert.NotNil(t, s.TLSConfig().RootCAs)

	file := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(file, []byte(gatewayCA), 0o600))
	t.Setenv("TEST_SVID_SERVER_CA_FILE", file)
	_, err = FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.ErrorContains(t, err, "not both")
}

func TestDeploymentHeaderGRPC(t *testing.T) {
	var got metadata.MD
	invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		got, _ = metadata.FromOutgoingContext(ctx)
		return nil
	}
	ic := UnaryDeploymentInterceptor()

	require.NoError(t, ic(context.Background(), "/m", nil, nil, nil, invoker))
	assert.Empty(t, got.Get(DeploymentHeader))

	require.NoError(t, ic(WithDeployment(context.Background(), "dep-1"), "/m", nil, nil, nil, invoker))
	assert.Equal(t, []string{"dep-1"}, got.Get(DeploymentHeader))

	var gotStream metadata.MD
	streamer := func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		gotStream, _ = metadata.FromOutgoingContext(ctx)
		return nil, nil
	}
	_, err := StreamDeploymentInterceptor()(WithDeployment(context.Background(), "dep-2"), nil, nil, "/m", streamer)
	require.NoError(t, err)
	assert.Equal(t, []string{"dep-2"}, gotStream.Get(DeploymentHeader))
}

type captureRT struct{ req *http.Request }

func (c *captureRT) RoundTrip(r *http.Request) (*http.Response, error) {
	c.req = r
	return &http.Response{StatusCode: 200, Body: http.NoBody, Request: r}, nil
}

func TestDeploymentHeaderHTTP(t *testing.T) {
	base := &captureRT{}
	rt := DeploymentTransport{Base: base}

	req, _ := http.NewRequest(http.MethodGet, "https://gw.example/x", nil)
	_, err := rt.RoundTrip(req)
	require.NoError(t, err)
	assert.Empty(t, base.req.Header.Get(DeploymentHeader))

	req, _ = http.NewRequestWithContext(WithDeployment(context.Background(), "dep-3"), http.MethodGet, "https://gw.example/x", nil)
	_, err = rt.RoundTrip(req)
	require.NoError(t, err)
	assert.Equal(t, "dep-3", base.req.Header.Get(DeploymentHeader))
	assert.Empty(t, req.Header.Get(DeploymentHeader), "the caller's request is not changed")
}

func TestNewWaitsForTheFirstCertificate(t *testing.T) {
	ca := newCA(t, "runner CA")
	r := &fakeReader{}
	r.set("", errors.New("secret not found"))
	go func() {
		time.Sleep(30 * time.Millisecond)
		r.set(string(ca.issue(t, defaultLeaf())), nil)
	}()
	s, err := New(context.Background(), Config{Reader: r, FirstWait: 2 * time.Second, retryEvery: 10 * time.Millisecond,
		now: func() time.Time { return t0 }})
	require.NoError(t, err)
	assert.Equal(t, "spiffe://runners.uat.example/runner/r-123", s.Current().ID)
}

func TestNewGivesUpAfterFirstWait(t *testing.T) {
	r := &fakeReader{}
	r.set("", errors.New("secret not found"))
	start := time.Now()
	_, err := New(context.Background(), Config{Reader: r, FirstWait: 100 * time.Millisecond, retryEvery: 10 * time.Millisecond,
		now: func() time.Time { return t0 }})
	require.ErrorContains(t, err, "secret not found")
	assert.Less(t, time.Since(start), time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = New(ctx, Config{Reader: r, FirstWait: time.Hour, retryEvery: 10 * time.Millisecond, now: func() time.Time { return t0 }})
	require.ErrorIs(t, err, context.Canceled)
}

func TestFromEnvWait(t *testing.T) {
	t.Setenv("TEST_SVID_ENABLED", "true")
	t.Setenv("TEST_SVID_FILE", filepath.Join(t.TempDir(), "missing.pem"))

	t.Setenv("TEST_SVID_WAIT", "soon")
	_, err := FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.ErrorContains(t, err, "TEST_SVID_WAIT")

	t.Setenv("TEST_SVID_WAIT", "0")
	start := time.Now()
	_, err = FromEnv(context.Background(), "TEST_SVID_", EnvOptions{})
	require.Error(t, err)
	assert.Less(t, time.Since(start), time.Second)
}
