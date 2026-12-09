// Package svid gives a runner component the client certificate it presents at WeHub's internal
// gateway: the Runner's X.509 SPIFFE certificate, spiffe://runners.<env domain>/runner/<runner id>,
// which Epistates issues through the heartbeat and Proxenos keeps as one secret, svid--pem, in the
// Runner's NATS credentials vault (<uniqueId>natskv). See the Proxeny README, "Runner certificates
// for the internal gateway".
//
// A Source reads that secret (or a file holding the same PEM), checks it, keeps it, and reads it
// again on a timer, so a renewed certificate is picked up without a restart. Its TLS config gives
// the current certificate to every new handshake through GetClientCertificate, so gRPC, HTTP and
// NATS WebSocket clients built once at startup present each renewal.
//
// Fail closed: when the switch is on, New refuses to return a Source without a usable certificate,
// and a certificate that expires without a renewal makes every later handshake fail rather than
// go out without one. With the switch off, FromEnv returns nil and the component connects exactly
// as before.
//
// The package does not import the Azure SDK. A component that reads Key Vault passes a SecretReader,
// the same interface its NATS credentials reader (pkg/natscreds in each component) already has.
package svid

import (
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// DefaultSecret is the Key Vault secret Proxenos writes the certificate to.
const DefaultSecret = "svid--pem"

// DefaultRefresh is how often a Source reads the secret again. Epistates renews a certificate once
// fewer than 12 hours are left on a 24 hour one, so minutes are ample.
const DefaultRefresh = 5 * time.Minute

// DefaultFirstWait is how long New waits for a first usable certificate. On a fresh Runner the
// components start before Proxenos has stored one: it arrives with a heartbeat answer, within a
// minute or two of registration. Waiting, rather than exiting at once, keeps the platform from
// counting the start as a failed deployment; nothing connects in the meantime.
const DefaultFirstWait = 5 * time.Minute

// firstWaitInterval is how often New tries again while it waits.
const firstWaitInterval = 10 * time.Second

// readTimeout bounds one read of the secret.
const readTimeout = 10 * time.Second

// ErrNoCertificate is returned by GetClientCertificate when the Source holds no certificate that is
// valid now. The handshake fails: the call does not go out without one.
var ErrNoCertificate = errors.New("svid: no valid runner certificate")

// SecretReader reads the current value of one secret by name.
type SecretReader interface {
	ReadSecret(ctx context.Context, name string) (string, error)
}

// Config says where the certificate is.
type Config struct {
	// File is a path to the PEM: certificate, runner CA certificate, PKCS #8 private key. When set,
	// Reader is not used.
	File string
	// Reader and Secret read the PEM from a vault. Secret defaults to DefaultSecret.
	Reader SecretReader
	Secret string
	// Refresh is how often the PEM is read again. Defaults to DefaultRefresh.
	Refresh time.Duration
	// FirstWait is how long New keeps trying for a first usable certificate before it fails. Zero
	// tries once. FromEnv sets DefaultFirstWait unless the WAIT variable says otherwise.
	FirstWait time.Duration
	// RootCAs verifies the internal gateway's server certificate. Nil uses the system roots.
	RootCAs *x509.CertPool
	// Logger defaults to a no-op logger.
	Logger *zap.Logger
	// now is for tests.
	now func() time.Time
	// retryEvery is for tests; defaults to firstWaitInterval.
	retryEvery time.Duration
}

// Identity is one checked certificate.
type Identity struct {
	// Certificate holds the chain (certificate, then the runner CA) and the private key.
	Certificate tls.Certificate
	// ID is the certificate's SPIFFE id, spiffe://<trust domain>/runner/<runner id>.
	ID string
	// NotAfter is the certificate's expiry.
	NotAfter time.Time
}

// Parse checks a PEM in the form Proxenos writes: the certificate, the runner CA certificate and
// the PKCS #8 private key (PRIVATE KEY), in that order. The certificate must match the key, carry
// exactly one spiffe:// URI naming a runner, allow client authentication and be valid at now, and
// be signed by the CA beside it. Errors never quote the PEM.
func Parse(pemBytes []byte, now time.Time) (*Identity, error) {
	var certs []*x509.Certificate
	var raw [][]byte
	var key crypto.PrivateKey
	rest := pemBytes
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		switch block.Type {
		case "CERTIFICATE":
			c, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, fmt.Errorf("svid: certificate %d does not parse: %w", len(certs)+1, err)
			}
			certs = append(certs, c)
			raw = append(raw, block.Bytes)
		case "PRIVATE KEY":
			if key != nil {
				return nil, errors.New("svid: more than one private key")
			}
			k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
			if err != nil {
				return nil, errors.New("svid: private key is not PKCS #8")
			}
			key = k
		default:
			return nil, fmt.Errorf("svid: unexpected PEM block %q", block.Type)
		}
	}
	if len(certs) != 2 {
		return nil, fmt.Errorf("svid: want the certificate and the runner CA, got %d certificates", len(certs))
	}
	if key == nil {
		return nil, errors.New("svid: no private key")
	}
	leaf, ca := certs[0], certs[1]

	signer, ok := key.(crypto.Signer)
	if !ok || !publicKeysEqual(signer.Public(), leaf.PublicKey) {
		return nil, errors.New("svid: private key does not match the certificate")
	}
	if len(leaf.URIs) != 1 {
		return nil, fmt.Errorf("svid: want exactly one URI in the certificate, got %d", len(leaf.URIs))
	}
	id := leaf.URIs[0]
	if err := checkRunnerID(id); err != nil {
		return nil, err
	}
	if !hasClientAuth(leaf) {
		return nil, errors.New("svid: certificate does not allow client authentication")
	}
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return nil, fmt.Errorf("svid: certificate is not valid now (valid %s to %s)",
			leaf.NotBefore.UTC().Format(time.RFC3339), leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	if err := leaf.CheckSignatureFrom(ca); err != nil {
		return nil, errors.New("svid: certificate is not signed by the CA beside it")
	}
	return &Identity{
		Certificate: tls.Certificate{Certificate: raw, PrivateKey: key, Leaf: leaf},
		ID:          id.String(),
		NotAfter:    leaf.NotAfter,
	}, nil
}

func checkRunnerID(u *url.URL) error {
	if u.Scheme != "spiffe" || u.Host == "" {
		return errors.New("svid: certificate URI is not a SPIFFE id")
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if len(parts) != 2 || parts[0] != "runner" || parts[1] == "" {
		return errors.New("svid: certificate URI does not name a runner (spiffe://<trust domain>/runner/<id>)")
	}
	return nil
}

func hasClientAuth(c *x509.Certificate) bool {
	for _, u := range c.ExtKeyUsage {
		if u == x509.ExtKeyUsageClientAuth || u == x509.ExtKeyUsageAny {
			return true
		}
	}
	return false
}

func publicKeysEqual(a, b crypto.PublicKey) bool {
	type equaler interface{ Equal(crypto.PublicKey) bool }
	e, ok := a.(equaler)
	return ok && e.Equal(b)
}

// Source keeps the current certificate and reads it again on a timer.
type Source struct {
	cfg     Config
	current atomic.Pointer[Identity]

	mu      sync.Mutex
	started bool
}

// New reads the certificate and returns a Source holding it. While there is none, or it does not
// pass Parse, it tries again every few seconds for up to FirstWait, then fails; it also fails at once
// when Config names no place to read it from. The caller then does not start, rather than call WeHub
// without its certificate.
func New(ctx context.Context, cfg Config) (*Source, error) {
	if cfg.Secret == "" {
		cfg.Secret = DefaultSecret
	}
	if cfg.Refresh <= 0 {
		cfg.Refresh = DefaultRefresh
	}
	if cfg.Logger == nil {
		cfg.Logger = zap.NewNop()
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	if cfg.File == "" && cfg.Reader == nil {
		return nil, errors.New("svid: no file and no secret reader to read the runner certificate from")
	}
	if cfg.retryEvery <= 0 {
		cfg.retryEvery = firstWaitInterval
	}
	s := &Source{cfg: cfg}
	deadline := time.Now().Add(cfg.FirstWait)
	for {
		err := s.Reload(ctx)
		if err == nil {
			return s, nil
		}
		if cfg.FirstWait <= 0 || !time.Now().Add(cfg.retryEvery).Before(deadline) {
			return nil, err
		}
		cfg.Logger.Warn("No usable runner certificate yet; waiting for Proxenos to store one",
			zap.Error(err), zap.Duration("retry_in", cfg.retryEvery), zap.Time("gives_up_at", deadline))
		select {
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err())
		case <-time.After(cfg.retryEvery):
		}
	}
}

// Reload reads and checks the certificate now. On success it replaces the one held; on failure the
// one held is kept until it expires, and the error is returned.
func (s *Source) Reload(ctx context.Context) error {
	data, err := s.read(ctx)
	if err != nil {
		return err
	}
	id, err := Parse(data, s.cfg.now())
	if err != nil {
		return err
	}
	prev := s.current.Swap(id)
	if prev == nil || !prev.NotAfter.Equal(id.NotAfter) {
		s.cfg.Logger.Info("Runner certificate loaded",
			zap.String("spiffe_id", id.ID), zap.Time("not_after", id.NotAfter))
	}
	return nil
}

func (s *Source) read(ctx context.Context) ([]byte, error) {
	if s.cfg.File != "" {
		b, err := os.ReadFile(s.cfg.File)
		if err != nil {
			return nil, fmt.Errorf("svid: read %s: %w", s.cfg.File, err)
		}
		return b, nil
	}
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	v, err := s.cfg.Reader.ReadSecret(ctx, s.cfg.Secret)
	if err != nil {
		return nil, fmt.Errorf("svid: read secret %s: %w", s.cfg.Secret, err)
	}
	return []byte(v), nil
}

// Run reads the certificate again every Refresh until ctx ends. Start it once, in a goroutine. A
// failed read is logged and the certificate held is kept; once that one expires, handshakes fail.
func (s *Source) Run(ctx context.Context) {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()

	t := time.NewTicker(s.cfg.Refresh)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.Reload(ctx); err != nil {
				fields := []zap.Field{zap.Error(err)}
				if cur := s.current.Load(); cur != nil {
					fields = append(fields, zap.Time("held_not_after", cur.NotAfter))
				}
				s.cfg.Logger.Warn("Runner certificate could not be read again; keeping the one held", fields...)
			}
		}
	}
}

// Current returns the certificate held, or nil.
func (s *Source) Current() *Identity { return s.current.Load() }

// GetClientCertificate is a tls.Config callback. It returns the certificate held while it is valid,
// and ErrNoCertificate otherwise, so the handshake fails rather than go out without one.
func (s *Source) GetClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	id := s.current.Load()
	if id == nil || !s.cfg.now().Before(id.NotAfter) {
		return nil, ErrNoCertificate
	}
	return &id.Certificate, nil
}

// TLSConfig is the client TLS config for the internal gateway: TLS 1.2 or later, the gateway's
// certificate verified against RootCAs (or the system roots), and the runner certificate presented
// on every handshake. Use it for gRPC (credentials.NewTLS), HTTP (http.Transport.TLSClientConfig)
// and NATS over WebSocket (nats.Secure). Each call returns a new config.
func (s *Source) TLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion:           tls.VersionTLS12,
		RootCAs:              s.cfg.RootCAs,
		GetClientCertificate: s.GetClientCertificate,
	}
}
