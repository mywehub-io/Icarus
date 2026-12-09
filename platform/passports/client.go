// Package passports asks Cerberus for the passports a service sends when no person's request is
// behind its call: a job passport while it executes an Iris job, and a maintenance passport for
// housekeeping. A person's request passport is never asked for here: the service forwards the one
// it received.
//
// The client calls cerberus.PassportService by full method name with the wire messages in
// cerberuswire, so a service needs no Cerberus generated code for it. The call carries no token
// and no X-Client-Id: Cerberus names the caller by its mesh identity, which only the sidecar can
// assert, and every passport names its own organisation.
//
// A passport is reused until half its lifetime has passed, the same rule Cerberus applies, so a
// busy job asks Cerberus about once every five minutes, not once per call.
package passports

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/wehubfusion/Icarus/platform/passports/cerberuswire"
)

// The Cerberus RPCs the client calls.
const (
	MethodIssueJobPassport         = "/cerberus.PassportService/IssueJobPassport"
	MethodIssueMaintenancePassport = "/cerberus.PassportService/IssueMaintenancePassport"
)

// DefaultTimeout bounds one Cerberus call. Cerberus asks Iris about a job with a 3 s timeout of
// its own, so this leaves it room to answer.
const DefaultTimeout = 5 * time.Second

// staleMargin is how much lifetime a cached passport must have left to be sent when Cerberus
// cannot be reached: enough for the call it is attached to.
const staleMargin = 2 * time.Minute

var (
	// ErrDisabled is every answer of a client made without a Cerberus connection.
	ErrDisabled = errors.New("passports: no Cerberus connection")
	// ErrInvalidAnswer is returned when Cerberus answers with no token, the wrong passport type or
	// an expiry already past. It never happens with a Cerberus that matches the wire messages.
	ErrInvalidAnswer = errors.New("passports: invalid answer from Cerberus")
)

// Options configures a Client.
type Options struct {
	// Timeout bounds each Cerberus call. Zero means DefaultTimeout.
	Timeout time.Duration
	// Logger records each passport fetched and each stale one sent. Nil logs nothing.
	Logger *zap.Logger
}

// Client fetches and reuses passports. It is safe for concurrent use.
type Client struct {
	conn    grpc.ClientConnInterface
	timeout time.Duration
	logger  *zap.Logger
	now     func() time.Time

	mu       sync.Mutex
	cache    map[string]entry
	inflight map[string]*flight
}

type entry struct {
	token     string
	refreshAt time.Time
	expiresAt time.Time
}

type flight struct {
	done  chan struct{}
	token string
	err   error
}

// NewClient returns a client that calls Cerberus on conn. With conn nil every call returns
// ErrDisabled, so a service can wire the client before Cerberus is configured and keep its
// existing token until it is.
func NewClient(conn grpc.ClientConnInterface, opts Options) *Client {
	if opts.Timeout <= 0 {
		opts.Timeout = DefaultTimeout
	}
	if opts.Logger == nil {
		opts.Logger = zap.NewNop()
	}
	return &Client{
		conn:     conn,
		timeout:  opts.Timeout,
		logger:   opts.Logger,
		now:      time.Now,
		cache:    map[string]entry{},
		inflight: map[string]*flight{},
	}
}

// Enabled reports whether the client has a Cerberus connection.
func (c *Client) Enabled() bool { return c != nil && c.conn != nil }

// Job returns a job passport for jobID, an Iris job id (JOB-<uuid>) the calling service is
// executing. Cerberus issues one only to the executor its catalogue names for the job's kind,
// and only while the job is queued or running: after the job ends the call fails with
// FailedPrecondition. The error keeps Cerberus's gRPC status.
func (c *Client) Job(ctx context.Context, jobID string) (string, error) {
	jobID = strings.TrimSpace(jobID)
	if jobID == "" {
		return "", errors.New("passports: job id is empty")
	}
	return c.get(ctx, "job\x00"+jobID, func(ctx context.Context) (*cerberuswire.Passport, error) {
		resp := &cerberuswire.IssueJobPassportResponse{}
		err := c.conn.Invoke(ctx, MethodIssueJobPassport, &cerberuswire.IssueJobPassportRequest{JobId: jobID}, resp)
		return resp.GetPassport(), err
	}, cerberuswire.PassportType_PASSPORT_TYPE_JOB, zap.String("job_id", jobID))
}

// Maintenance returns a maintenance passport for purpose, one of the purposes Cerberus lists for
// the calling service (passport.maintenancePurposes). It names no person and no organisation.
// The error keeps Cerberus's gRPC status: PermissionDenied when the purpose is not listed.
func (c *Client) Maintenance(ctx context.Context, purpose string) (string, error) {
	purpose = strings.TrimSpace(purpose)
	if purpose == "" {
		return "", errors.New("passports: purpose is empty")
	}
	return c.get(ctx, "maintenance\x00"+purpose, func(ctx context.Context) (*cerberuswire.Passport, error) {
		resp := &cerberuswire.IssueMaintenancePassportResponse{}
		err := c.conn.Invoke(ctx, MethodIssueMaintenancePassport, &cerberuswire.IssueMaintenancePassportRequest{Purpose: purpose}, resp)
		return resp.GetPassport(), err
	}, cerberuswire.PassportType_PASSPORT_TYPE_MAINTENANCE, zap.String("purpose", purpose))
}

// get returns the cached passport for key while it is before its half-life, or fetches a new one.
// Concurrent callers for one key share a single Cerberus call.
func (c *Client) get(ctx context.Context, key string, fetch func(context.Context) (*cerberuswire.Passport, error), want cerberuswire.PassportType, field zap.Field) (string, error) {
	if !c.Enabled() {
		return "", ErrDisabled
	}
	c.mu.Lock()
	now := c.now()
	if e, ok := c.cache[key]; ok && now.Before(e.refreshAt) {
		c.mu.Unlock()
		return e.token, nil
	}
	if f, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		select {
		case <-f.done:
			return f.token, f.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	f := &flight{done: make(chan struct{})}
	c.inflight[key] = f
	c.mu.Unlock()

	f.token, f.err = c.fetch(ctx, key, fetch, want, field)

	c.mu.Lock()
	delete(c.inflight, key)
	c.mu.Unlock()
	close(f.done)
	return f.token, f.err
}

func (c *Client) fetch(ctx context.Context, key string, fetch func(context.Context) (*cerberuswire.Passport, error), want cerberuswire.PassportType, field zap.Field) (string, error) {
	// A fresh outgoing context: nothing the service was going to send onward (a person's
	// authorization, an X-Client-Id) rides along to Cerberus.
	cctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(ctx, metadata.MD{}), c.timeout)
	defer cancel()
	p, err := fetch(cctx)
	if err == nil {
		err = valid(p, want, c.now())
	}
	if err != nil {
		if token, ok := c.stale(key, err); ok {
			c.logger.Warn("passports: Cerberus unreachable, sending the passport issued earlier", field, zap.Error(err))
			return token, nil
		}
		return "", fmt.Errorf("passports: %s passport: %w", label(want), err)
	}

	now := c.now()
	expiresAt := p.GetExpiresAt().AsTime()
	c.mu.Lock()
	c.sweep(now)
	c.cache[key] = entry{token: p.GetToken(), refreshAt: now.Add(expiresAt.Sub(now) / 2), expiresAt: expiresAt}
	c.mu.Unlock()
	c.logger.Debug("passports: passport issued", field, zap.String("passport_id", p.GetId()), zap.Time("expires_at", expiresAt))
	return p.GetToken(), nil
}

// stale returns the cached passport for key when Cerberus could not be reached and the passport
// still has staleMargin to live. A refusal (a finished job, a purpose no longer listed) never
// falls back: the error is Cerberus's decision, not its absence.
func (c *Client) stale(key string, err error) (string, bool) {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
	default:
		if !errors.Is(err, context.DeadlineExceeded) {
			return "", false
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.cache[key]
	if !ok || !c.now().Add(staleMargin).Before(e.expiresAt) {
		return "", false
	}
	return e.token, true
}

// sweep drops passports that have expired, so finished jobs do not stay in the cache. Called with
// mu held.
func (c *Client) sweep(now time.Time) {
	for k, e := range c.cache {
		if !now.Before(e.expiresAt) {
			delete(c.cache, k)
		}
	}
}

func valid(p *cerberuswire.Passport, want cerberuswire.PassportType, now time.Time) error {
	switch {
	case p.GetToken() == "":
		return fmt.Errorf("%w: no token", ErrInvalidAnswer)
	case p.GetType() != want:
		return fmt.Errorf("%w: passport type %s, want %s", ErrInvalidAnswer, p.GetType(), want)
	case p.GetExpiresAt() == nil || !now.Before(p.GetExpiresAt().AsTime()):
		return fmt.Errorf("%w: expiry missing or past", ErrInvalidAnswer)
	}
	return nil
}

func label(t cerberuswire.PassportType) string {
	if t == cerberuswire.PassportType_PASSPORT_TYPE_MAINTENANCE {
		return "maintenance"
	}
	return "job"
}
