package jobs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/metadata"
)

// JobPassports issues the job passport an executor sends while it works on an Iris job.
// *passports.Client satisfies it.
type JobPassports interface {
	// Enabled reports whether passports can be had at all.
	Enabled() bool
	// Job returns a job passport for jobID.
	Job(ctx context.Context, jobID string) (string, error)
}

var (
	// ErrPassportsOff is JobPassport's answer when the coordinator does not run jobs under
	// passports. The caller keeps the token it sends today.
	ErrPassportsOff = errors.New("jobs: job passports are off")
	// ErrNoPassport means the coordinator runs jobs under passports and the passport the call
	// needs could not be had: Begin was given no request passport, or Cerberus issued no job
	// passport. The call is not made; it never falls back to another token.
	ErrNoPassport = errors.New("jobs: no passport")
)

// PassportsEnabled reports whether the coordinator runs jobs under passports
// (Options.Passports set and enabled).
func (c *Coordinator) PassportsEnabled() bool {
	return c != nil && c.opts.Passports != nil && c.opts.Passports.Enabled()
}

// JobPassport returns the job passport for ref's job, for the job's work to send in place of the
// person's token or the service's own. It returns ErrPassportsOff when passports are off, so the
// caller keeps today's token, and an error wrapping ErrNoPassport (and Cerberus's gRPC status)
// when passports are on and there is none: a ref with no job, or a refusal or failure at
// Cerberus. The work must then not go ahead.
func (c *Coordinator) JobPassport(ctx context.Context, ref JobRef) (string, error) {
	if !c.PassportsEnabled() {
		return "", ErrPassportsOff
	}
	if ref.JobID == "" {
		return "", fmt.Errorf("%w: the work names no job", ErrNoPassport)
	}
	token, err := c.opts.Passports.Job(ctx, ref.JobID)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrNoPassport, err)
	}
	return token, nil
}

// OutgoingContext returns ctx with its outgoing gRPC metadata carrying ref's job passport as
// authorization, in place of any authorization and X-Client-Id already there: the passport names
// the organisation. With passports off it returns ctx unchanged. With passports on and no
// passport to be had it returns the JobPassport error, and the call must not be made.
func (c *Coordinator) OutgoingContext(ctx context.Context, ref JobRef) (context.Context, error) {
	token, err := c.JobPassport(ctx, ref)
	if errors.Is(err, ErrPassportsOff) {
		return ctx, nil
	}
	if err != nil {
		return ctx, err
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Delete("authorization")
	md.Delete("x-client-id")
	md.Set("authorization", "Bearer "+token)
	return metadata.NewOutgoingContext(ctx, md), nil
}

// requestPassport returns the passport Begin sends Iris: the token Options.RequestPassport gives,
// when it is a person's passport, a request passport or a staff passport. A staff passport is the
// one Apollo's staff delete forwards from the admin gateway; it names no organisation, and Iris
// creates a job from it only for the kinds it lists, in the organisation the request names. It
// reads the token's claims without verifying them, only so a person's Entra token, or a job or
// maintenance passport, is never sent in its place: Iris verifies the passport and decides.
func (c *Coordinator) requestPassport(ctx context.Context) (string, error) {
	if c.opts.RequestPassport == nil {
		return "", fmt.Errorf("%w: Options.RequestPassport is not set", ErrNoPassport)
	}
	token, err := c.opts.RequestPassport(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrNoPassport, err)
	}
	token = strings.TrimSpace(token)
	if len(token) > len("bearer ") && strings.EqualFold(token[:len("bearer ")], "bearer ") {
		token = strings.TrimSpace(token[len("bearer "):])
	}
	if token == "" {
		return "", fmt.Errorf("%w: the request carries no token", ErrNoPassport)
	}
	if t := passportType(token); t != "request" && t != "staff" {
		return "", fmt.Errorf("%w: the request's token is not a request or staff passport", ErrNoPassport)
	}
	return token, nil
}

// passportType is the ptype claim of a JWT, read without verification, or "" when the token is
// not a JWT or names no passport type.
func passportType(token string) string {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return ""
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return ""
	}
	var claims struct {
		PType string `json:"ptype"`
	}
	if json.Unmarshal(raw, &claims) != nil {
		return ""
	}
	return claims.PType
}
