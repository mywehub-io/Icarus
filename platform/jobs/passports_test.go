package jobs_test

import (
	"context"
	"encoding/base64"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/wehubfusion/Icarus/platform/jobs"
	"github.com/wehubfusion/Icarus/platform/passports"
)

// The passports client is what services wire as Options.Passports.
var _ jobs.JobPassports = (*passports.Client)(nil)

// fakePassports issues job passports named after the job, or fails with err.
type fakePassports struct {
	mu   sync.Mutex
	asks []string
	err  error
}

func (f *fakePassports) Enabled() bool { return true }

func (f *fakePassports) Job(_ context.Context, jobID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asks = append(f.asks, jobID)
	if f.err != nil {
		return "", f.err
	}
	return "job-passport-" + jobID, nil
}

// jwt returns an unsigned token whose payload is claims: enough for the library, which reads the
// passport type without verifying it.
func jwt(claims string) string {
	enc := base64.RawURLEncoding.EncodeToString
	return enc([]byte(`{"alg":"RS256"}`)) + "." + enc([]byte(claims)) + ".c2ln"
}

var (
	requestPassport = jwt(`{"ptype":"request","org":"` + orgID + `"}`)
	entraToken      = jwt(`{"oid":"user-1","tid":"tenant"}`)
	jobPassportJWT  = jwt(`{"ptype":"job","job":"JOB-1"}`)
	staffPassport   = jwt(`{"ptype":"staff","uid":"user-1"}`)
	maintenanceJWT  = jwt(`{"ptype":"maintenance","purpose":"p"}`)
)

func withPassports(p jobs.JobPassports, bearer *string) func(*jobs.Options) {
	return func(o *jobs.Options) {
		o.Passports = p
		o.RequestPassport = func(context.Context) (string, error) { return *bearer, nil }
	}
}

func TestBeginSendsTheRequestPassport(t *testing.T) {
	bearer := "Bearer " + requestPassport
	e := newEnv(t, &fakeIris{}, withPassports(&fakePassports{}, &bearer))
	require.True(t, e.c.PassportsEnabled())

	// A person's token already on the outgoing context must not ride along.
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer person", "x-client-id", orgID)
	op, err := e.c.Begin(ctx, spec())
	require.NoError(t, err)
	assert.Equal(t, "JOB-1", op.JobID())
	md := e.iris.createMD[0]
	assert.Equal(t, []string{"Bearer " + requestPassport}, md.Get("authorization"))
	assert.Empty(t, md.Get("x-client-id"), "a passport names its organisation")
	assert.Equal(t, orgID, e.iris.creates[0].GetClientId(), "the request body is unchanged")
}

// A staff delete forwards the staff member's staff passport; Iris decides which jobs it creates.
func TestBeginSendsAStaffPassport(t *testing.T) {
	bearer := "Bearer " + staffPassport
	e := newEnv(t, &fakeIris{}, withPassports(&fakePassports{}, &bearer))
	op, err := e.c.Begin(context.Background(), spec())
	require.NoError(t, err)
	assert.Equal(t, "JOB-1", op.JobID())
	md := e.iris.createMD[0]
	assert.Equal(t, []string{"Bearer " + staffPassport}, md.Get("authorization"))
	assert.Empty(t, md.Get("x-client-id"))
	assert.Equal(t, orgID, e.iris.creates[0].GetClientId(), "the job's organisation is the request's")
}

func TestBeginRefusesWithoutARequestPassport(t *testing.T) {
	for name, bearer := range map[string]string{
		"no token":     "",
		"entra token":  "Bearer " + entraToken,
		"job passport": jobPassportJWT,
		"maintenance":  maintenanceJWT,
		"not a jwt":    "opaque",
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, &fakeIris{}, withPassports(&fakePassports{}, &bearer))
			op, err := e.c.Begin(context.Background(), spec())
			assert.Nil(t, op)
			assert.ErrorIs(t, err, jobs.ErrNoPassport)
			assert.Zero(t, e.iris.createCount(), "Iris is not called")
		})
	}
	t.Run("RequestPassport not set", func(t *testing.T) {
		e := newEnv(t, &fakeIris{}, func(o *jobs.Options) { o.Passports = &fakePassports{} })
		_, err := e.c.Begin(context.Background(), spec())
		assert.ErrorIs(t, err, jobs.ErrNoPassport)
		assert.Zero(t, e.iris.createCount())
	})
}

func TestBeginFailsClosedUnderPassports(t *testing.T) {
	bearer := requestPassport
	f := &fakeIris{onCreate: unavailableTwice}
	e := newEnv(t, f, withPassports(&fakePassports{}, &bearer))
	s := spec()
	s.FailClosed = false
	op, err := e.c.Begin(context.Background(), s)
	assert.Nil(t, op, "no job means no job passport: the work cannot go ahead")
	assert.ErrorIs(t, err, jobs.ErrUnavailable)

	disabled := jobs.NewCoordinator(nil, nil, nil, jobs.Options{Producer: "hermes", Passports: &fakePassports{}})
	op, err = disabled.Begin(context.Background(), s)
	assert.Nil(t, op)
	assert.ErrorIs(t, err, jobs.ErrUnavailable)
}

func TestRenewSendsTheJobPassport(t *testing.T) {
	bearer := requestPassport
	p := &fakePassports{}
	e := newEnv(t, &fakeIris{}, withPassports(p, &bearer))
	ref := jobs.JobRef{JobID: "JOB-1", ClientID: orgID, Kind: "hermes.workflow.publish", Producer: "hermes"}
	renewed, err := e.c.Renew(context.Background(), ref, 0)
	require.NoError(t, err)
	assert.True(t, renewed)
	md := e.iris.renewMD[0]
	assert.Equal(t, []string{"Bearer job-passport-JOB-1"}, md.Get("authorization"))
	assert.Empty(t, md.Get("x-client-id"))

	p.err = status.Error(codes.FailedPrecondition, "job has ended")
	renewed, err = e.c.Renew(context.Background(), ref, 0)
	assert.False(t, renewed)
	assert.ErrorIs(t, err, jobs.ErrNoPassport)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "Cerberus's status is kept")
	assert.Equal(t, 1, e.iris.renewCount(), "Iris is not called without a passport")
}

func TestJobPassportAndOutgoingContext(t *testing.T) {
	bearer := requestPassport
	p := &fakePassports{}
	e := newEnv(t, &fakeIris{}, withPassports(p, &bearer))
	ref := jobs.JobRef{JobID: "JOB-7", ClientID: orgID}

	tok, err := e.c.JobPassport(context.Background(), ref)
	require.NoError(t, err)
	assert.Equal(t, "job-passport-JOB-7", tok)

	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer person", "x-client-id", orgID, "x-request-id", "r1")
	out, err := e.c.OutgoingContext(ctx, ref)
	require.NoError(t, err)
	md, _ := metadata.FromOutgoingContext(out)
	assert.Equal(t, []string{"Bearer job-passport-JOB-7"}, md.Get("authorization"))
	assert.Empty(t, md.Get("x-client-id"))
	assert.Equal(t, []string{"r1"}, md.Get("x-request-id"), "other metadata is kept")
	orig, _ := metadata.FromOutgoingContext(ctx)
	assert.Equal(t, []string{"Bearer person"}, orig.Get("authorization"), "the caller's context is not changed")

	_, err = e.c.JobPassport(context.Background(), jobs.JobRef{})
	assert.ErrorIs(t, err, jobs.ErrNoPassport, "work with no job has no passport")

	p.err = errors.New("cerberus down")
	_, err = e.c.OutgoingContext(ctx, ref)
	assert.ErrorIs(t, err, jobs.ErrNoPassport)
}

func TestPassportsOffKeepsTodaysTokens(t *testing.T) {
	// A passports client with no Cerberus connection is off: every call is as before.
	off := passports.NewClient(nil, passports.Options{})
	bearer := requestPassport
	e := newEnv(t, &fakeIris{onCreate: unavailableTwice}, withPassports(off, &bearer))
	assert.False(t, e.c.PassportsEnabled())

	op, err := e.c.Begin(context.Background(), spec())
	require.NoError(t, err, "fails open as before")
	assert.Equal(t, "", op.JobID())
	assert.Equal(t, []string{"Bearer service-token"}, e.iris.createMD[0].Get("authorization"))
	assert.Equal(t, []string{orgID}, e.iris.createMD[0].Get("x-client-id"))

	ref := jobs.JobRef{JobID: "JOB-1", ClientID: orgID}
	_, err = e.c.Renew(context.Background(), ref, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"Bearer service-token"}, e.iris.renewMD[0].Get("authorization"))

	_, err = e.c.JobPassport(context.Background(), ref)
	assert.ErrorIs(t, err, jobs.ErrPassportsOff)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer person")
	out, err := e.c.OutgoingContext(ctx, ref)
	require.NoError(t, err)
	assert.Equal(t, ctx, out)

	var nilC *jobs.Coordinator
	assert.False(t, nilC.PassportsEnabled())
}
