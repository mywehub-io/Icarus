package passports

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wehubfusion/Icarus/platform/passports/cerberuswire"
)

// fakeCerberus answers IssueJobPassport and IssueMaintenancePassport with a passport valid for
// ttl from the fake clock, or with err when it is set.
type fakeCerberus struct {
	mu      sync.Mutex
	calls   atomic.Int32
	now     func() time.Time
	ttl     time.Duration
	err     error
	typ     cerberuswire.PassportType
	block   chan struct{}
	methods []string
	reqs    []proto.Message
	md      []metadata.MD
}

func (f *fakeCerberus) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	n := f.calls.Add(1)
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	md, _ := metadata.FromOutgoingContext(ctx)
	f.methods = append(f.methods, method)
	f.reqs = append(f.reqs, args.(proto.Message))
	f.md = append(f.md, md)
	if f.err != nil {
		return f.err
	}
	typ := f.typ
	if typ == cerberuswire.PassportType_PASSPORT_TYPE_UNSPECIFIED {
		typ = cerberuswire.PassportType_PASSPORT_TYPE_JOB
		if method == MethodIssueMaintenancePassport {
			typ = cerberuswire.PassportType_PASSPORT_TYPE_MAINTENANCE
		}
	}
	p := &cerberuswire.Passport{
		Token:     "tok-" + string(rune('0'+n)),
		ExpiresAt: timestamppb.New(f.now().Add(f.ttl)),
		Id:        "jti",
		Type:      typ,
	}
	switch r := reply.(type) {
	case *cerberuswire.IssueJobPassportResponse:
		r.Passport = p
	case *cerberuswire.IssueMaintenancePassportResponse:
		r.Passport = p
	default:
		return errors.New("unexpected reply type")
	}
	return nil
}

func (f *fakeCerberus) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("no streams")
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestClient(t *testing.T) (*Client, *fakeCerberus, *clock) {
	t.Helper()
	clk := &clock{t: time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)}
	f := &fakeCerberus{now: clk.now, ttl: 10 * time.Minute}
	c := NewClient(f, Options{})
	c.now = clk.now
	return c, f, clk
}

func TestJobAsksCerberusByMethodNameWithNoToken(t *testing.T) {
	c, f, _ := newTestClient(t)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer person", "x-client-id", "org")

	tok, err := c.Job(ctx, " JOB-1 ")
	require.NoError(t, err)
	assert.Equal(t, "tok-1", tok)
	require.Len(t, f.methods, 1)
	assert.Equal(t, "/cerberus.PassportService/IssueJobPassport", f.methods[0])
	assert.Equal(t, "JOB-1", f.reqs[0].(*cerberuswire.IssueJobPassportRequest).GetJobId())
	assert.Empty(t, f.md[0].Get("authorization"), "the person's token must not reach Cerberus")
	assert.Empty(t, f.md[0].Get("x-client-id"))
}

func TestMaintenanceSendsThePurpose(t *testing.T) {
	c, f, _ := newTestClient(t)
	tok, err := c.Maintenance(context.Background(), "purge-expired-runs")
	require.NoError(t, err)
	assert.Equal(t, "tok-1", tok)
	assert.Equal(t, "/cerberus.PassportService/IssueMaintenancePassport", f.methods[0])
	assert.Equal(t, "purge-expired-runs", f.reqs[0].(*cerberuswire.IssueMaintenancePassportRequest).GetPurpose())
}

func TestReusedUntilHalfLife(t *testing.T) {
	c, f, clk := newTestClient(t)
	ctx := context.Background()

	first, _ := c.Job(ctx, "JOB-1")
	clk.advance(4*time.Minute + 59*time.Second)
	again, _ := c.Job(ctx, "JOB-1")
	assert.Equal(t, first, again)
	assert.EqualValues(t, 1, f.calls.Load())

	clk.advance(time.Second)
	renewed, _ := c.Job(ctx, "JOB-1")
	assert.NotEqual(t, first, renewed)
	assert.EqualValues(t, 2, f.calls.Load())
}

func TestEachJobAndPurposeHasItsOwnPassport(t *testing.T) {
	c, f, _ := newTestClient(t)
	ctx := context.Background()
	_, _ = c.Job(ctx, "JOB-1")
	_, _ = c.Job(ctx, "JOB-2")
	_, _ = c.Maintenance(ctx, "JOB-1")
	assert.EqualValues(t, 3, f.calls.Load())
}

func TestConcurrentCallersShareOneCall(t *testing.T) {
	c, f, _ := newTestClient(t)
	f.block = make(chan struct{})
	var wg sync.WaitGroup
	toks := make([]string, 8)
	for i := range toks {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			toks[i], _ = c.Job(context.Background(), "JOB-1")
		}(i)
	}
	for f.calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	close(f.block)
	wg.Wait()
	assert.EqualValues(t, 1, f.calls.Load())
	for _, tok := range toks {
		assert.Equal(t, "tok-1", tok)
	}
}

func TestUnreachableCerberusSendsTheEarlierPassportWhileItLasts(t *testing.T) {
	c, f, clk := newTestClient(t)
	ctx := context.Background()
	first, err := c.Job(ctx, "JOB-1")
	require.NoError(t, err)

	f.err = status.Error(codes.Unavailable, "down")
	clk.advance(6 * time.Minute)
	tok, err := c.Job(ctx, "JOB-1")
	require.NoError(t, err)
	assert.Equal(t, first, tok)

	clk.advance(2 * time.Minute) // 2 minutes left: not enough for a call
	_, err = c.Job(ctx, "JOB-1")
	assert.Equal(t, codes.Unavailable, status.Code(err))
}

func TestARefusalNeverFallsBack(t *testing.T) {
	c, f, clk := newTestClient(t)
	ctx := context.Background()
	_, err := c.Job(ctx, "JOB-1")
	require.NoError(t, err)

	f.err = status.Error(codes.FailedPrecondition, "job finished")
	clk.advance(6 * time.Minute)
	_, err = c.Job(ctx, "JOB-1")
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "the status survives the wrapping")
}

func TestInvalidAnswersAreRefused(t *testing.T) {
	c, f, _ := newTestClient(t)
	f.typ = cerberuswire.PassportType_PASSPORT_TYPE_REQUEST
	_, err := c.Job(context.Background(), "JOB-1")
	assert.ErrorIs(t, err, ErrInvalidAnswer)

	c, f, _ = newTestClient(t)
	f.ttl = 0
	_, err = c.Job(context.Background(), "JOB-1")
	assert.ErrorIs(t, err, ErrInvalidAnswer)
}

func TestEmptyArgumentsNeverReachCerberus(t *testing.T) {
	c, f, _ := newTestClient(t)
	_, err := c.Job(context.Background(), " ")
	assert.Error(t, err)
	_, err = c.Maintenance(context.Background(), "")
	assert.Error(t, err)
	assert.EqualValues(t, 0, f.calls.Load())
}

func TestDisabledWithoutAConnection(t *testing.T) {
	c := NewClient(nil, Options{})
	assert.False(t, c.Enabled())
	_, err := c.Job(context.Background(), "JOB-1")
	assert.ErrorIs(t, err, ErrDisabled)
	var nilClient *Client
	assert.False(t, nilClient.Enabled())
}

func TestExpiredPassportsAreSwept(t *testing.T) {
	c, _, clk := newTestClient(t)
	ctx := context.Background()
	_, _ = c.Job(ctx, "JOB-1")
	clk.advance(11 * time.Minute)
	_, _ = c.Job(ctx, "JOB-2")
	c.mu.Lock()
	defer c.mu.Unlock()
	assert.NotContains(t, c.cache, "job\x00JOB-1")
	assert.Contains(t, c.cache, "job\x00JOB-2")
}
