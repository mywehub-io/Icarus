package httpclient

import (
	"errors"
	"io"
	"net/http"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// tracerName is the instrumentation scope of the HTTP Client's spans.
const tracerName = "icarus/httpclient"

// tracingTransport records one client span per HTTP exchange, named "HTTP <METHOD>"
// (segments-and-arrays phase 2 step 2.1, R7). It never injects trace context headers: the request
// goes to a customer's or partner's system, and tracing must not change what they receive. Only
// non-secret attributes are set: the method, the scheme, the host without port, path, query or
// userinfo, the status code and the node id. A URL's path and query can carry identifiers or keys.
//
// The span ends once, on the first of: the body read to EOF, a read error, or Close. A streamed
// body outlives RoundTrip, and its download is the part of the call a trace could not see before.
// A redirect is a second RoundTrip and gets its own span.
type tracingTransport struct {
	base   http.RoundTripper
	nodeID string
	oauth  bool
}

func (t *tracingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	attrs := []attribute.KeyValue{
		attribute.String("http.request.method", req.Method),
		attribute.String("server.address", req.URL.Hostname()),
		attribute.String("url.scheme", req.URL.Scheme),
		attribute.String("node_id", t.nodeID),
	}
	if t.oauth {
		attrs = append(attrs, attribute.Bool("httpclient.oauth2_token", true))
	}
	ctx, span := otel.Tracer(tracerName).Start(req.Context(), "HTTP "+req.Method,
		trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		span.RecordError(redactURLError(err))
		span.SetStatus(codes.Error, "request failed")
		span.End()
		return nil, err
	}
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
	if resp.StatusCode >= 500 {
		span.SetStatus(codes.Error, http.StatusText(resp.StatusCode))
	}
	if resp.Body == nil || resp.Body == http.NoBody {
		span.End()
		return resp, nil
	}
	resp.Body = &spanEndingBody{ReadCloser: resp.Body, span: span}
	return resp, nil
}

// spanEndingBody ends its span once, on the first of EOF, a read error or Close.
type spanEndingBody struct {
	io.ReadCloser
	span trace.Span
	once sync.Once
}

func (b *spanEndingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.end(err)
	}
	return n, err
}

func (b *spanEndingBody) Close() error {
	err := b.ReadCloser.Close()
	b.end(nil)
	return err
}

func (b *spanEndingBody) end(readErr error) {
	b.once.Do(func() {
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			b.span.RecordError(redactURLError(readErr))
			b.span.SetStatus(codes.Error, "response body failed")
		}
		b.span.End()
	})
}

// traced wraps base so each exchange is a span (tracingTransport).
func traced(base http.RoundTripper, nodeID string, oauth bool) http.RoundTripper {
	return &tracingTransport{base: base, nodeID: nodeID, oauth: oauth}
}
