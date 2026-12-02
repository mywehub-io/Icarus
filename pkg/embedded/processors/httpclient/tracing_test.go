package httpclient

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// recordSpans installs an in-memory exporter and a trace-context propagator (so a missing
// traceparent proves the transport does not inject, not that no propagator was set).
func recordSpans(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
		_ = tp.Shutdown(context.Background())
	})
	return exp
}

func attr(span tracetest.SpanStub, key string) (attribute.Value, bool) {
	for _, kv := range span.Attributes {
		if string(kv.Key) == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// loopbackClient is a traced client over a plain transport: the egress guard is not under test here.
func loopbackClient(nodeID string) *http.Client {
	return &http.Client{Transport: traced(http.DefaultTransport.(*http.Transport).Clone(), nodeID, false)}
}

func TestTracingOneSpanPerExchangeEndedAfterTheBody(t *testing.T) {
	exp := recordSpans(t)
	var sawTraceparent bool
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		sawTraceparent = sawTraceparent || r.Header.Get("traceparent") != ""
		mu.Unlock()
		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	ctx, parent := otel.Tracer("test").Start(context.Background(), "unit")
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/patients/12345?api_key=SECRET-KEY", nil)
	resp, err := loopbackClient("node-1").Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(exp.GetSpans()); n != 0 {
		t.Fatalf("%d spans ended before the body was read, want 0", n)
	}
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	parent.End()

	var spans []tracetest.SpanStub
	for _, s := range exp.GetSpans() {
		if s.Name == "HTTP GET" {
			spans = append(spans, s)
		}
	}
	if len(spans) != 1 {
		t.Fatalf("HTTP GET spans = %d, want 1", len(spans))
	}
	s := spans[0]
	if s.Parent.SpanID() != parent.SpanContext().SpanID() {
		t.Errorf("span is not a child of the unit span")
	}
	if v, _ := attr(s, "server.address"); v.AsString() != "127.0.0.1" {
		t.Errorf("server.address = %q, want the host only", v.AsString())
	}
	if v, _ := attr(s, "http.response.status_code"); v.AsInt64() != 200 {
		t.Errorf("status = %d", v.AsInt64())
	}
	if v, _ := attr(s, "node_id"); v.AsString() != "node-1" {
		t.Errorf("node_id = %q", v.AsString())
	}
	for _, kv := range s.Attributes {
		if strings.Contains(kv.Value.Emit(), "SECRET-KEY") || strings.Contains(kv.Value.Emit(), "/patients") {
			t.Errorf("attribute %s holds the path or query: %q", kv.Key, kv.Value.Emit())
		}
	}
	if sawTraceparent {
		t.Error("the external server received a traceparent header")
	}
}

func TestTracingStreamedBodyEndsAfterTheLastByte(t *testing.T) {
	exp := recordSpans(t)
	big := bytes.Repeat([]byte("x"), 5<<20)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(big)
	}))
	defer srv.Close()
	resp, err := loopbackClient("n").Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1<<20)
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatal(err)
	}
	if n := len(exp.GetSpans()); n != 0 {
		t.Fatalf("span ended after 1 of 5 MB, want it open until the last byte")
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	if n := len(exp.GetSpans()); n != 1 {
		t.Fatalf("spans after EOF = %d, want 1", n)
	}
	_ = resp.Body.Close()
	if n := len(exp.GetSpans()); n != 1 {
		t.Fatalf("spans after Close = %d, want still 1 (ended once)", n)
	}
}

func TestTracingRefusedDialRecordsAnErrorWithoutTheQuery(t *testing.T) {
	exp := recordSpans(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens: the dial is refused
	_, err = loopbackClient("n").Get("http://" + addr + "/x?token=SECRET-TOKEN")
	if err == nil {
		t.Fatal("expected a refused dial")
	}
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Status.Code != codes.Error {
		t.Fatalf("spans = %+v, want one with error status", spans)
	}
	for _, ev := range spans[0].Events {
		for _, kv := range ev.Attributes {
			if strings.Contains(kv.Value.Emit(), "SECRET-TOKEN") {
				t.Errorf("recorded error holds the query: %q", kv.Value.Emit())
			}
		}
	}
}

func TestTracingRedirectIsTwoSpans(t *testing.T) {
	exp := recordSpans(t)
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, srv.URL+"/end", http.StatusFound)
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()
	resp, err := loopbackClient("n").Get(srv.URL + "/start")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if n := len(exp.GetSpans()); n != 2 {
		t.Fatalf("spans = %d, want 2 (one per exchange)", n)
	}
}

func TestTracingOAuthSignInIsMarked(t *testing.T) {
	exp := recordSpans(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	c := &http.Client{Transport: traced(http.DefaultTransport.(*http.Transport).Clone(), "n", true)}
	resp, err := c.Post(srv.URL+"/token", "application/x-www-form-urlencoded", strings.NewReader("a=b"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Name != "HTTP POST" {
		t.Fatalf("spans = %+v", spans)
	}
	if v, ok := attr(spans[0], "httpclient.oauth2_token"); !ok || !v.AsBool() {
		t.Error("sign-in span is not marked httpclient.oauth2_token")
	}
}
