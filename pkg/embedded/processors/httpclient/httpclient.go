package httpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/wehubfusion/Icarus/pkg/embedded/runtime"
	"github.com/wehubfusion/Icarus/pkg/fileref"
)

const (
	// streamIdleTimeout ends a streamed exchange that moves no bytes for this long, and
	// responseHeaderTimeout bounds the wait for response headers once the request is sent. A
	// streamed body has no overall limit, because a large file on a slow link is not a fault.
	streamIdleTimeout     = 30 * time.Second
	responseHeaderTimeout = 30 * time.Second
)

// streamingClient has no overall timeout; dial, TLS and the response headers are still bounded,
// and idleReader bounds the body. Every dial passes the egress policy (egress.go), and every
// redirect passes redirectPolicy (connection.go). Every exchange is a span (tracing.go).
//
// The client is per request (its redirect rules are), and its transport is the process-wide pool
// (pool.go), so calls reuse connections instead of a new TCP and TLS connection each.
func streamingClient(nodeID string, connHeaders []string, hadBody bool) *http.Client {
	return &http.Client{Transport: traced(sharedRequestTransport(), nodeID, false), CheckRedirect: redirectPolicy(connHeaders, hadBody)}
}

// idleReader cancels its context when no Read returns for idle, so a stalled peer fails the
// request instead of holding the unit for ever. Every Read that returns resets the timer.
type idleReader struct {
	r      io.Reader
	timer  *time.Timer
	idle   time.Duration
	cancel context.CancelFunc
}

func newIdleReader(r io.Reader, idle time.Duration, cancel context.CancelFunc) *idleReader {
	ir := &idleReader{r: r, idle: idle, cancel: cancel}
	ir.timer = time.AfterFunc(idle, cancel)
	return ir
}

func (ir *idleReader) Read(p []byte) (int, error) {
	n, err := ir.r.Read(p)
	if err != nil {
		// End of the body, or a failure: nothing is moving, and nothing is waiting on this reader.
		ir.timer.Stop()
		return n, err
	}
	ir.timer.Reset(ir.idle)
	return n, err
}

// stop ends the idle watch; call it when the body is done.
func (ir *idleReader) stop() { ir.timer.Stop() }

// HTTPClientNode implements HTTP client requests for embedded processing.
type HTTPClientNode struct {
	runtime.BaseNode

	// cfgCache holds the parsed configuration, read-only, shared by every worker of the unit.
	cfgCache runtime.ConfigCache[Config]
}

// NewHTTPClientNode creates a new HTTP client node.
func NewHTTPClientNode(config runtime.EmbeddedNodeConfig) (runtime.EmbeddedNode, error) {
	if config.PluginType != "plugin-http-client" {
		return nil, fmt.Errorf("invalid plugin type: expected 'plugin-http-client', got '%s'", config.PluginType)
	}
	return &HTTPClientNode{BaseNode: runtime.NewBaseNode(config)}, nil
}

// Prepare implements runtime.ConfigPreparer: the configuration is parsed once for the unit.
func (n *HTTPClientNode) Prepare(rawConfig json.RawMessage) {
	_, _ = n.cfgCache.Get(rawConfig, runtime.ParseJSON[Config])
}

// Process executes the HTTP request.
func (n *HTTPClientNode) Process(input runtime.ProcessInput) runtime.ProcessOutput {
	cfgp, err := n.cfgCache.Get(input.RawConfig, runtime.ParseJSON[Config])
	if err != nil {
		return runtime.ErrorOutput(NewConfigError(n.NodeId(), "configuration", fmt.Sprintf("failed to parse configuration: %v", err), err))
	}
	cfg := *cfgp

	if err := cfg.Validate(n.NodeId()); err != nil {
		return runtime.ErrorOutput(err)
	}

	// A file a BYTE mapping delivered to "payload" is streamed as the request body, with its
	// length and, unless a header sets one, its content type. It is opened for each send, so a
	// request refused for an expired OAuth2 token can go again with the same body.
	payload, hasPayload := input.TrustedFile("payload")
	if hasPayload {
		if input.Files == nil {
			return runtime.ErrorOutput(NewConfigError(n.NodeId(), "payload", "payload is a file but file storage is not configured", nil))
		}
	} else if v, present := input.Data["payload"]; present && v != nil {
		return runtime.ErrorOutput(NewConfigError(n.NodeId(), "payload", "payload must be a file: map a byte port (a file reference) into payload", nil))
	}
	if !input.WritesFile("body") {
		return runtime.ErrorOutput(NewConfigError(n.NodeId(), "body", "the response body is written as a file but file storage is not configured", nil))
	}

	// A streamed exchange has no overall timeout, only an idle one.
	ctx, cancel := context.WithCancel(input.Ctx)
	defer cancel()

	var resp *http.Response
	for attempt := 1; ; attempt++ {
		r, oauth, done, failed := n.send(ctx, cancel, input, &cfg, payload, hasPayload)
		if failed != nil {
			return *failed
		}
		// A cached OAuth2 token the service refuses has expired or been revoked early: drop it and
		// send once more with a new one. A token fetched for this very request is not tried again,
		// since the refusal is then the service's answer to valid credentials.
		if r.StatusCode == http.StatusUnauthorized && oauth != nil && !oauth.fresh && attempt == 1 {
			r.Body.Close()
			done()
			tokens.drop(oauth.key, oauth.token)
			continue
		}
		resp = r
		defer done()
		break
	}
	defer resp.Body.Close()

	// The response streams into a file with its Content-Type; nothing is read into memory.
	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/octet-stream"
	}
	respReader := newIdleReader(resp.Body, streamIdleTimeout, cancel)
	defer respReader.stop()
	ref, werr := input.WriteOutputFile("body", ct, respReader)
	if werr != nil {
		return runtime.ErrorOutput(NewHTTPError(n.NodeId(), "failed to store response body: "+werr.Error(), werr, resp.StatusCode, nil))
	}
	return runtime.SuccessOutput(map[string]interface{}{"status": resp.StatusCode, "body": ref})
}

// send opens the payload, builds the request and sends it. done closes the payload and its idle watch;
// call it once the response is no longer needed. failed is the node's output when nothing was sent.
func (n *HTTPClientNode) send(ctx context.Context, cancel context.CancelFunc, input runtime.ProcessInput, cfg *Config,
	payload fileref.FileRef, hasPayload bool) (resp *http.Response, oauth *oauthUse, done func(), failed *runtime.ProcessOutput) {
	done = func() {}
	fail := func(err error) (*http.Response, *oauthUse, func(), *runtime.ProcessOutput) {
		out := runtime.ErrorOutput(err)
		return nil, nil, done, &out
	}
	var reqBody io.Reader
	var fileSize int64
	var fileType string
	if hasPayload {
		rc, err := input.Files.Open(input.Ctx, payload)
		if err != nil {
			return fail(NewHTTPError(n.NodeId(), "failed to open payload file: "+err.Error(), err, 0, nil))
		}
		ir := newIdleReader(rc, streamIdleTimeout, cancel)
		done = func() { ir.stop(); rc.Close() }
		reqBody, fileSize, fileType = ir, payload.Size, payloadContentType(payload)
	}

	req, connHeaders, oauth, err := n.buildRequest(ctx, cfg, input.Data, reqBody, fileSize, fileType)
	if err != nil {
		done()
		return fail(err)
	}
	client := streamingClient(n.NodeId(), connHeaders, req.Body != nil && req.Body != http.NoBody)
	resp, err = client.Do(req)
	if err != nil {
		done()
		// A refused destination is the workflow's configuration, not a fault a retry clears.
		var egress *EgressError
		if errors.As(err, &egress) {
			return fail(NewConfigError(n.NodeId(), "url", egress.Error(), egress))
		}
		err = redactURLError(err)
		return fail(NewHTTPError(n.NodeId(), "request failed: "+err.Error(), err, 0, nil))
	}
	return resp, oauth, done, nil
}

// redactURLError replaces the URL a *url.Error quotes with its scheme and host: the path and query
// can come from the run's data and carry identifiers or tokens. The result is still a *url.Error
// wrapping the same cause, so Timeout and errors.As on the cause behave as before. Any other error
// is returned unchanged.
func redactURLError(err error) error {
	var ue *url.Error
	if !errors.As(err, &ue) {
		return err
	}
	return &url.Error{Op: ue.Op, URL: redactURL(ue.URL), Err: ue.Err}
}

// redactURL returns scheme://host of raw, or "" when raw does not parse to both.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// buildRequest builds the request and returns, with it, the names of the headers the connection set
// (its custom headers and its credential), which a redirect off the connection's host removes.
//
// Header order: the connection's custom headers, then the node's headers, then the connection's
// credential. A node can override a connection's custom header, and nothing a node sets, including a
// header from the run's data, can replace the credential.
func (n *HTTPClientNode) buildRequest(ctx context.Context, cfg *Config, data map[string]interface{}, fileBody io.Reader, fileSize int64, fileType string) (req *http.Request, connHeaders []string, oauth *oauthUse, err error) {
	urlStr, usingConnection, conn, err := n.resolveURL(cfg, data)
	if err != nil {
		return nil, nil, nil, err
	}
	if usingConnection && cfg.PathFromInput {
		p, isText := data["path"].(string)
		if raw, present := data["path"]; present && raw != nil && !isText {
			return nil, nil, nil, NewConfigError(n.NodeId(), "path", fmt.Sprintf("path from input must be text, not %T", raw), nil)
		}
		if urlStr, err = joinInputPath(n.NodeId(), urlStr, p); err != nil {
			return nil, nil, nil, err
		}
	}

	method, err := n.resolveMethod(cfg, data, usingConnection, conn)
	if err != nil {
		return nil, nil, nil, err
	}

	var body io.Reader
	if method != "GET" && method != "HEAD" {
		if fileBody != nil {
			body = fileBody
		}
	}

	req, err = http.NewRequestWithContext(ctx, method, urlStr, body)
	if err != nil {
		// The URL is not echoed, nor the parse error, which quotes it or a piece of it: it can come
		// from the run's data and carry identifiers or tokens.
		var ue *url.Error
		if errors.As(err, &ue) {
			return nil, nil, nil, NewConfigError(n.NodeId(), "url", "invalid URL", nil)
		}
		return nil, nil, nil, NewConfigError(n.NodeId(), "url", err.Error(), err)
	}
	if fileBody != nil && body != nil {
		req.ContentLength = fileSize
	}

	// The connection's headers and credential go only with the connection's own URL.
	if usingConnection {
		if connHeaders, err = applyConnectionHeaders(n.NodeId(), req, conn); err != nil {
			return nil, nil, nil, err
		}
	}

	if err := n.applyHeaders(req, cfg, data); err != nil {
		return nil, nil, nil, err
	}
	// A Content-Type header from config or input wins; otherwise the body goes as its file's type.
	if body != nil && fileType != "" && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", fileType)
	}

	if usingConnection {
		authHeader, use, err := applyAuth(ctx, n.NodeId(), cfg.ConnectionID, req, conn)
		if err != nil {
			return nil, nil, nil, err
		}
		if authHeader != "" {
			connHeaders = append(connHeaders, authHeader)
		}
		oauth = use
	}

	return req, connHeaders, oauth, nil
}

// payloadContentType is the type a payload file is sent as when no header sets one: the type the
// file was written with, else the type its name implies. A type that says only "bytes" is not
// sent, so the server reads such a body as it did before the node set a type.
func payloadContentType(ref fileref.FileRef) string {
	for _, ct := range []string{ref.ContentType, fileref.ContentTypeFor(ref.FileName), fileref.ContentTypeFor(ref.Path)} {
		if base := fileref.BaseContentType(ct); base != "" && base != fileref.ContentTypeOctetStream {
			return ct
		}
	}
	return ""
}

func (n *HTTPClientNode) resolveURL(
	cfg *Config,
	data map[string]interface{},
) (urlStr string, usingConnection bool, conn map[string]interface{}, err error) {
	urlSource := "connection"
	if cfg.URL != nil && strings.TrimSpace(cfg.URL.Source) != "" {
		urlSource = strings.TrimSpace(cfg.URL.Source)
	}

	switch urlSource {
	case "connection":
		conn = cfg.Connection
		urlStr, _ = conn["url"].(string)
		if strings.TrimSpace(urlStr) == "" {
			return "", true, conn, NewConfigError(n.NodeId(), "connection.url", "connection url must be a non-empty string", nil)
		}
		return urlStr, true, conn, nil
	case "config":
		if cfg.URL == nil || strings.TrimSpace(cfg.URL.Value) == "" {
			return "", false, nil, NewConfigError(n.NodeId(), "url.value", "url.value is required when url.source=config", nil)
		}
		return strings.TrimSpace(cfg.URL.Value), false, nil, nil
	case "input":
		if data == nil {
			return "", false, nil, NewConfigError(n.NodeId(), "url", "url is required in input when url.source=input", nil)
		}
		v, ok := data["url"]
		if !ok || v == nil {
			return "", false, nil, NewConfigError(n.NodeId(), "url", "url is required in input when url.source=input", nil)
		}
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return "", false, nil, NewConfigError(n.NodeId(), "url", "input url must be a non-empty string when url.source=input", nil)
		}
		return strings.TrimSpace(s), false, nil, nil
	default:
		return "", false, nil, NewConfigError(n.NodeId(), "url.source", fmt.Sprintf("unsupported url.source %q", urlSource), nil)
	}
}

func (n *HTTPClientNode) resolveMethod(
	cfg *Config,
	_ map[string]interface{},
	usingConnection bool,
	conn map[string]interface{},
) (string, error) {
	if usingConnection {
		// The step's connection_method wins, so one connection serves every method its service
		// takes; the connection's own method is the fallback. Only connection_method is read, never
		// method: method is the setting for a URL from config or input, and a value left behind from
		// one of those must not change what a connection's step sends.
		if method := strings.ToUpper(strings.TrimSpace(cfg.ConnectionMethod)); method != "" {
			return method, nil
		}
		method := strings.ToUpper(strings.TrimSpace(getString(conn, "method", "POST")))
		if method == "" {
			return "POST", nil
		}
		return method, nil
	}

	method := strings.ToUpper(strings.TrimSpace(cfg.Method))
	if method == "" {
		return "", NewConfigError(n.NodeId(), "method", "method is required when url.source is config or input", nil)
	}
	return method, nil
}

func (n *HTTPClientNode) applyHeaders(req *http.Request, cfg *Config, data map[string]interface{}) error {
	headersSource := "config"
	if cfg.Headers != nil && strings.TrimSpace(cfg.Headers.Source) != "" {
		headersSource = strings.TrimSpace(cfg.Headers.Source)
	}

	configHeaders, err := parseConfigHeaders(n.NodeId(), cfg)
	if err != nil {
		return err
	}

	inputHeaders, err := buildInputHeaders(n.NodeId(), cfg, data, headersSource)
	if err != nil {
		return err
	}

	final := make(map[string]string)
	switch headersSource {
	case "config":
		for k, v := range configHeaders {
			final[k] = v
		}
	case "input":
		for k, v := range inputHeaders {
			final[k] = v
		}
	case "merge":
		for k, v := range configHeaders {
			final[k] = v
		}
		for k, v := range inputHeaders {
			final[k] = v
		}
	default:
		return NewConfigError(n.NodeId(), "headers.source", fmt.Sprintf("unsupported headers.source %q", headersSource), nil)
	}

	for k, v := range final {
		if strings.TrimSpace(k) == "" {
			continue
		}
		req.Header.Set(k, v)
	}
	return nil
}

func parseConfigHeaders(nodeID string, cfg *Config) (map[string]string, error) {
	// Prefer explicit headers.value when present; otherwise fall back to legacy manual_inputs key/value entries.
	var value interface{}
	if cfg.Headers != nil && cfg.Headers.Value != nil {
		value = cfg.Headers.Value
	} else {
		legacy := make([]HeaderItem, 0)
		for _, mi := range cfg.ManualInputs {
			if strings.TrimSpace(mi.Key) != "" {
				legacy = append(legacy, HeaderItem{Key: mi.Key, Value: mi.Value})
			}
		}
		if len(legacy) > 0 {
			value = legacy
		}
	}

	result := make(map[string]string)
	if value == nil {
		return result, nil
	}

	switch v := value.(type) {
	case map[string]interface{}:
		for k, raw := range v {
			s, ok := raw.(string)
			if !ok {
				return nil, NewConfigError(nodeID, "headers.value", fmt.Sprintf("header %q must be a string value", k), nil)
			}
			result[k] = s
		}
		return result, nil
	case []interface{}:
		for _, item := range v {
			m, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			k, _ := m["key"].(string)
			val, _ := m["value"].(string)
			if strings.TrimSpace(k) != "" {
				result[k] = val
			}
		}
		return result, nil
	case []HeaderItem:
		for _, h := range v {
			if strings.TrimSpace(h.Key) != "" {
				result[h.Key] = h.Value
			}
		}
		return result, nil
	default:
		// Handle json.Unmarshal decoding into map[string]any or []any; any other type is unexpected.
		return nil, NewConfigError(nodeID, "headers.value", fmt.Sprintf("unsupported headers.value type %T", value), nil)
	}
}

func buildInputHeaders(nodeID string, cfg *Config, data map[string]interface{}, headersSource string) (map[string]string, error) {
	result := make(map[string]string)
	if headersSource != "input" && headersSource != "merge" {
		return result, nil
	}
	for _, mi := range cfg.ManualInputs {
		name := strings.TrimSpace(mi.Name)
		if name == "" {
			continue
		}
		if data == nil {
			return nil, NewConfigError(nodeID, "manual_inputs", fmt.Sprintf("header %q is required in input but input is empty", name), nil)
		}
		raw, ok := data[name]
		if !ok || raw == nil {
			return nil, NewConfigError(nodeID, "manual_inputs", fmt.Sprintf("header %q is required in input", name), nil)
		}
		s, ok := raw.(string)
		if !ok {
			return nil, NewConfigError(nodeID, "manual_inputs", fmt.Sprintf("header %q must be a string", name), nil)
		}
		result[name] = s
	}
	return result, nil
}

func getString(m map[string]interface{}, key, def string) string {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	if s, ok := v.(string); ok {
		return s
	}
	return def
}
