package grpcaudit

import (
	"strings"

	"github.com/wehubfusion/Icarus/platform/audit"
	"github.com/wehubfusion/Icarus/platform/audit/internal/hook"
)

// SafeCallerHeaders returns the caller headers that are safe to copy onto another hop.
//
// User-Agent is stripped of ASCII controls and cut to the audit field limit. X-Forwarded-For
// is returned only when every comma-separated entry parses as an IP, so a value that could
// inject a header or carry a non-address is dropped. X-Envoy-External-Address is returned
// only when it parses as an IP. No other header is accepted here: Authorization, cookies and
// anything else the caller sent must not be copied.
func SafeCallerHeaders(userAgent, forwardedFor, envoyExternal string) (ua, xff, envoy string) {
	ua = audit.SanitizeHeaderValue(userAgent, audit.MaxUserAgentLen)
	if forwardedAllIPs(forwardedFor) {
		xff = strings.TrimSpace(forwardedFor)
	}
	if ip := hook.ParseIP(envoyExternal); ip != nil {
		envoy = strings.TrimSpace(envoyExternal)
	}
	return ua, xff, envoy
}

// CallerSourceIP picks the caller's address the way the audit hook does. A public
// X-Envoy-External-Address wins. Otherwise the rightmost public address in forwardedFor
// (one header value, comma-separated) is used. A value that is not an IP is ignored.
func CallerSourceIP(envoyExternal, forwardedFor, peer string) []byte {
	var xff []string
	if strings.TrimSpace(forwardedFor) != "" {
		xff = []string{forwardedFor}
	}
	return hook.SourceIP(envoyExternal, xff, peer)
}

func forwardedAllIPs(xff string) bool {
	xff = strings.TrimSpace(xff)
	if xff == "" {
		return false
	}
	for _, part := range strings.Split(xff, ",") {
		if hook.ParseIP(part) == nil {
			return false
		}
	}
	return true
}
