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

// CallerSourceIP picks the caller's address the way the audit hook does: envoyExternal
// (X-Envoy-External-Address, set by the gateway) when it is an IP, otherwise peer.
// X-Forwarded-For is not taken: the caller writes it.
func CallerSourceIP(envoyExternal, peer string) []byte {
	return hook.SourceIP(envoyExternal, peer)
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
