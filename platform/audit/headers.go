package audit

import (
	"context"
	"strings"
)

// ResourceNameHeader is the NATS header that carries a resource's display name beside an
// audit event. It is not part of the event bytes and not part of the chain hash. Athena copies
// it into the name ledger it fills at read time.
const ResourceNameHeader = "Wehub-Audit-Resource-Name"

// MaxResourceNameLen is the longest display name kept for that ledger.
const MaxResourceNameLen = 128

type resourceNameKey struct{}

// WithResourceName returns a context whose audit publish carries name in ResourceNameHeader.
// The name is sanitized first. An empty result leaves ctx unchanged.
func WithResourceName(ctx context.Context, name string) context.Context {
	name = SanitizeResourceName(name)
	if ctx == nil || name == "" {
		return ctx
	}
	return context.WithValue(ctx, resourceNameKey{}, name)
}

// ResourceNameFrom returns the display name WithResourceName stored, or "".
func ResourceNameFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	s, _ := ctx.Value(resourceNameKey{}).(string)
	return s
}

// SanitizeResourceName strips ASCII controls (so the value cannot break a header) and cuts
// the name to MaxResourceNameLen on a rune boundary.
func SanitizeResourceName(name string) string {
	return SanitizeHeaderValue(name, MaxResourceNameLen)
}

// SanitizeHeaderValue strips ASCII controls and cuts s to max bytes on a rune boundary.
func SanitizeHeaderValue(s string, max int) string {
	s = strings.TrimSpace(strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s))
	s, _ = cut(s, max)
	return strings.TrimSpace(s)
}
