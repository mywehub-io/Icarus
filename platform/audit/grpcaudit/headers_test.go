package grpcaudit

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSafeCallerHeaders(t *testing.T) {
	ua, xff, envoy := SafeCallerHeaders(
		"Mozilla/5.0\r\nX-Injected: 1",
		"203.0.113.7, 10.0.0.1",
		"10.224.0.4",
	)
	assert.Equal(t, "Mozilla/5.0X-Injected: 1", ua)
	assert.Equal(t, "203.0.113.7, 10.0.0.1", xff)
	assert.Equal(t, "10.224.0.4", envoy)

	ua, xff, envoy = SafeCallerHeaders("ok", "203.0.113.7, not-an-ip", "nope\r\nHost: evil")
	assert.Equal(t, "ok", ua)
	assert.Empty(t, xff, "a non-address in X-Forwarded-For is not copied")
	assert.Empty(t, envoy, "a non-address envoy header is not copied")

	ua, xff, envoy = SafeCallerHeaders("", "", "")
	assert.Empty(t, ua)
	assert.Empty(t, xff)
	assert.Empty(t, envoy)
}

func TestCallerSourceIP(t *testing.T) {
	assert.Equal(t, []byte{203, 0, 113, 7}, CallerSourceIP("203.0.113.7", "192.0.2.1:443"))
	assert.Equal(t, []byte{192, 0, 2, 1}, CallerSourceIP("", "192.0.2.1:443"))
	assert.Nil(t, CallerSourceIP("", ""))
}
