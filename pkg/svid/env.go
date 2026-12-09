package svid

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"
)

// Env var suffixes. FromEnv reads each with the caller's prefix, so a prefix of "RUNNER_SVID_"
// reads RUNNER_SVID_ENABLED and a prefix of "NYX_AGENT_SVID__" reads NYX_AGENT_SVID__ENABLED.
const (
	EnvEnabled      = "ENABLED"        // "true" turns the switch on
	EnvFile         = "FILE"           // path to the PEM; wins over the vault
	EnvKeyVaultURL  = "KEYVAULT_URL"   // vault holding the PEM; defaults to EnvOptions.DefaultVaultURL
	EnvSecret       = "SECRET"         // secret name; defaults to DefaultSecret
	EnvServerCAFile = "SERVER_CA_FILE" // PEM bundle that verifies the gateway; defaults to system roots
	EnvServerCA     = "SERVER_CA"      // the same bundle as text, for a platform that cannot mount a file
	EnvRefresh      = "REFRESH"        // Go duration; defaults to DefaultRefresh
	EnvWait         = "WAIT"           // Go duration to wait for a first certificate; defaults to DefaultFirstWait, 0 tries once
)

// EnvOptions is what FromEnv cannot read from the environment.
type EnvOptions struct {
	// NewReader opens a SecretReader for a vault URL. A component passes its Key Vault reader
	// constructor here (natscreds.NewKeyVaultReader). Required unless the FILE variable is set.
	NewReader func(vaultURL string) (SecretReader, error)
	// DefaultVaultURL is used when the KEYVAULT_URL variable is unset: the Runner keeps the
	// certificate in the same vault as its NATS credentials, so a component passes the value of
	// NATS_CREDS_KEYVAULT_URL.
	DefaultVaultURL string
	Logger          *zap.Logger
}

// FromEnv reads the switch and, when it is on, returns a Source holding a checked certificate.
// When the switch is off it returns nil, nil: the caller keeps today's connections. When the switch
// is on, any problem is an error, and the caller must not start (fail closed).
func FromEnv(ctx context.Context, prefix string, opts EnvOptions) (*Source, error) {
	get := func(suffix string) string { return strings.TrimSpace(os.Getenv(prefix + suffix)) }

	on, err := parseBool(get(EnvEnabled))
	if err != nil {
		return nil, fmt.Errorf("svid: %s%s: %w", prefix, EnvEnabled, err)
	}
	if !on {
		return nil, nil
	}

	cfg := Config{File: get(EnvFile), Secret: get(EnvSecret), Logger: opts.Logger}

	cfg.FirstWait = DefaultFirstWait
	if v := get(EnvWait); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("svid: %s%s must be a Go duration of 0 or more, got %q", prefix, EnvWait, v)
		}
		cfg.FirstWait = d
	}

	if v := get(EnvRefresh); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("svid: %s%s must be a positive Go duration, got %q", prefix, EnvRefresh, v)
		}
		cfg.Refresh = d
	}

	caPath, caText := get(EnvServerCAFile), get(EnvServerCA)
	if caPath != "" && caText != "" {
		return nil, fmt.Errorf("svid: set %s%s or %s%s, not both", prefix, EnvServerCAFile, prefix, EnvServerCA)
	}
	if caPath != "" || caText != "" {
		name, b := prefix+EnvServerCA, []byte(caText)
		if caPath != "" {
			name = prefix + EnvServerCAFile
			var err error
			if b, err = os.ReadFile(caPath); err != nil {
				return nil, fmt.Errorf("svid: %s: %w", name, err)
			}
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(b) {
			return nil, fmt.Errorf("svid: %s holds no PEM certificate", name)
		}
		cfg.RootCAs = pool
	}

	if cfg.File == "" {
		vault := get(EnvKeyVaultURL)
		if vault == "" {
			vault = strings.TrimSpace(opts.DefaultVaultURL)
		}
		if vault == "" {
			return nil, fmt.Errorf("svid: switch is on but neither %s%s nor %s%s nor the NATS credentials vault is set",
				prefix, EnvFile, prefix, EnvKeyVaultURL)
		}
		if opts.NewReader == nil {
			return nil, errors.New("svid: switch is on but the component gave no Key Vault reader")
		}
		r, err := opts.NewReader(vault)
		if err != nil {
			return nil, fmt.Errorf("svid: open Key Vault reader: %w", err)
		}
		cfg.Reader = r
	}

	return New(ctx, cfg)
}

func parseBool(v string) (bool, error) {
	if v == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("want true or false, got %q", v)
	}
	return b, nil
}
