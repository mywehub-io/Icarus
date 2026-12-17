package workloadidentity

import (
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	testClient = "00000000-0000-0000-0000-000000000001"
	testTenant = "00000000-0000-0000-0000-000000000002"
	testFile   = "/var/run/secrets/azure/tokens/azure-identity-token"
)

func clearEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{EnvClientID, EnvTenantID, EnvTokenFile} {
		t.Setenv(name, "")
	}
}

func TestNewCredentialFromOptions(t *testing.T) {
	clearEnv(t)
	cred, err := NewCredential(Options{ClientID: testClient, TenantID: testTenant, TokenFilePath: testFile})
	require.NoError(t, err)
	require.NotNil(t, cred)
}

// A pod whose service account is annotated needs no identity of its own in configuration.
func TestNewCredentialFromTheWebhookEnvironment(t *testing.T) {
	t.Setenv(EnvClientID, testClient)
	t.Setenv(EnvTenantID, testTenant)
	t.Setenv(EnvTokenFile, testFile)
	cred, err := NewCredential(Options{})
	require.NoError(t, err)
	require.NotNil(t, cred)
}

func TestNewCredentialNamesWhatIsMissing(t *testing.T) {
	clearEnv(t)
	_, err := NewCredential(Options{TenantID: testTenant, TokenFilePath: testFile})
	require.ErrorContains(t, err, "client ID")
	_, err = NewCredential(Options{ClientID: testClient, TokenFilePath: testFile})
	require.ErrorContains(t, err, "tenant ID")
	_, err = NewCredential(Options{ClientID: testClient, TenantID: testTenant})
	require.ErrorIs(t, err, ErrNoTokenFile)
}

func TestValueOrEnvPrefersTheOption(t *testing.T) {
	t.Setenv(EnvClientID, "from-env")
	require.Equal(t, "from-option", valueOrEnv(" from-option ", EnvClientID))
	require.Equal(t, "from-env", valueOrEnv(" ", EnvClientID))
}
