package pgentra

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeCred struct {
	scopes []string
	token  string
	err    error
}

func (f *fakeCred) GetToken(_ context.Context, opts policy.TokenRequestOptions) (azcore.AccessToken, error) {
	f.scopes = opts.Scopes
	if f.err != nil {
		return azcore.AccessToken{}, f.err
	}
	return azcore.AccessToken{Token: f.token, ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestTokenAsksForThePostgresScope(t *testing.T) {
	cred := &fakeCred{token: "tok"}
	got, err := FromCredential(cred).Token(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "tok", got)
	assert.Equal(t, []string{"https://ossrdbms-aad.database.windows.net/.default"}, cred.scopes)
}

func TestTokenWrapsTheCredentialError(t *testing.T) {
	boom := errors.New("boom")
	_, err := FromCredential(&fakeCred{err: boom}).Token(context.Background())
	require.Error(t, err)
	assert.ErrorIs(t, err, boom)
}

func TestTokenRefusesAnEmptyToken(t *testing.T) {
	_, err := FromCredential(&fakeCred{}).Token(context.Background())
	require.Error(t, err)
}

func TestFromCredentialRefusesNil(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("FromCredential(nil) did not panic")
		}
	}()
	FromCredential(nil)
}

func TestNewNeedsClientAndTenant(t *testing.T) {
	t.Setenv(EnvTokenFile, "/var/run/secrets/azure/tokens/azure-identity-token")

	_, err := New(Options{TenantID: "tenant"})
	assert.ErrorContains(t, err, "client ID")

	_, err = New(Options{ClientID: "client"})
	assert.ErrorContains(t, err, "tenant ID")
}

func TestNewNeedsATokenFile(t *testing.T) {
	t.Setenv(EnvTokenFile, "")
	_, err := New(Options{ClientID: "client", TenantID: "tenant"})
	assert.ErrorIs(t, err, ErrNoTokenFile)
}

func TestNewReadsTheWebhookTokenFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte("projected"), 0o600))
	t.Setenv(EnvTokenFile, file)

	src, err := New(Options{ClientID: "00000000-0000-0000-0000-000000000001", TenantID: "00000000-0000-0000-0000-000000000002"})
	require.NoError(t, err)
	assert.NotNil(t, src)
}

func TestNewPrefersAnExplicitTokenFile(t *testing.T) {
	t.Setenv(EnvTokenFile, "")
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte("projected"), 0o600))

	src, err := New(Options{ClientID: "00000000-0000-0000-0000-000000000001", TenantID: "00000000-0000-0000-0000-000000000002", TokenFilePath: file})
	require.NoError(t, err)
	assert.NotNil(t, src)
}
