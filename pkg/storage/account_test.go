package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/wehubfusion/Icarus/pkg/workloadidentity"
)

const testKeyConnection = "AccountName=dev;AccountKey=a2V5;BlobEndpoint=http://azurite:10000/dev"

func TestAccountConfigValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg        AccountConfig
		configured bool
		err        string
	}{
		"key by default":              {AccountConfig{ConnectionString: testKeyConnection}, true, ""},
		"key":                         {AccountConfig{Auth: "key", ConnectionString: testKeyConnection}, true, ""},
		"key without a string":        {AccountConfig{}, false, "needs a connection string"},
		"key ignores the URL":         {AccountConfig{AccountURL: testAccountURL}, false, "needs a connection string"},
		"entra":                       {AccountConfig{Auth: "Entra ", AccountURL: testAccountURL}, true, ""},
		"entra without a URL":         {AccountConfig{Auth: "entra", ConnectionString: testKeyConnection}, false, "account URL is required"},
		"entra with a plain URL":      {AccountConfig{Auth: "entra", AccountURL: "http://x"}, true, "must be https"},
		"unknown, never taken as key": {AccountConfig{Auth: "entraa", ConnectionString: testKeyConnection}, true, `want "key" or "entra"`},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.configured, tc.cfg.Configured())
			err := tc.cfg.Validate()
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.err)
			_, openErr := OpenAccount(tc.cfg)
			require.ErrorContains(t, openErr, tc.err)
		})
	}
}

func TestOpenAccountWithTheKey(t *testing.T) {
	a, err := OpenAccount(AccountConfig{ConnectionString: testKeyConnection})
	require.NoError(t, err)
	require.False(t, a.Entra())
	require.Equal(t, "http://azurite:10000/dev", a.ServiceURL())
	c, err := a.Container("elysium", zap.NewNop())
	require.NoError(t, err)
	require.NotNil(t, c.sharedKey)
	require.Nil(t, c.token)
	_, err = a.Client()
	require.NoError(t, err)

	a, err = OpenAccount(AccountConfig{ConnectionString: "AccountName=dev;AccountKey=a2V5"})
	require.NoError(t, err)
	require.Equal(t, "https://dev.blob.core.windows.net", a.ServiceURL())
}

func TestOpenAccountWithEntra(t *testing.T) {
	cfg := AccountConfig{Auth: AuthEntra, AccountURL: testAccountURL + "/", ConnectionString: testKeyConnection}
	for _, name := range []string{workloadidentity.EnvClientID, workloadidentity.EnvTenantID, workloadidentity.EnvTokenFile} {
		t.Setenv(name, "")
	}
	cfg.ClientID, cfg.TenantID = "client", "tenant"
	_, err := OpenAccount(cfg)
	require.ErrorIs(t, err, workloadidentity.ErrNoTokenFile)

	t.Setenv(workloadidentity.EnvTokenFile, "/token")
	a, err := OpenAccount(cfg)
	require.NoError(t, err)
	require.True(t, a.Entra())
	require.Equal(t, testAccountURL, a.ServiceURL())
	c, err := a.Container("elysium", zap.NewNop())
	require.NoError(t, err)
	// A connection string left set is never used.
	require.Nil(t, c.sharedKey)
	require.NotNil(t, c.token)
	sdk, err := a.Client()
	require.NoError(t, err)
	require.Equal(t, testAccountURL, sdk.URL())
}

// The URL is refused without repeating it: a connection string set there by mistake holds the key.
func TestAccountURLIsNeverQuoted(t *testing.T) {
	for _, u := range []string{
		"BlobEndpoint=https://acct.blob.core.windows.net;AccountName=acct;AccountKey=c2VjcmV0",
		"AccountName=acct;AccountKey=c2VjcmV0:",
		"https://acct.blob.core.windows.net?sig=c2VjcmV0\n&x",
		"https://acct.blob.core.windows.net/elysium?sig=c2VjcmV0",
	} {
		err := AccountConfig{Auth: AuthEntra, AccountURL: u}.Validate()
		require.Error(t, err)
		require.NotContains(t, err.Error(), "c2VjcmV0")
	}
}

// An untidy connection string, such as one with a final newline, works in the SDK's client as it does
// in Container's.
func TestOpenAccountTidiesTheConnectionString(t *testing.T) {
	for _, cs := range []string{
		"DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5;EndpointSuffix=core.windows.net\n",
		"DefaultEndpointsProtocol=https; AccountName=acct; AccountKey=a2V5;;EndpointSuffix=core.windows.net;\n",
	} {
		a, err := OpenAccount(AccountConfig{ConnectionString: cs})
		require.NoError(t, err)
		require.Equal(t, "https://acct.blob.core.windows.net", a.ServiceURL())
		sdk, err := a.Client()
		require.NoError(t, err)
		require.Equal(t, "https://acct.blob.core.windows.net/", sdk.URL())
		_, err = a.Container("elysium", zap.NewNop())
		require.NoError(t, err)
	}
}
