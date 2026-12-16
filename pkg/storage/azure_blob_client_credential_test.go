package storage

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const testAccountURL = "https://runs.blob.core.windows.net"

type fakeCredential struct {
	mu    sync.Mutex
	calls int
}

func (f *fakeCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return azcore.AccessToken{Token: "entra-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestNewAzureBlobClientWithCredentialValidates(t *testing.T) {
	cred, log := &fakeCredential{}, zap.NewNop()
	for _, bad := range []string{
		"", "runs", "http://runs.blob.core.windows.net", "https://", "https://user@runs.blob.core.windows.net",
		testAccountURL + "/elysium", testAccountURL + "?sig=x", testAccountURL + "#x",
	} {
		_, err := NewAzureBlobClientWithCredential(bad, "elysium", cred, log)
		require.Error(t, err, bad)
	}
	_, err := NewAzureBlobClientWithCredential(testAccountURL, "", cred, log)
	require.ErrorContains(t, err, "container name")
	_, err = NewAzureBlobClientWithCredential(testAccountURL, "elysium", nil, log)
	require.ErrorContains(t, err, "credential")
	_, err = NewAzureBlobClientWithCredential(testAccountURL, "elysium", cred, nil)
	require.ErrorContains(t, err, "logger")

	c, err := NewAzureBlobClientWithCredential(" "+testAccountURL+"/ ", "elysium", cred, log)
	require.NoError(t, err)
	require.Equal(t, testAccountURL+"/elysium/results%2Fa.zip", c.URLFor("results/a.zip"))
}

// A URL that is not on the account is refused by every method that takes one, and no token is even
// asked for, let alone sent.
func TestEntraClientRefusesForeignURLs(t *testing.T) {
	cred := &fakeCredential{}
	c, err := NewAzureBlobClientWithCredential(testAccountURL, "elysium", cred, zap.NewNop())
	require.NoError(t, err)
	ctx := context.Background()
	for _, u := range []string{
		"https://attacker.example/elysium/a",
		"https://runs.blob.core.windows.net.attacker.example/elysium/a",
		"https://other.blob.core.windows.net/elysium/a",
		"https://runs.blob.core.windows.net@attacker.example/elysium/a",
		"https://x@runs.blob.core.windows.net/elysium/a",
		"https://runs.blob.core.windows.net:8443/elysium/a",
		"http://runs.blob.core.windows.net/elysium/a",
		"//runs.blob.core.windows.net/elysium/a",
		"/elysium/a",
		"https://runs.blob.core.windows.net\\@attacker.example/elysium/a",
	} {
		_, err := c.DownloadFromURL(ctx, u)
		require.ErrorIs(t, err, ErrForeignBlobURL, u)
		_, err = c.DownloadRange(ctx, u, 0, 1)
		require.ErrorIs(t, err, ErrForeignBlobURL, u)
		_, err = c.BlobSize(ctx, u)
		require.ErrorIs(t, err, ErrForeignBlobURL, u)
	}
	require.Zero(t, cred.calls)
}

func TestForeignURLErrorHidesTheQuery(t *testing.T) {
	c, err := NewAzureBlobClientWithCredential(testAccountURL, "elysium", &fakeCredential{}, zap.NewNop())
	require.NoError(t, err)
	_, err = c.DownloadFromURL(context.Background(), "https://other.example/a?sig=secret")
	require.NotContains(t, err.Error(), "secret")
}

func TestEntraClientAcceptsItsOwnHostInAnyCase(t *testing.T) {
	c, err := NewAzureBlobClientWithCredential(testAccountURL, "elysium", &fakeCredential{}, zap.NewNop())
	require.NoError(t, err)
	_, err = c.blobClientForURL("HTTPS://Runs.Blob.Core.Windows.Net/athena/a%2Fb.json")
	require.NoError(t, err)
}

// A shared-key client keeps reading any URL its key signs, as before.
func TestSharedKeyClientHasNoHostRule(t *testing.T) {
	c, err := NewAzureBlobClient("AccountName=dev;AccountKey=a2V5;BlobEndpoint=http://azurite:10000/dev", "elysium", zap.NewNop())
	require.NoError(t, err)
	_, err = c.blobClientForURL("http://127.0.0.1:10000/dev/elysium/a")
	require.NoError(t, err)
}

// Against a server: requests carry the token, and uploading creates no container.
func TestEntraClientRequests(t *testing.T) {
	var (
		mu   sync.Mutex
		seen []string
	)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer entra-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusCreated)
			return
		}
		_, _ = w.Write([]byte("body"))
	}))
	defer srv.Close()
	previous := sharedHTTPClient
	sharedHTTPClient = srv.Client()
	defer func() { sharedHTTPClient = previous }()

	c, err := NewAzureBlobClientWithCredential(srv.URL, "elysium", &fakeCredential{}, zap.NewNop())
	require.NoError(t, err)
	ctx := context.Background()

	got, err := c.UploadResult(ctx, "results/a.json", []byte("{}"), nil)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(got, srv.URL+"/elysium/results%2Fa.json"))
	_, err = c.UploadStream(ctx, "results/b.json", strings.NewReader("{}"), "", nil)
	require.NoError(t, err)
	body, err := c.DownloadFromURL(ctx, got)
	require.NoError(t, err)
	require.Equal(t, "body", string(body))

	for _, s := range seen {
		require.NotContains(t, s, "restype=container", "a client with an Entra credential must not create containers")
	}
	require.NotEmpty(t, seen)
}
