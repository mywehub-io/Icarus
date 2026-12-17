package storage

import (
	"fmt"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"go.uber.org/zap"

	"github.com/wehubfusion/Icarus/pkg/workloadidentity"
)

// How an Account signs in (AccountConfig.Auth).
const (
	// AuthKey signs requests with the account key in ConnectionString. The default.
	AuthKey = "key"
	// AuthEntra sends Microsoft Entra tokens for the pod's workload identity. No key is held.
	AuthEntra = "entra"
)

// AccountConfig names a storage account and how to sign in to it.
type AccountConfig struct {
	// Auth is AuthKey or AuthEntra. Empty is AuthKey.
	Auth string
	// ConnectionString holds the account key, for AuthKey. With AuthEntra it is ignored, even when
	// set.
	ConnectionString string
	// AccountURL is https://<account>.blob.core.windows.net, for AuthEntra.
	AccountURL string
	// ClientID and TenantID name the identity for AuthEntra. Empty uses the one the pod's service
	// account is annotated with (pkg/workloadidentity).
	ClientID string
	TenantID string
}

func (c AccountConfig) auth() string {
	if a := strings.ToLower(strings.TrimSpace(c.Auth)); a != "" {
		return a
	}
	return AuthKey
}

// Entra reports whether the account is signed in to with AuthEntra, however Auth is written.
func (c AccountConfig) Entra() bool { return c.auth() == AuthEntra }

// Configured reports whether the configuration names an account: a connection string for AuthKey, an
// account URL for AuthEntra. A service whose storage is optional tests this, never the connection
// string, which an Entra login leaves empty.
func (c AccountConfig) Configured() bool {
	if c.Entra() {
		return strings.TrimSpace(c.AccountURL) != ""
	}
	return strings.TrimSpace(c.ConnectionString) != ""
}

// Validate refuses an unknown Auth and a login without what it needs. It reads no environment, so a
// configuration can be checked outside a pod.
func (c AccountConfig) Validate() error {
	switch c.auth() {
	case AuthKey:
		if strings.TrimSpace(c.ConnectionString) == "" {
			return fmt.Errorf("storage auth %q needs a connection string", AuthKey)
		}
		return nil
	case AuthEntra:
		if _, err := normaliseAccountURL(c.AccountURL); err != nil {
			return fmt.Errorf("storage auth %q: %w", AuthEntra, err)
		}
		return nil
	default:
		return fmt.Errorf("storage auth %q: want %q or %q", c.Auth, AuthKey, AuthEntra)
	}
}

// Account opens clients for one storage account. Every client it makes shares one credential, so a
// process asks for one token however many clients it has. It is safe for concurrent use.
type Account struct {
	cfg        AccountConfig
	cred       azcore.TokenCredential
	serviceURL string
}

// OpenAccount validates cfg and prepares its credential. It sends no request.
func OpenAccount(cfg AccountConfig) (*Account, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Entra() {
		cred, err := workloadidentity.NewCredential(workloadidentity.Options{ClientID: cfg.ClientID, TenantID: cfg.TenantID})
		if err != nil {
			return nil, fmt.Errorf("storage auth %q: %w", AuthEntra, err)
		}
		return OpenAccountWithCredential(cfg.AccountURL, cred)
	}
	cfg.ConnectionString = tidyConnectionString(cfg.ConnectionString)
	params := parseConnectionString(cfg.ConnectionString)
	serviceURL := params["BlobEndpoint"]
	if serviceURL == "" && params["AccountName"] != "" {
		serviceURL = fmt.Sprintf("https://%s.blob.core.windows.net", params["AccountName"])
	}
	return &Account{cfg: cfg, serviceURL: strings.TrimRight(serviceURL, "/")}, nil
}

// tidyConnectionString drops the space around a connection string's parts and the parts that are
// empty or no pair, as parseConnectionString does. The SDK's own parser, which Client uses, keeps the
// space, so a final newline would end up in every request's URL.
func tidyConnectionString(connectionString string) string {
	var parts []string
	for _, part := range strings.Split(connectionString, ";") {
		if part = strings.TrimSpace(part); strings.Index(part, "=") > 0 {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, ";")
}

// OpenAccountWithCredential is OpenAccount for AuthEntra with a given credential, such as a managed
// identity's outside AKS, or a fake in tests.
func OpenAccountWithCredential(accountURL string, cred azcore.TokenCredential) (*Account, error) {
	if cred == nil {
		return nil, fmt.Errorf("storage auth %q: credential is required", AuthEntra)
	}
	serviceURL, err := normaliseAccountURL(accountURL)
	if err != nil {
		return nil, fmt.Errorf("storage auth %q: %w", AuthEntra, err)
	}
	return &Account{cfg: AccountConfig{Auth: AuthEntra, AccountURL: serviceURL}, cred: cred, serviceURL: serviceURL}, nil
}

// Entra reports whether the account is reached with an Entra credential. Such a client may create no
// container and signs a SAS with a user delegation key.
func (a *Account) Entra() bool { return a.cred != nil }

// ServiceURL is the account's blob endpoint, without a final slash.
func (a *Account) ServiceURL() string { return a.serviceURL }

// Container returns an AzureBlobClient on the named container.
func (a *Account) Container(name string, logger *zap.Logger) (*AzureBlobClient, error) {
	if a.cred != nil {
		return NewAzureBlobClientWithCredential(a.serviceURL, name, a.cred, logger)
	}
	return NewAzureBlobClient(a.cfg.ConnectionString, name, logger)
}

// Client returns the Azure SDK's own client for the account, for what AzureBlobClient does not offer:
// listing, conditional writes, user delegation keys. It shares this package's connection pool. The
// caller must not build clients for URLs it was given from it: with an Entra credential that sends
// the token to their host.
func (a *Account) Client() (*azblob.Client, error) {
	insecure := a.cred == nil && strings.HasPrefix(strings.ToLower(a.serviceURL), "http://")
	opts := &azblob.ClientOptions{ClientOptions: clientOptions(insecure)}
	var (
		client *azblob.Client
		err    error
	)
	if a.cred != nil {
		client, err = azblob.NewClient(a.serviceURL, a.cred, opts)
	} else {
		client, err = azblob.NewClientFromConnectionString(a.cfg.ConnectionString, opts)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create blob client: %w", err)
	}
	return client, nil
}
