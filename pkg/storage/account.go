package storage

import (
	"fmt"
	"strings"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/data/aztables"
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
	// SmallFiles is SmallFilesOff, SmallFilesRead or SmallFilesOn: whether the small files of a run are
	// kept in a table of the account. Empty is SmallFilesOff. With AuthEntra the table must exist and
	// the identity needs a table data role on it.
	SmallFiles string
}

func (c AccountConfig) smallFiles() string {
	if m := strings.ToLower(strings.TrimSpace(c.SmallFiles)); m != "" {
		return m
	}
	return SmallFilesOff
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
	switch c.smallFiles() {
	case SmallFilesOff, SmallFilesRead, SmallFilesOn:
	default:
		return fmt.Errorf("storage small files %q: want %q, %q or %q", c.SmallFiles, SmallFilesOff, SmallFilesRead, SmallFilesOn)
	}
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

	// tableURL is the account's table endpoint, empty with SmallFilesOff.
	tableURL string
	// small holds one smallFiles for each container, so that its clients share one queue.
	smallMu sync.Mutex
	small   map[string]*smallFiles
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
		a, err := OpenAccountWithCredential(cfg.AccountURL, cred)
		if err != nil {
			return nil, err
		}
		return a.withSmallFiles(cfg.smallFiles(), "")
	}
	cfg.ConnectionString = tidyConnectionString(cfg.ConnectionString)
	params := parseConnectionString(cfg.ConnectionString)
	serviceURL := params["BlobEndpoint"]
	if serviceURL == "" && params["AccountName"] != "" {
		serviceURL = fmt.Sprintf("https://%s.blob.core.windows.net", params["AccountName"])
	}
	a := &Account{cfg: cfg, serviceURL: strings.TrimRight(serviceURL, "/")}
	return a.withSmallFiles(cfg.smallFiles(), params["TableEndpoint"])
}

func (a *Account) withSmallFiles(mode, tableEndpointSetting string) (*Account, error) {
	a.cfg.SmallFiles = mode
	if mode == SmallFilesOff {
		return a, nil
	}
	var err error
	if a.tableURL, err = tableEndpoint(tableEndpointSetting, a.serviceURL); err != nil {
		return nil, fmt.Errorf("storage small files %q: %w", mode, err)
	}
	return a, nil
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
	var (
		client *AzureBlobClient
		err    error
	)
	if a.cred != nil {
		client, err = NewAzureBlobClientWithCredential(a.serviceURL, name, a.cred, logger)
	} else {
		client, err = NewAzureBlobClient(a.cfg.ConnectionString, name, logger)
	}
	if err != nil {
		return nil, err
	}
	if client.small, err = a.smallFilesOf(name, logger); err != nil {
		return nil, err
	}
	return client, nil
}

// smallFilesOf returns the small files of a container, or nil with SmallFilesOff.
func (a *Account) smallFilesOf(container string, logger *zap.Logger) (*smallFiles, error) {
	if a.tableURL == "" {
		return nil, nil
	}
	a.smallMu.Lock()
	defer a.smallMu.Unlock()
	if s := a.small[container]; s != nil {
		return s, nil
	}
	var (
		client *aztables.Client
		err    error
		url    = a.tableURL + "/" + tableName(container)
	)
	if a.cred != nil {
		client, err = aztables.NewClient(url, a.cred, tableClientOptions(false))
	} else {
		params := parseConnectionString(a.cfg.ConnectionString)
		var key *aztables.SharedKeyCredential
		if key, err = aztables.NewSharedKeyCredential(params["AccountName"], params["AccountKey"]); err == nil {
			client, err = aztables.NewClientWithSharedKey(url, key, tableClientOptions(strings.HasPrefix(strings.ToLower(url), "http://")))
		}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create table client: %w", err)
	}
	s := newSmallFiles(&azureTable{client: client, create: a.cred == nil}, a.cfg.SmallFiles, logger)
	if a.small == nil {
		a.small = map[string]*smallFiles{}
	}
	a.small[container] = s
	return s, nil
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
