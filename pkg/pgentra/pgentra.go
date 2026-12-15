// Package pgentra gets the Microsoft Entra access tokens a workload uses as its password for Azure
// Database for PostgreSQL.
//
// An Entra-enabled server accepts a token in the password field of a normal Postgres login, for
// the role mapped to the token's identity. The server checks the token only when a connection
// opens: a connection outlives its token, and a pool needs a fresh token for each new connection
// only. TokenSource.Token is cheap to call for every new connection, because the credential caches
// the token and renews it before it expires.
//
// The identity comes from AKS workload identity: the pod carries the label
// azure.workload.identity/use "true", and the webhook projects the service account token and sets
// AZURE_FEDERATED_TOKEN_FILE. The client ID and tenant ID are passed explicitly, not read from the
// service account's annotation, because a pod's service account may already be annotated with
// another identity: the one it uses for Key Vault, Graph or Marketplace calls.
package pgentra

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
)

// Scope is the resource every Azure Database for PostgreSQL token is issued for, in Azure's public
// cloud.
const Scope = "https://ossrdbms-aad.database.windows.net/.default"

// EnvTokenFile is the variable the workload identity webhook sets to the projected token's path.
const EnvTokenFile = "AZURE_FEDERATED_TOKEN_FILE"

// Options names the identity a TokenSource signs in as.
type Options struct {
	// ClientID is the client ID of the managed identity (or app registration) mapped to the
	// Postgres role. Required.
	ClientID string
	// TenantID is the Entra tenant the server trusts. Required.
	TenantID string
	// TokenFilePath is the projected service account token. Empty reads AZURE_FEDERATED_TOKEN_FILE.
	TokenFilePath string
}

// TokenSource returns access tokens for Postgres logins.
type TokenSource struct {
	cred azcore.TokenCredential
}

// ErrNoTokenFile is returned when no token file is given and AZURE_FEDERATED_TOKEN_FILE is unset:
// the pod is missing the azure.workload.identity/use label, or the service account has no
// federated credential for it.
var ErrNoTokenFile = errors.New("pgentra: no federated token file: set Options.TokenFilePath or " + EnvTokenFile + " (is the pod labelled azure.workload.identity/use?)")

// New returns a TokenSource for a workload identity. It reads no token yet: the first Token call
// does, so a pod whose token file appears late still starts.
func New(opts Options) (*TokenSource, error) {
	clientID := strings.TrimSpace(opts.ClientID)
	tenantID := strings.TrimSpace(opts.TenantID)
	if clientID == "" {
		return nil, errors.New("pgentra: client ID is required")
	}
	if tenantID == "" {
		return nil, errors.New("pgentra: tenant ID is required")
	}
	tokenFile := strings.TrimSpace(opts.TokenFilePath)
	if tokenFile == "" {
		tokenFile = os.Getenv(EnvTokenFile)
	}
	if tokenFile == "" {
		return nil, ErrNoTokenFile
	}
	cred, err := azidentity.NewWorkloadIdentityCredential(&azidentity.WorkloadIdentityCredentialOptions{
		ClientID:      clientID,
		TenantID:      tenantID,
		TokenFilePath: tokenFile,
	})
	if err != nil {
		return nil, fmt.Errorf("pgentra: workload identity credential: %w", err)
	}
	return &TokenSource{cred: cred}, nil
}

// FromCredential returns a TokenSource over any credential, such as azidentity's
// AzureCLICredential for a person connecting from a laptop. A nil credential panics here, at
// start-up, rather than at the first connection.
func FromCredential(cred azcore.TokenCredential) *TokenSource {
	if cred == nil {
		panic("pgentra: FromCredential: nil credential")
	}
	return &TokenSource{cred: cred}
}

// Token returns an access token to use as the Postgres password.
func (s *TokenSource) Token(ctx context.Context) (string, error) {
	tok, err := s.cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{Scope}})
	if err != nil {
		return "", fmt.Errorf("pgentra: get token: %w", err)
	}
	if tok.Token == "" {
		return "", errors.New("pgentra: get token: empty token")
	}
	return tok.Token, nil
}
