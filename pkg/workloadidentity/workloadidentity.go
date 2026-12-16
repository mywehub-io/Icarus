// Package workloadidentity builds the Microsoft Entra credential of an AKS workload identity.
//
// The pod carries the label azure.workload.identity/use "true", and the webhook projects the
// service account token and sets AZURE_FEDERATED_TOKEN_FILE. The credential exchanges that token
// for access tokens, caches them and renews them before they expire, so one credential serves a
// process for its lifetime.
//
// A client that can, names its identity explicitly: a service account may be annotated with another
// identity, the one it uses for Key Vault, Graph or Marketplace calls. One service account can be
// federated to several identities.
package workloadidentity

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
)

// The variables the workload identity webhook sets in a labelled pod.
const (
	// EnvTokenFile is the projected service account token's path.
	EnvTokenFile = "AZURE_FEDERATED_TOKEN_FILE"
	// EnvClientID is the client ID the pod's service account is annotated with.
	EnvClientID = "AZURE_CLIENT_ID"
	// EnvTenantID is the tenant of that identity.
	EnvTenantID = "AZURE_TENANT_ID"
)

// Options names the identity to sign in as.
type Options struct {
	// ClientID is the client ID of the managed identity or app registration. Empty reads
	// AZURE_CLIENT_ID, the identity the pod's service account is annotated with.
	ClientID string
	// TenantID is the identity's Entra tenant. Empty reads AZURE_TENANT_ID.
	TenantID string
	// TokenFilePath is the projected service account token. Empty reads AZURE_FEDERATED_TOKEN_FILE.
	TokenFilePath string
}

// ErrNoTokenFile is returned when no token file is given and AZURE_FEDERATED_TOKEN_FILE is unset:
// the pod is missing the azure.workload.identity/use label.
var ErrNoTokenFile = errors.New("workloadidentity: no federated token file: set Options.TokenFilePath or " + EnvTokenFile + " (is the pod labelled azure.workload.identity/use?)")

// NewCredential returns the credential opts names. It reads no token yet: the first request does,
// so a pod whose token file appears late still starts.
func NewCredential(opts Options) (azcore.TokenCredential, error) {
	clientID := valueOrEnv(opts.ClientID, EnvClientID)
	if clientID == "" {
		return nil, errors.New("workloadidentity: client ID is required: set Options.ClientID or annotate the service account (" + EnvClientID + " is unset)")
	}
	tenantID := valueOrEnv(opts.TenantID, EnvTenantID)
	if tenantID == "" {
		return nil, errors.New("workloadidentity: tenant ID is required: set Options.TenantID (" + EnvTenantID + " is unset)")
	}
	tokenFile := valueOrEnv(opts.TokenFilePath, EnvTokenFile)
	if tokenFile == "" {
		return nil, ErrNoTokenFile
	}
	cred, err := azidentity.NewWorkloadIdentityCredential(&azidentity.WorkloadIdentityCredentialOptions{
		ClientID:      clientID,
		TenantID:      tenantID,
		TokenFilePath: tokenFile,
	})
	if err != nil {
		return nil, fmt.Errorf("workloadidentity: %w", err)
	}
	return cred, nil
}

func valueOrEnv(value, env string) string {
	if v := strings.TrimSpace(value); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv(env))
}
