# pgentra

`github.com/wehubfusion/Icarus/pkg/pgentra` gets the Microsoft Entra access token a service sends
as its password to Azure Database for PostgreSQL, from its AKS workload identity.

```go
import "github.com/wehubfusion/Icarus/pkg/pgentra"

src, err := pgentra.New(pgentra.Options{
	ClientID: cfg.Database.Entra.ClientID, // the identity mapped to the service's Postgres role
	TenantID: cfg.Database.Entra.TenantID,
})
if err != nil {
	return nil, err
}

poolConfig, err := pgxpool.ParseConfig(connString) // no password in it
if err != nil {
	return nil, err
}
poolConfig.BeforeConnect = func(ctx context.Context, cc *pgx.ConnConfig) error {
	token, err := src.Token(ctx)
	if err != nil {
		return err
	}
	cc.Password = token
	return nil
}
```

The package does not import pgx, so any client works: node-postgres and Temporal take the token
the same way, from a function or a command.

## How it works

- The server checks the token only when a connection opens. An open connection keeps working after
  its token expires, so a pool needs a fresh token for each new connection only. `MaxConnLifetime`
  recycles connections as before.
- `Token` is cheap to call for every new connection: the credential caches the token and renews it
  before it expires.
- The identity is the pod's workload identity. The pod carries the label
  `azure.workload.identity/use: "true"`, and the webhook projects the service account token and sets
  `AZURE_FEDERATED_TOKEN_FILE`. The service account needs a federated credential on the identity.
- `ClientID` and `TenantID` are passed explicitly rather than read from the service account's
  annotation, because a pod's service account may already be annotated with another identity, the
  one it uses for Key Vault, Graph or Marketplace calls. One service account can be federated to
  several identities.
- The Postgres role is mapped to the identity's object ID on the server, for example with
  `SECURITY LABEL FOR "pgaadauth" ON ROLE <role> IS 'aadauth,oid=<object id>,type=service'`. The
  login user is that role's name.

`FromCredential` wraps any other credential, such as `azidentity.AzureCLICredential` for a person
connecting from a laptop.
