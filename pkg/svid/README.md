# svid

`github.com/wehubfusion/Icarus/pkg/svid` gives a Runner component the client certificate it
presents at WeHub's internal gateway, and keeps it current as Epistates renews it.

```go
import "github.com/wehubfusion/Icarus/pkg/svid"

src, err := svid.FromEnv(ctx, "RUNNER_SVID_", svid.EnvOptions{
	NewReader: func(vault string) (svid.SecretReader, error) {
		return natscreds.NewKeyVaultReader(vault)
	},
	DefaultVaultURL: os.Getenv("NATS_CREDS_KEYVAULT_URL"),
	Logger:          logger,
})
if err != nil {
	logger.Fatal("Runner certificate", zap.Error(err)) // switch on, no usable certificate
}
if src != nil {
	go src.Run(ctx)
	grpcCreds := credentials.NewTLS(src.TLSConfig())               // gRPC
	transport := &http.Transport{TLSClientConfig: src.TLSConfig()} // HTTP
	natsOpt := nats.Secure(src.TLSConfig())                        // NATS over WebSocket (wss://)
}
```

`src` is nil when the switch is off. The component then connects exactly as it did before.

## Why

Each Runner gets an X.509 SPIFFE certificate, `spiffe://runners.<env domain>/runner/<runner id>`,
issued by Epistates from a per-environment runner CA. Proxenos asks for a renewal through the
heartbeat, makes a new P-256 key each time, and writes the certificate, the runner CA certificate
and the private key as one secret, `svid--pem`, in the Runner's NATS credentials vault. The
internal gateway ends the Runner's TLS and requires a certificate from the runner CA.

Every component that calls WeHub needs the same three things: read that secret, notice a renewal
without a restart, and present the current certificate on each new connection. This package does
those once.

## What it checks

`Parse` accepts the PEM in the form Proxenos writes it, and refuses anything else:

| Check | Refused when |
| --- | --- |
| Blocks | Not exactly two `CERTIFICATE` blocks and one PKCS #8 `PRIVATE KEY` block; any other block type |
| Key | The private key does not match the certificate |
| SPIFFE id | Not exactly one URI, not `spiffe://`, or the path is not `/runner/<id>` |
| Use | The certificate does not allow client authentication |
| Dates | Not valid at the time of the check |
| Issuer | The certificate is not signed by the CA certificate beside it |

An error names the check that failed and never quotes the PEM.

## Renewal and failing closed

| Situation | Result |
| --- | --- |
| Switch off | `FromEnv` returns nil, nil. Nothing is read |
| Switch on, no file and no vault, or the first read fails or does not pass `Parse` | `FromEnv` returns an error. The component does not start |
| A later read fails, or reads a certificate that does not pass `Parse` | Logged as a warning; the certificate held stays in use |
| A later read returns a certificate that passes | It replaces the one held; the next handshake presents it |
| The certificate held expires with no renewal | `GetClientCertificate` returns `ErrNoCertificate`; every new handshake fails |

`Run` reads again every `REFRESH` (default 5 minutes). Epistates renews a 24 hour certificate once
fewer than 12 hours are left, so a renewal is picked up long before the old one expires.
Connections already open keep the certificate they were opened with; only new handshakes use the
renewal.

## Environment

`FromEnv` reads each variable with the prefix the component passes.

| Suffix | Default | Meaning |
| --- | --- | --- |
| `ENABLED` | `false` | `true` turns the switch on |
| `FILE` | | Path to the PEM. When set, the vault is not read |
| `KEYVAULT_URL` | `EnvOptions.DefaultVaultURL` | Vault that holds the PEM |
| `SECRET` | `svid--pem` | Secret name |
| `SERVER_CA_FILE` | system roots | PEM bundle that verifies the gateway's server certificate |
| `SERVER_CA` | | The same bundle as text, for a platform that cannot mount a file. Set one of the two, not both |
| `REFRESH` | `5m` | How often the PEM is read again (Go duration) |
| `WAIT` | `5m` | How long to wait at start for a first usable certificate before failing (Go duration; `0` tries once). On a fresh Runner Proxenos stores the first one a heartbeat or two after registration |

## Deployment header

`DeploymentHeader` (`x-wehub-deployment-id`) names the deployment a call is made for. The gateway
reads it, with the runner id from the certificate, when it mints a run passport. It grants nothing
by itself: a passport is minted only for a deployment assigned to the runner the certificate names.

`WithDeployment(ctx, id)` puts the id on a context. `UnaryDeploymentInterceptor`,
`StreamDeploymentInterceptor` (gRPC) and `DeploymentTransport` (HTTP) send it on calls made with
that context, and send nothing when the context carries none.

## Dependencies

The standard library, `go.uber.org/zap` and `google.golang.org/grpc`. The package does not import
the Azure SDK: a component passes its own Key Vault reader as a `SecretReader`.
