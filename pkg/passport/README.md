# passport

`github.com/wehubfusion/Icarus/pkg/passport` reads the caller's identity from the claims of a bearer
token that the service's Istio sidecar has already verified. The token is either a Cerberus passport
or an Entra access token. Services accept both while they move to passports.

```go
import "github.com/wehubfusion/Icarus/pkg/passport"

pc := passport.Config{Issuer: cfg.Passport.Issuer, Audience: "wehub-platform"}

claims := jwt.MapClaims{}
if _, _, err := jwt.NewParser().ParseUnverified(token, claims); err != nil {
	// ...
}
id, err := pc.Identity(claims)
if err != nil {
	return status.Error(codes.Unauthenticated, "invalid token")
}
// clientID: the X-Client-Id the caller sent, or "".
org, err := passport.Organization(id, clientID)
if err != nil {
	return status.Error(codes.PermissionDenied, "organisation does not match the passport")
}
```

It imports only the standard library. `jwt.MapClaims` is a `map[string]any`, so services pass it
straight in, whichever JWT library they use.

## Why

Cerberus issues passports: short ES256 JWTs that name the person, the organisation and the reason
for the call. Each service's sidecar verifies them against Cerberus's key set. Today each service
reads `oid` from an Entra token and takes the organisation from `X-Client-Id`. A passport has no
`oid`. It names the person in `uid` and the organisation in `org`.

A service that reads a passport as an Entra token finds no person in it. Some services (Apollo,
Hermes, Iris, Morpheus and Nyx) skip the Cerberus check for a mesh workload calling as itself,
meaning a call from a mesh workload that names no person. That reading would make those services
skip the check for a person's request. This package reads both kinds the same way in every
service. A token that claims to be a passport is never read as an Entra token.

## What it checks

The sidecar's RequestAuthentication checks the signature, key, expiry and issuer. The package
doesn't check them again. It checks the following:

| Token | Read as | Refused when |
| --- | --- | --- |
| Has `ptype`, or `iss` is the configured issuer | Passport | `Config.Issuer` is empty (`ErrPassportsNotAccepted`); `iss` is not `Config.Issuer` (`ErrUntrustedIssuer`); `aud` lacks `Config.Audience` (`ErrWrongAudience`); the type's claims are missing (`ErrMalformed`) |
| Anything else | Entra access token | Never: it reads as services read Entra tokens today |

| `ptype` | Needs | `UserID` | `Organization` |
| --- | --- | --- | --- |
| `request` | `uid` and `org` as UUIDs; `actor`, if present, `person` or `service_account` | `uid` | `org` |
| `job` | `org` as a UUID, `job`, `kind`; `uid` a UUID if present | `uid`, or empty for a job a workload started | `org` |
| `maintenance` | `svc`, `purpose`, and no `uid` or `org` | empty | empty |
| `run` | `svc`; `org`, `runner` (not the nil UUID) and `dep` as UUIDs; `sub` equal to `dep`; `refs`, a list (possibly empty) of `{type, id}`; no `uid` | empty | `org` |
| `staff` | `uid` as a UUID, `svc`, `actor` `person`, and no `org` | `uid` | empty |
| any other | refused (`ErrMalformed`) | | |

`actor` belongs to request and staff passports only, and a job, maintenance or run passport carrying
it is refused. A request passport without it was issued before the claim existed and is a person's.
`Identity.Actor` is `ActorPerson` or `ActorServiceAccount`, and `Identity.AppOnly` is true for a
service account. A service account's `uid` is its service principal's object id, the principal its
roles are assigned to, so `NamesPerson` is true for it and the Cerberus check must run as for a
person.

`sub` is never used as the person. In a job passport it is the job id, in a maintenance passport
it is the workload, and in a run passport it is the deployment.

A run passport is a customer Runner's, issued by Cerberus at the internal gateway from the Runner's
certificate and the deployment (a workflow published to that Runner) it names. `Identity.Runner`,
`Identity.Deployment` and `Identity.References` carry its claims. It names no person, so
`NamesPerson` is false; it may read only what its deployment references, which
`Identity.ReferencesResource(type, id)` answers. Cerberus's `CheckAccess` allows it `read` on those
resources and nothing else.

A staff passport is a WeHub staff member's, issued by Cerberus at the admin gateway
(`api.admin.<domain>`) to a person who holds a staff role at the cluster scope. It names the person
and no organisation; `svc` is the admin gateway. `AppOnly` is always false: Cerberus refuses service
accounts there. Only the person's cluster-scope roles count for it, in whichever organisation a
request names; the person's own memberships do not.

For an Entra token, `UserID` is `oid`. `Email` is the first of `email`, `preferred_username` and
`unique_name` that contains `@` and isn't a guest UPN (`#EXT#`). `AppOnly` is true when `idtyp` is
`app`, or, when there is no `idtyp`, when `oid` equals `sub` and the token has no `scp`.

## Rules for callers

- Use `Identity.NamesPerson()` to decide whether a token names a principal to check, not a check
  on `oid`. Use `Identity.AppOnly` to tell a service account (or an Entra app-only token) from a
  person, for example to keep staff routes for people.
- Take the organisation from `Organization(id, header)`. For a request, job or run passport it
  returns the passport's `org`. A header that names another organisation is refused. For an Entra
  token, a maintenance passport or a staff passport it returns the header, as today. With a staff
  passport, pass the header's organisation to Cerberus as usual: its check counts only the person's
  cluster-scope roles there.
- Leave `Config.Issuer` empty until the service's RequestAuthentication trusts Cerberus's issuer.
  With an empty issuer, every passport is refused.
- The claim names are a cross-service contract. They are defined in Olympus
  `docs/architecture/shared-contracts.md` ("Passport") and `cerberus/internal/domain/passport.go`.
