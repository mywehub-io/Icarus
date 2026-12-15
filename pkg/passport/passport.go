// Package passport reads the caller's identity from the claims of a bearer token that the service's
// Istio sidecar has already verified: a Cerberus passport, or an Entra access token while services
// move to passports.
//
// A passport is a short-lived ES256 JWT that Cerberus issues and every sidecar verifies against
// Cerberus's key set. It names the person (uid), the organisation (org) and what the call is for
// (ptype: request, job, maintenance, run or staff), so a service reads the organisation from the
// passport and not from a header the caller chose. The claim names are the contract in Olympus
// docs/architecture/shared-contracts.md ("Passport").
//
// The package checks no signature, expiry or key: the sidecar's RequestAuthentication does that,
// and a service parses the token unverified, as it does today. What the package does check is that
// a token which says it is a passport (it carries ptype) comes from the configured Cerberus issuer
// and has the claims its type needs. Such a token is never read as an Entra token: a passport has
// no oid, and reading it as one would name no person, which some services treat as a workload
// acting for itself.
//
// It imports only the standard library, so any Go service can use it with the JWT library it
// already has: pass jwt.MapClaims, which is a map[string]any.
package passport

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Type is a passport's ptype claim.
type Type string

const (
	// TypeRequest names a person and an organisation, for a request an entry point accepted.
	TypeRequest Type = "request"
	// TypeJob names an Iris job, its kind, the person who started it and its organisation.
	TypeJob Type = "job"
	// TypeMaintenance names a workload and a purpose; no person and no organisation.
	TypeMaintenance Type = "maintenance"
	// TypeRun names a customer runner, the deployment (a workflow published to that runner) it acts
	// for, the deployment's organisation and the resources the deployment references; no person.
	// Cerberus issues it at the internal gateway from the runner's certificate.
	TypeRun Type = "run"
	// TypeStaff names a WeHub staff member acting as staff: a person and no organisation. Cerberus
	// issues it at the admin gateway, only to a person who holds a staff role at the cluster scope,
	// and counts only the person's cluster-scope roles for it, in whichever organisation a request
	// names.
	TypeStaff Type = "staff"
)

// Actor is a request or staff passport's actor claim: who the passport's uid is.
type Actor string

const (
	// ActorPerson is a person signed in with a delegated Entra token.
	ActorPerson Actor = "person"
	// ActorServiceAccount is an organisation's service account, signed in with an app-only Entra
	// token (client credentials). Its authority is its roles, as a person's is.
	ActorServiceAccount Actor = "service_account"
)

// Resource is the resource a job passport's job acts on, or one a run passport's deployment
// references.
type Resource struct {
	Type string
	ID   string
}

// Identity is the caller a verified token names.
type Identity struct {
	// Passport is true for a Cerberus passport and false for an Entra access token.
	Passport bool
	// Type is the passport type; empty for an Entra token.
	Type Type
	// UserID is the principal's Entra object id: uid in a passport, oid in an Entra token. A
	// service account's is its service principal's object id. Empty for a maintenance passport, and
	// for a job a workload started.
	UserID string
	// Actor is a request passport's actor: ActorPerson or ActorServiceAccount. A request passport
	// without the claim, issued before it existed, is a person's. A staff passport's is always
	// ActorPerson. Empty for other passport types and for an Entra token.
	Actor Actor
	// Organization is the organisation a request, job or run passport acts in. Always empty for a
	// maintenance or staff passport and for an Entra token, whose organisation comes from the request
	// (see Organization).
	Organization string
	// Name and Email are the person's display name and address, when the token carries them.
	Name  string
	Email string
	// Service is the mesh principal a passport was issued to (svc): the entry point of a request or
	// staff passport, the executor of a job passport, the workload of a maintenance passport, the
	// runner's SPIFFE id (runners.<env domain>/runner/<id>) of a run passport.
	Service string
	// Purpose is a maintenance passport's purpose.
	Purpose string
	// Job and JobKind are a job passport's Iris job id and kind; Resource is its resource, if any.
	Job      string
	JobKind  string
	Resource *Resource
	// Runner and Deployment are a run passport's runner id and deployment id (lower-case UUIDs), and
	// References the resources its deployment references: the only resources it may read. A run
	// passport with no references has an empty, non-nil References.
	Runner     string
	Deployment string
	References []Resource
	// AppOnly is a caller that is an application, not a person: an Entra token issued to an
	// application, or a request passport whose actor is a service account.
	AppOnly bool
}

// NamesPerson reports whether the token names a principal to check: its user id is a UUID. A
// maintenance passport names none, nor does an Entra app-only token unless its oid is a UUID. A
// service account's request passport names one, and must be checked as one; use AppOnly to tell it
// from a person.
func (i Identity) NamesPerson() bool {
	return uuidPattern.MatchString(i.UserID)
}

// ReferencesResource reports whether a run passport's deployment references the resource of type
// resourceType (schema, connection, transformer) with id. Always false for any other identity.
func (i Identity) ReferencesResource(resourceType, id string) bool {
	if i.Type != TypeRun || resourceType == "" || id == "" {
		return false
	}
	for _, r := range i.References {
		if r.Type == resourceType && r.ID == id {
			return true
		}
	}
	return false
}

// Config says which passports a service accepts.
type Config struct {
	// Issuer is Cerberus's passport issuer (iss), as the service's RequestAuthentication names it.
	// Empty: the service does not accept passports yet, and every passport is refused.
	Issuer string
	// Audience, when set, must be one of the passport's aud values. Cerberus issues every passport
	// for "wehub-platform".
	Audience string
	// CloudRunner accepts a run passport whose runner is the nil UUID: the WeHub Cloud runner, which
	// Cerberus mints for only with its own Cloud runner switch on. Off (the default), the nil runner
	// is refused. A service sets it from the same switch that reads the Cloud runner's certificate.
	CloudRunner bool
}

var (
	// ErrPassportsNotAccepted is a passport at a service whose Config has no Issuer.
	ErrPassportsNotAccepted = errors.New("passport: passports are not accepted here")
	// ErrUntrustedIssuer is a passport whose iss is not the configured issuer.
	ErrUntrustedIssuer = errors.New("passport: not issued by the configured issuer")
	// ErrWrongAudience is a passport whose aud does not include the configured audience.
	ErrWrongAudience = errors.New("passport: not issued for this audience")
	// ErrMalformed is a passport without the claims its type needs, or of an unknown type.
	ErrMalformed = errors.New("passport: malformed")
	// ErrOrganizationMismatch is a request whose organisation header names another organisation
	// than its passport.
	ErrOrganizationMismatch = errors.New("passport: the organisation header does not match the passport")
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Identity reads the caller from a verified token's claims. A token with a ptype claim, or with
// the configured issuer, is read as a passport and refused unless it is a well-formed passport from
// that issuer. Any other token is read as an Entra access token.
func (c Config) Identity(claims map[string]any) (Identity, error) {
	ptype := str(claims, "ptype")
	iss := str(claims, "iss")
	issuer := strings.TrimSpace(c.Issuer)
	if ptype == "" && (issuer == "" || iss != issuer) {
		return entra(claims), nil
	}
	switch {
	case issuer == "":
		return Identity{}, ErrPassportsNotAccepted
	case iss != issuer:
		return Identity{}, ErrUntrustedIssuer
	case c.Audience != "" && !hasAudience(claims["aud"], c.Audience):
		return Identity{}, ErrWrongAudience
	}
	return fromPassport(claims, Type(ptype), c.CloudRunner)
}

// Organization returns the organisation a request acts in. A request, job or run passport names it, and
// header, the organisation the client sent (X-Client-Id), may only repeat it. A maintenance or staff
// passport and an Entra token name none, so it is header. For a staff passport, Cerberus decides
// whether its person may act there: only the person's roles at the cluster scope count.
func Organization(id Identity, header string) (string, error) {
	header = strings.TrimSpace(header)
	if id.Organization == "" {
		return header, nil
	}
	if header != "" && !strings.EqualFold(header, id.Organization) {
		return "", ErrOrganizationMismatch
	}
	return id.Organization, nil
}

func fromPassport(claims map[string]any, t Type, cloudRunner bool) (Identity, error) {
	id := Identity{
		Passport:     true,
		Type:         t,
		UserID:       str(claims, "uid"),
		Organization: str(claims, "org"),
		Name:         str(claims, "name"),
		Email:        str(claims, "email"),
		Service:      str(claims, "svc"),
		Purpose:      str(claims, "purpose"),
		Job:          str(claims, "job"),
		JobKind:      str(claims, "kind"),
		Actor:        Actor(str(claims, "actor")),
	}
	if res, ok := claims["res"].(map[string]any); ok {
		id.Resource = &Resource{Type: str(res, "type"), ID: str(res, "id")}
	}
	if t == TypeRun {
		id.Runner = str(claims, "runner")
		id.Deployment = str(claims, "dep")
	}
	var missing []string
	need := func(ok bool, what string) {
		if !ok {
			missing = append(missing, what)
		}
	}
	switch t {
	case TypeRequest:
		need(uuidPattern.MatchString(id.UserID), "uid")
		need(uuidPattern.MatchString(id.Organization), "org")
		if id.Actor == "" {
			id.Actor = ActorPerson
		}
		need(id.Actor == ActorPerson || id.Actor == ActorServiceAccount, "actor person or service_account")
		id.AppOnly = id.Actor == ActorServiceAccount
	case TypeJob:
		need(id.UserID == "" || uuidPattern.MatchString(id.UserID), "uid")
		need(uuidPattern.MatchString(id.Organization), "org")
		need(id.Job != "", "job")
		need(id.JobKind != "", "kind")
	case TypeMaintenance:
		need(id.Service != "", "svc")
		need(id.Purpose != "", "purpose")
		need(id.UserID == "" && id.Organization == "", "no uid or org")
	case TypeRun:
		// The shape Cerberus issues (cerberus/internal/domain/passport.go): sub and dep the
		// deployment, svc the runner's SPIFFE id, runner, org, and refs, always present.
		need(id.Service != "", "svc")
		need(uuidPattern.MatchString(id.Organization), "org")
		need(uuidPattern.MatchString(id.Runner) && (id.Runner != nilUUID || cloudRunner), "runner")
		need(uuidPattern.MatchString(id.Deployment), "dep")
		need(str(claims, "sub") == id.Deployment, "sub equal to dep")
		need(id.UserID == "", "no uid")
		refs, ok := references(claims["refs"])
		need(ok, "refs")
		id.References = refs
	case TypeStaff:
		// The shape Cerberus issues at the admin gateway: the person, the gateway as svc, actor
		// person, and no organisation. Cerberus never issues one to a service account.
		need(uuidPattern.MatchString(id.UserID), "uid")
		need(id.Service != "", "svc")
		need(id.Organization == "", "no org")
		need(id.Actor == ActorPerson, "actor person")
	default:
		return Identity{}, fmt.Errorf("%w: unknown ptype %q", ErrMalformed, t)
	}
	// Only a request or staff passport says who its uid is. On any other type the claim means
	// something is wrong, so the passport is refused rather than read without it.
	need(t == TypeRequest || t == TypeStaff || id.Actor == "", "no actor")
	if len(missing) > 0 {
		return Identity{}, fmt.Errorf("%w: %s passport needs %s", ErrMalformed, t, strings.Join(missing, ", "))
	}
	return id, nil
}

const nilUUID = "00000000-0000-0000-0000-000000000000"

// references reads a run passport's refs: a list, possibly empty, of {type, id} objects with both
// set. Anything else, the claim missing included, is not ok.
func references(v any) ([]Resource, bool) {
	list, ok := v.([]any)
	if !ok {
		return nil, false
	}
	out := make([]Resource, 0, len(list))
	for _, e := range list {
		m, ok := e.(map[string]any)
		if !ok {
			return nil, false
		}
		r := Resource{Type: str(m, "type"), ID: str(m, "id")}
		if r.Type == "" || r.ID == "" {
			return nil, false
		}
		out = append(out, r)
	}
	return out, true
}

func entra(claims map[string]any) Identity {
	return Identity{
		UserID:  str(claims, "oid"),
		Name:    str(claims, "name"),
		Email:   entraEmail(claims),
		AppOnly: entraAppOnly(claims),
	}
}

// entraEmail returns the person's address. unique_name is a v1 Entra claim that holds the UPN,
// which is not always an address (a guest's is user_domain#EXT#@tenant.onmicrosoft.com), so it is
// the last resort after email and preferred_username. A value without "@" or a guest UPN is skipped.
func entraEmail(claims map[string]any) string {
	for _, key := range []string{"email", "preferred_username", "unique_name"} {
		if v := str(claims, key); strings.Contains(v, "@") && !strings.Contains(v, "#EXT#") {
			return v
		}
	}
	return ""
}

// entraAppOnly reports an Entra token issued to an application: idtyp says so, or, without idtyp,
// the token is its own subject (oid equals sub) and carries no delegated scope.
func entraAppOnly(claims map[string]any) bool {
	switch strings.ToLower(str(claims, "idtyp")) {
	case "app":
		return true
	case "user":
		return false
	}
	oid, sub := str(claims, "oid"), str(claims, "sub")
	if oid == "" || sub == "" || !strings.EqualFold(sub, oid) {
		return false
	}
	return str(claims, "scp") == ""
}

func str(claims map[string]any, key string) string {
	s, _ := claims[key].(string)
	return strings.TrimSpace(s)
}

// hasAudience reports whether aud, a string or a list as JSON decodes it, includes want.
func hasAudience(aud any, want string) bool {
	switch v := aud.(type) {
	case string:
		return v == want
	case []any:
		for _, a := range v {
			if s, ok := a.(string); ok && s == want {
				return true
			}
		}
	case []string:
		for _, s := range v {
			if s == want {
				return true
			}
		}
	}
	return false
}
