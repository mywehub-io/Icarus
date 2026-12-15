package passport

import (
	"encoding/json"
	"errors"
	"testing"
)

const (
	issuer = "https://cerberus-uat.olympus-uat.svc.cluster.local"
	oid    = "22222222-2222-2222-2222-222222222222"
	org    = "0f8fad5b-d9cb-469f-a165-70867728950e"
	other  = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
)

var cfg = Config{Issuer: issuer, Audience: "wehub-platform"}

// claims decodes JSON as a JWT library does, so numbers and lists arrive as they would in a service.
func claims(t *testing.T, js string) map[string]any {
	t.Helper()
	m := map[string]any{}
	if err := json.Unmarshal([]byte(js), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

const requestPassport = `{"iss":"` + issuer + `","aud":["wehub-platform"],"sub":"` + oid + `","uid":"` + oid +
	`","org":"` + org + `","ptype":"request","svc":"cluster.local/ns/aks-istio-ingress/sa/gw",` +
	`"name":"Ada Lovelace","email":"ada@example.test","exp":1764500000,"jti":"j1"}`

func TestRequestPassport(t *testing.T) {
	id, err := cfg.Identity(claims(t, requestPassport))
	if err != nil {
		t.Fatal(err)
	}
	if !id.Passport || id.Type != TypeRequest || id.UserID != oid || id.Organization != org ||
		id.Name != "Ada Lovelace" || id.Email != "ada@example.test" || id.AppOnly || !id.NamesPerson() {
		t.Errorf("identity %+v", id)
	}
}

// The trap: a passport has no oid. Read as an Entra token it would name no person, and services
// that skip the permission check for a workload acting as itself would skip it. So a passport is
// never read as an Entra token, whatever the configuration.
func TestAPassportIsNeverReadAsEntra(t *testing.T) {
	for name, c := range map[string]Config{
		"not accepted here": {},
		"another issuer":    {Issuer: "https://cerberus-prod.olympus.svc.cluster.local"},
	} {
		id, err := c.Identity(claims(t, requestPassport))
		if err == nil {
			t.Errorf("%s: read as %+v", name, id)
		}
	}
	if _, err := (Config{}).Identity(claims(t, requestPassport)); !errors.Is(err, ErrPassportsNotAccepted) {
		t.Errorf("not accepted: %v", err)
	}
	if _, err := (Config{Issuer: "https://elsewhere"}).Identity(claims(t, requestPassport)); !errors.Is(err, ErrUntrustedIssuer) {
		t.Errorf("issuer: %v", err)
	}
	// A token from the passport issuer without ptype is not an Entra token either.
	if _, err := cfg.Identity(claims(t, `{"iss":"`+issuer+`","aud":"wehub-platform","oid":"`+oid+`"}`)); !errors.Is(err, ErrMalformed) {
		t.Errorf("issuer without ptype: %v", err)
	}
}

func TestPassportRefusals(t *testing.T) {
	cases := map[string]string{
		"wrong audience":         `{"iss":"` + issuer + `","aud":["other"],"ptype":"request","uid":"` + oid + `","org":"` + org + `"}`,
		"audience as string":     `{"iss":"` + issuer + `","aud":"other","ptype":"request","uid":"` + oid + `","org":"` + org + `"}`,
		"request without uid":    `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"request","org":"` + org + `"}`,
		"request uid not uuid":   `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"request","uid":"JOB-1","org":"` + org + `"}`,
		"request without org":    `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"request","uid":"` + oid + `"}`,
		"job without job id":     `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"job","kind":"k","org":"` + org + `"}`,
		"job without kind":       `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"job","job":"JOB-1","org":"` + org + `"}`,
		"maintenance with org":   `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"maintenance","svc":"s","purpose":"p","org":"` + org + `"}`,
		"maintenance no purpose": `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"maintenance","svc":"s"}`,
		"unknown type":           `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"batch","org":"` + org + `"}`,
		"run without its claims": `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"run","org":"` + org + `"}`,
	}
	for name, js := range cases {
		id, err := cfg.Identity(claims(t, js))
		if err == nil {
			t.Errorf("%s: accepted %+v", name, id)
		}
	}
}

func TestJobAndMaintenancePassports(t *testing.T) {
	job, err := cfg.Identity(claims(t, `{"iss":"`+issuer+`","aud":["wehub-platform"],"ptype":"job","sub":"JOB-1",`+
		`"uid":"`+oid+`","org":"`+org+`","job":"JOB-1","kind":"apollo.project.push","svc":"apollo",`+
		`"res":{"type":"project","id":"p-1"}}`))
	if err != nil {
		t.Fatal(err)
	}
	// sub is the job id: the person is uid, never sub.
	if job.UserID != oid || job.Job != "JOB-1" || job.JobKind != "apollo.project.push" ||
		job.Resource == nil || job.Resource.ID != "p-1" || !job.NamesPerson() {
		t.Errorf("job %+v", job)
	}
	// A job a workload started names no person.
	system, err := cfg.Identity(claims(t, `{"iss":"`+issuer+`","aud":["wehub-platform"],"ptype":"job","org":"`+org+`","job":"JOB-2","kind":"k"}`))
	if err != nil || system.NamesPerson() {
		t.Errorf("system job %+v %v", system, err)
	}

	m, err := cfg.Identity(claims(t, `{"iss":"`+issuer+`","aud":["wehub-platform"],"ptype":"maintenance",`+
		`"sub":"cluster.local/ns/o/sa/hermes","svc":"cluster.local/ns/o/sa/hermes","purpose":"purge-expired-runs"}`))
	if err != nil {
		t.Fatal(err)
	}
	if m.Type != TypeMaintenance || m.NamesPerson() || m.Organization != "" || m.Purpose != "purge-expired-runs" {
		t.Errorf("maintenance %+v", m)
	}
}

// Entra tokens read exactly as the services read them before this package.
func TestEntraToken(t *testing.T) {
	id, err := cfg.Identity(claims(t, `{"iss":"https://t.ciamlogin.com/t/v2.0","oid":"`+oid+`","sub":"s","scp":"Records.Read.All",`+
		`"name":"Ada","preferred_username":"ada@example.test","unique_name":"x#EXT#@t.onmicrosoft.com"}`))
	if err != nil {
		t.Fatal(err)
	}
	if id.Passport || id.Type != "" || id.UserID != oid || id.Organization != "" || id.Name != "Ada" ||
		id.Email != "ada@example.test" || id.AppOnly || !id.NamesPerson() {
		t.Errorf("entra %+v", id)
	}
	// Passports off: Entra still reads.
	if _, err := (Config{}).Identity(claims(t, `{"oid":"`+oid+`"}`)); err != nil {
		t.Errorf("entra with passports off: %v", err)
	}
	for js, want := range map[string]bool{
		`{"idtyp":"app","oid":"a"}`:                      true,
		`{"idtyp":"user","oid":"a","sub":"a"}`:           false,
		`{"oid":"a","sub":"A"}`:                          true,
		`{"oid":"a","sub":"a","scp":"x"}`:                false,
		`{"oid":"a","sub":"b"}`:                          false,
		`{"email":"x#EXT#@t","unique_name":"u@example"}`: false,
	} {
		if id, _ := cfg.Identity(claims(t, js)); id.AppOnly != want {
			t.Errorf("%s: app only %v", js, id.AppOnly)
		}
	}
	if id, _ := cfg.Identity(claims(t, `{"email":"x#EXT#@t","unique_name":"u@example"}`)); id.Email != "u@example" {
		t.Errorf("guest UPN skipped: %q", id.Email)
	}
}

func TestOrganization(t *testing.T) {
	req, _ := cfg.Identity(claims(t, requestPassport))
	for header, want := range map[string]string{"": org, org: org, " " + org + " ": org} {
		if got, err := Organization(req, header); err != nil || got != want {
			t.Errorf("%q: %q %v", header, got, err)
		}
	}
	if _, err := Organization(req, other); !errors.Is(err, ErrOrganizationMismatch) {
		t.Errorf("mismatch: %v", err)
	}
	entra, _ := cfg.Identity(claims(t, `{"oid":"`+oid+`"}`))
	if got, _ := Organization(entra, other); got != other {
		t.Errorf("entra takes the header: %q", got)
	}
}

// A service account's request passport names its principal, as a person's does, and says it is not
// a person. A passport issued before the actor claim existed is a person's.
func TestRequestPassportActor(t *testing.T) {
	sa, err := cfg.Identity(claims(t, `{"iss":"`+issuer+`","aud":"wehub-platform","ptype":"request",`+
		`"uid":"`+oid+`","org":"`+org+`","actor":"service_account"}`))
	if err != nil {
		t.Fatal(err)
	}
	if sa.Actor != ActorServiceAccount || !sa.AppOnly || !sa.NamesPerson() || sa.UserID != oid {
		t.Errorf("service account %+v", sa)
	}
	for name, js := range map[string]string{
		"person": `"actor":"person",`,
		"before": ``,
	} {
		id, err := cfg.Identity(claims(t, `{"iss":"`+issuer+`","aud":"wehub-platform","ptype":"request",`+js+
			`"uid":"`+oid+`","org":"`+org+`"}`))
		if err != nil || id.Actor != ActorPerson || id.AppOnly {
			t.Errorf("%s: %+v %v", name, id, err)
		}
	}
	// Fail closed: an actor this package does not know, or one on another type, is refused.
	for name, js := range map[string]string{
		"unknown actor":  `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"request","uid":"` + oid + `","org":"` + org + `","actor":"robot"}`,
		"actor on a job": `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"job","job":"J","kind":"k","org":"` + org + `","actor":"person"}`,
		"on maintenance": `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"maintenance","svc":"s","purpose":"p","actor":"service_account"}`,
	} {
		if id, err := cfg.Identity(claims(t, js)); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %+v %v", name, id, err)
		}
	}
}

const (
	runner     = "7b3e1f2a-0c4d-4e5f-8a6b-7c8d9e0f1a2b"
	deployment = "8a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
)

// runPassport is the shape Cerberus issues at the internal gateway (cerberus/internal/domain
// PassportClaims): sub and dep the deployment, svc the runner's SPIFFE id, runner, org and refs.
func runPassport(edit func(m map[string]any)) map[string]any {
	m := map[string]any{
		"iss": issuer, "aud": []any{"wehub-platform"}, "sub": deployment, "iat": 1764499400.0, "nbf": 1764499400.0,
		"exp": 1764500000.0, "jti": "j-run", "ptype": "run", "svc": "runners.uat.mywehub.io/runner/" + runner,
		"org": org, "runner": runner, "dep": deployment,
		"refs": []any{
			map[string]any{"type": "connection", "id": "conn-1"},
			map[string]any{"type": "schema", "id": "schema-1"},
		},
	}
	if edit != nil {
		edit(m)
	}
	return m
}

func TestRunPassport(t *testing.T) {
	// Decoded from JSON, as a JWT library hands the claims over.
	js, err := json.Marshal(runPassport(nil))
	if err != nil {
		t.Fatal(err)
	}
	id, err := cfg.Identity(claims(t, string(js)))
	if err != nil {
		t.Fatal(err)
	}
	if !id.Passport || id.Type != TypeRun || id.Organization != org || id.Runner != runner ||
		id.Deployment != deployment || id.UserID != "" || id.NamesPerson() || id.AppOnly ||
		id.Service != "runners.uat.mywehub.io/runner/"+runner || len(id.References) != 2 {
		t.Errorf("run %+v", id)
	}
	if !id.ReferencesResource("schema", "schema-1") || !id.ReferencesResource("connection", "conn-1") ||
		id.ReferencesResource("schema", "conn-1") || id.ReferencesResource("transformer", "") {
		t.Errorf("references %+v", id.References)
	}
	// The organisation is the passport's; a header may only repeat it.
	if got, err := Organization(id, ""); err != nil || got != org {
		t.Errorf("organisation %q %v", got, err)
	}
	if _, err := Organization(id, other); !errors.Is(err, ErrOrganizationMismatch) {
		t.Errorf("another organisation's header: %v", err)
	}

	// A deployment that references nothing still carries refs, as an empty list.
	empty, err := cfg.Identity(runPassport(func(m map[string]any) { m["refs"] = []any{} }))
	if err != nil || empty.References == nil || len(empty.References) != 0 || empty.ReferencesResource("schema", "schema-1") {
		t.Errorf("no references: %+v %v", empty, err)
	}

	// Only a run passport references anything.
	if (Identity{Type: TypeJob, References: []Resource{{"schema", "schema-1"}}}).ReferencesResource("schema", "schema-1") {
		t.Error("a job identity referenced a resource")
	}
}

func TestRunPassportRefusals(t *testing.T) {
	for name, edit := range map[string]func(map[string]any){
		"no runner":            func(m map[string]any) { delete(m, "runner") },
		"runner not a uuid":    func(m map[string]any) { m["runner"] = "r-1" },
		"the nil runner":       func(m map[string]any) { m["runner"] = nilUUID },
		"no deployment":        func(m map[string]any) { delete(m, "dep") },
		"deployment not uuid":  func(m map[string]any) { m["dep"] = "d-1" },
		"sub not the dep":      func(m map[string]any) { m["sub"] = runner },
		"no refs":              func(m map[string]any) { delete(m, "refs") },
		"refs not a list":      func(m map[string]any) { m["refs"] = "schema-1" },
		"ref without an id":    func(m map[string]any) { m["refs"] = []any{map[string]any{"type": "schema"}} },
		"ref not an object":    func(m map[string]any) { m["refs"] = []any{"schema-1"} },
		"no org":               func(m map[string]any) { delete(m, "org") },
		"org not a uuid":       func(m map[string]any) { m["org"] = "acme" },
		"no svc":               func(m map[string]any) { delete(m, "svc") },
		"names a person":       func(m map[string]any) { m["uid"] = oid },
		"carries an actor":     func(m map[string]any) { m["actor"] = "person" },
		"from another issuer":  func(m map[string]any) { m["iss"] = "https://elsewhere" },
		"for another audience": func(m map[string]any) { m["aud"] = []any{"other"} },
	} {
		if id, err := cfg.Identity(runPassport(edit)); err == nil {
			t.Errorf("%s: accepted %+v", name, id)
		}
	}
	// Refused as malformed, never read as an Entra token.
	if _, err := cfg.Identity(runPassport(func(m map[string]any) { delete(m, "refs") })); !errors.Is(err, ErrMalformed) {
		t.Errorf("no refs: %v", err)
	}
}

func TestRunPassportCloudRunner(t *testing.T) {
	nilRunner := func(m map[string]any) { m["runner"] = nilUUID }
	cloud := cfg
	cloud.CloudRunner = true
	id, err := cloud.Identity(runPassport(nilRunner))
	if err != nil {
		t.Fatalf("CloudRunner on: %v", err)
	}
	if id.Type != TypeRun || id.Runner != nilUUID {
		t.Errorf("CloudRunner on: %+v", id)
	}
	// Every other rule still holds.
	if _, err := cloud.Identity(runPassport(func(m map[string]any) { nilRunner(m); delete(m, "refs") })); !errors.Is(err, ErrMalformed) {
		t.Errorf("CloudRunner on, no refs: %v", err)
	}
	if _, err := cfg.Identity(runPassport(nilRunner)); !errors.Is(err, ErrMalformed) {
		t.Errorf("CloudRunner off: %v", err)
	}
}

const staffPassport = `{"iss":"` + issuer + `","aud":["wehub-platform"],"sub":"` + oid + `","uid":"` + oid +
	`","ptype":"staff","actor":"person","svc":"cluster.local/ns/olympus-uat/sa/admin-ingressgateway",` +
	`"name":"Ada Lovelace","email":"ada@example.test","exp":1764500000,"jti":"j-staff"}`

// A staff passport names a person and no organisation. Organization takes the header, and Cerberus
// decides whether the person's cluster-scope roles allow it there.
func TestStaffPassport(t *testing.T) {
	id, err := cfg.Identity(claims(t, staffPassport))
	if err != nil {
		t.Fatal(err)
	}
	if !id.Passport || id.Type != TypeStaff || id.UserID != oid || id.Organization != "" ||
		id.Actor != ActorPerson || id.AppOnly || !id.NamesPerson() ||
		id.Service != "cluster.local/ns/olympus-uat/sa/admin-ingressgateway" || id.Email != "ada@example.test" {
		t.Fatalf("%+v", id)
	}
	for _, header := range []string{org, other} {
		if got, err := Organization(id, header); err != nil || got != header {
			t.Errorf("staff passport takes the header %q: %q %v", header, got, err)
		}
	}
	if got, err := Organization(id, ""); err != nil || got != "" {
		t.Errorf("no header: %q %v", got, err)
	}
}

func TestStaffPassportRefusals(t *testing.T) {
	base := `"iss":"` + issuer + `","aud":"wehub-platform","ptype":"staff","svc":"gw"`
	for name, js := range map[string]string{
		"with org":        `{` + base + `,"uid":"` + oid + `","actor":"person","org":"` + org + `"}`,
		"without uid":     `{` + base + `,"actor":"person"}`,
		"uid not uuid":    `{` + base + `,"uid":"JOB-1","actor":"person"}`,
		"without actor":   `{` + base + `,"uid":"` + oid + `"}`,
		"service account": `{` + base + `,"uid":"` + oid + `","actor":"service_account"}`,
		"without svc":     `{"iss":"` + issuer + `","aud":"wehub-platform","ptype":"staff","uid":"` + oid + `","actor":"person"}`,
	} {
		if _, err := cfg.Identity(claims(t, js)); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := (Config{}).Identity(claims(t, staffPassport)); !errors.Is(err, ErrPassportsNotAccepted) {
		t.Errorf("no issuer configured: %v", err)
	}
}
