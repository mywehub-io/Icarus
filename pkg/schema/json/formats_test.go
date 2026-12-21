package json

import (
	"math/rand"
	"regexp"
	"testing"
)

// formatRes are the expressions the hand-written checks stand for.
var formatRes = []struct {
	name  string
	check func(string) bool
	re    *regexp.Regexp
}{
	{"email", validateEmail, regexp.MustCompile(`^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$`)},
	{"uuid", validateUUID, regexp.MustCompile(`^(?i:[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})$`)},
	{"date", validateDate, regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)},
	{"datetime", validateDateTime, regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$`)},
}

func checkFormats(t *testing.T, s string) (matches int) {
	t.Helper()
	for _, f := range formatRes {
		want := f.re.MatchString(s)
		if got := f.check(s); got != want {
			t.Fatalf("%s of %q: got %v, want %v", f.name, s, got, want)
		}
		if want {
			matches++
		}
	}
	return matches
}

var formatSeeds = []string{
	"", "a@b.co", "a.b%+-_c@x-y.example.org", "a@b.c", "@b.co", "a@.co", "a@b..co", "a@b.c0", "a@b@c.co", "a@b.co\n", "a@-.zz", "é@b.co",
	"550e8400-e29b-41d4-a716-446655440000", "550E8400-E29B-51D4-B716-44665544000F", "550e8400-e29b-61d4-a716-446655440000", "550e8400-e29b-41d4-c716-446655440000",
	"2026-01-02", "2026-1-02", "2026-01-02\n", "٢026-01-02", "2026-01-02T03:04:05Z", "2026-01-02T03:04:05+01:00", "2026-01-02T03:04:05-01:00", "2026-01-02T03:04:05z",
	"2026-01-02T03:04:05", "2026-01-02T03:04:05.1Z", "2026-01-02T03:04:05+0100",
}

// One change at a time to a valid value reaches every branch.
func TestFormatsMatchTheirExpressions(t *testing.T) {
	const alphabet = "09afgzAFGZ158bB@.-+%_T:Z \n\x00é\u212a"
	r := rand.New(rand.NewSource(1))
	matches := 0
	for _, seed := range formatSeeds {
		matches += checkFormats(t, seed)
		for i := 0; i < 3000; i++ {
			b := []byte(seed)
			for n := r.Intn(3); n >= 0; n-- {
				at := r.Intn(len(b) + 1)
				c := alphabet[r.Intn(len(alphabet))]
				switch {
				case at == len(b) || r.Intn(4) == 0:
					b = append(b[:at], append([]byte{c}, b[at:]...)...)
				case r.Intn(4) == 0:
					b = append(b[:at], b[at+1:]...)
				default:
					b[at] = c
				}
			}
			matches += checkFormats(t, string(b))
		}
	}
	if matches < 1000 {
		t.Errorf("only %d values matched: the check proves little", matches)
	}
}

func FuzzFormats(f *testing.F) {
	for _, s := range formatSeeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) { checkFormats(t, s) })
}

func TestLocationString(t *testing.T) {
	var at location
	at.start("root")
	want := "root"
	check := func() {
		t.Helper()
		if got := at.String(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	check()
	at.field("rows")
	at.item(12)
	at.field("")
	want = "root.rows[12]."
	check()
	for i := 0; i < 20; i++ { // past the first backing array
		at.field("long name")
		want += ".long name"
	}
	check()
	for i := 0; i < 21; i++ {
		at.up()
	}
	want = "root.rows[12]"
	check()
}
