package primitive

import (
	"regexp"
	"testing"
)

var formats = []struct {
	name  string
	check func(string) bool
	re    *regexp.Regexp
}{
	{"DT", isDT, regexp.MustCompile(`^\d{4}(\d{2}(\d{2})?)?$`)},
	{"TM", isTM, regexp.MustCompile(`^\d{2}(\d{2}(\d{2}(\.\d{1,4})?)?)?([+-]\d{4})?$`)},
	{"DTM", isDTM, regexp.MustCompile(`^\d{4}(\d{2}(\d{2}(\d{2}(\d{2}(\d{2}(\.\d{1,4})?)?)?)?)?)?([+-]\d{4})?$`)},
	{"NM", isNM, regexp.MustCompile(`^[-+]?\d*\.?\d+$`)},
	{"SI", isSI, regexp.MustCompile(`^\d+$`)},
}

func checkFormats(t *testing.T, s string) {
	t.Helper()
	for _, f := range formats {
		if got, want := f.check(s), f.re.MatchString(s); got != want {
			t.Fatalf("%s of %q: got %v, want %v", f.name, s, got, want)
		}
	}
}

// Every string of up to 6 of the characters that matter, alone and after a long run of digits.
func TestFormatsMatchTheirExpressions(t *testing.T) {
	const alphabet = "0.+x-"
	prefixes := []string{"", "00", "0000", "000000000000", "0000000000000", "00000000000000", "00000000000000.0"}
	var walk func(s string, left int)
	walk = func(s string, left int) {
		for _, p := range prefixes {
			checkFormats(t, p+s)
		}
		if left == 0 {
			return
		}
		for _, c := range alphabet {
			walk(s+string(c), left-1)
		}
	}
	walk("", 6)
	for _, s := range []string{"20260102\n", "٢٠٢٦", "2026\x00", "12.5e3", "20260102030405.1234+0100", "20260102030405.12345", "1/2", "1:0"} {
		checkFormats(t, s)
	}
}

func FuzzFormats(f *testing.F) {
	for _, s := range []string{"20260102030405.1234+0100", "-.5", "120000-0500", "2026"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) { checkFormats(t, s) })
}
