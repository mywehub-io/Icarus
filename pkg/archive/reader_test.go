package archive

import (
	"bytes"
	"encoding/json"
	"testing"
)

// Flat reads numbers exactly: each value, marshalled again, is byte for byte what the writer
// stored. Before jsonnum, 9007199254740993 came back as 9007199254740992 and 7.50 as 7.5.
func TestFlatReadsNumbersExactly(t *testing.T) {
	values := map[string]string{
		"n-/big":     `9007199254740993`,
		"n-/neg":     `-9007199254740993`,
		"n-/int":     `42`,
		"n-/minus":   `-1`,
		"n-/half":    `0.5`,
		"n-/quarter": `1.25`,
		"n-/price":   `7.50`,
		"n-/e21":     `1e+21`,
		"n-/long21":  `1000000000000000000000`,
		"n-/tiny":    `0.1000000000000000055511`,
		"n-/list":    `[1,9007199254740993,7.50,0.5]`,
		"n-/obj":     `{"a":7.50,"b":{"c":[9007199254740993]}}`,
	}
	var doc bytes.Buffer
	doc.WriteByte('{')
	first := true
	for k, v := range values {
		if !first {
			doc.WriteByte(',')
		}
		first = false
		kb, _ := json.Marshal(k)
		doc.Write(kb)
		doc.WriteByte(':')
		doc.WriteString(v)
	}
	doc.WriteByte('}')

	raw, _, err := BuildFlat(doc.Bytes())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	r, err := NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	flat, err := r.FlatAll()
	if err != nil {
		t.Fatalf("FlatAll: %v", err)
	}
	if len(flat) != len(values) {
		t.Fatalf("read %d keys, wrote %d", len(flat), len(values))
	}
	for k, want := range values {
		stored, err := r.Get(k)
		if err != nil {
			t.Fatalf("Get %s: %v", k, err)
		}
		if string(stored) != want {
			t.Fatalf("%s: the writer stored %s, not %s; the test's premise is wrong", k, stored, want)
		}
		got, err := json.Marshal(flat[k])
		if err != nil {
			t.Fatalf("marshal %s: %v", k, err)
		}
		if string(got) != want {
			t.Fatalf("%s: read back as %s, written as %s", k, got, want)
		}
	}

	// The type rule, not only the bytes: exact numbers keep today's float64.
	if _, ok := flat["n-/int"].(float64); !ok {
		t.Fatalf("42 decoded as %T, want float64", flat["n-/int"])
	}
	if n, ok := flat["n-/big"].(json.Number); !ok || n != "9007199254740993" {
		t.Fatalf("9007199254740993 decoded as %T %v, want json.Number", flat["n-/big"], flat["n-/big"])
	}
}

func TestFlatRefusesAnEntryOutOfFloatRange(t *testing.T) {
	raw, _, err := BuildFlat([]byte(`{"n-/huge":1e400}`))
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	r, err := NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	// json.Unmarshal refused it before, with this wording; the refusal is unchanged.
	if _, err := r.Flat([]string{"n-/huge"}); err == nil {
		t.Fatal("an entry json.Unmarshal refuses was accepted")
	}
}
