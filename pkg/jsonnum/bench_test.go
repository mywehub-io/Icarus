package jsonnum

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func benchDocs() map[string][]byte {
	row := `{"id":%d,"name":"Person %d","dept":"Dept 1","fte":0.8,"rate":7.50,"start":"2026-01-01","note":null,"active":true}`
	rows := make([]string, 200)
	for i := range rows {
		rows[i] = fmt.Sprintf(row, i, i)
	}
	return map[string][]byte{
		"scalar": []byte(`"EXAMPLE"`),
		"row":    []byte(rows[7]),
		"rows":   []byte("[" + strings.Join(rows, ",") + "]"),
		"text":   []byte(`{"message":"` + strings.Repeat(`PID|1||TEST0001^^^HOSP^MR||TESTER^EXAMPLE\r`, 20) + `"}`),
	}
}

func BenchmarkUnmarshal(b *testing.B) {
	for name, doc := range benchDocs() {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var v interface{}
				if err := Unmarshal(doc, &v); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkNormalise(b *testing.B) {
	dec := json.NewDecoder(strings.NewReader(string(benchDocs()["rows"])))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		v = Normalise(v)
	}
}

// BenchmarkMarshal compares Marshal with the encoding/json call it stands in for.
func BenchmarkMarshal(b *testing.B) {
	item := map[string]interface{}{"id": json.Number("12345"), "name": "Example Person", "note": "a <b> & \"c\"\n", "active": true, "score": 7.25, "tags": []interface{}{"x", "y", nil}}
	rows := make([]interface{}, 200)
	for i := range rows {
		rows[i] = item
	}
	for _, v := range []struct {
		name string
		v    interface{}
	}{{"row", item}, {"rows", rows}} {
		for _, m := range []struct {
			name    string
			marshal func(interface{}) ([]byte, error)
		}{{"std", json.Marshal}, {"jsonnum", Marshal}} {
			b.Run(v.name+"/"+m.name, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if _, err := m.marshal(v.v); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
