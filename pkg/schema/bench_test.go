package schema

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/schema/csv"
)

const benchCSV = `{"columnHeaders":{"id":{"type":"STRING","required":true},"name":{"type":"STRING","validation":{"maxLength":50}},
	"code":{"type":"STRING","validation":{"pattern":"^[A-Z]{2}[0-9]+$"}},"start":{"type":"DATE","validation":{"format":"date"}},"fte":{"type":"NUMBER","default":1}}}`

func benchRows(n int) []map[string]interface{} {
	rows := make([]map[string]interface{}, n)
	for i := range rows {
		rows[i] = map[string]interface{}{"id": fmt.Sprint(i), "name": "Example Person", "code": fmt.Sprintf("AB%d", i), "start": "2026-01-02", "fte": 0.8}
	}
	return rows
}

// BenchmarkCSVBatch is the pass Elysium's CSV Producer makes over each batch of rows.
func BenchmarkCSVBatch(b *testing.B) {
	columns, err := NewCSVParser().ParseCSV([]byte(benchCSV))
	if err != nil {
		b.Fatal(err)
	}
	for _, n := range []int{5, 1000} {
		rows := benchRows(n)
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				out, err := csv.StructureCSVRows(rows, columns)
				if err != nil {
					b.Fatal(err)
				}
				if out, err = csv.ApplyCSVDefaults(out, columns); err != nil {
					b.Fatal(err)
				}
				if res := csv.ValidateCSVRowsWithOptions(out, columns, false); !res.Valid {
					b.Fatal(res.Errors)
				}
			}
		})
	}
}

func BenchmarkEngineCSV(b *testing.B) {
	in, err := json.Marshal(benchRows(100))
	if err != nil {
		b.Fatal(err)
	}
	e := NewEngine()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := e.ProcessCSVWithSchema(in, []byte(benchCSV), ProcessOptions{ApplyDefaults: true, StructureData: true})
		if err != nil || !res.Valid {
			b.Fatal(res, err)
		}
	}
}

func BenchmarkEngineJSON(b *testing.B) {
	def := []byte(`{"type":"OBJECT","properties":{"id":{"type":"NUMBER","required":true},"name":{"type":"STRING"},"status":{"type":"STRING","default":"new"}}}`)
	e := NewEngine()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := e.ProcessWithSchema([]byte(`{"id":1,"name":"Example","extra":true}`), def, ProcessOptions{ApplyDefaults: true, StructureData: true})
		if err != nil || !res.Valid {
			b.Fatal(res, err)
		}
	}
}
