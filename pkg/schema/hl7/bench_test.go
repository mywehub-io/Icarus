package hl7

import (
	"fmt"
	"strings"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/schema/contracts"
)

const benchFields = `
	{"name":"MSH","usage":"R","rpt":"1","fields":[{"position":"MSH.1","length":1,"dataType":"ST","usage":"R"},{"position":"MSH.2","length":4,"dataType":"ST","usage":"R"},
		{"position":"MSH.3","length":180,"dataType":"HD","usage":"O"},{"position":"MSH.7","length":26,"dataType":"TS","usage":"R"},{"position":"MSH.9","length":15,"dataType":"MSG","usage":"R"},
		{"position":"MSH.10","length":20,"dataType":"ST","usage":"R"},{"position":"MSH.11","length":3,"dataType":"PT","usage":"R"},{"position":"MSH.12","length":60,"dataType":"VID","usage":"R"}]},
	{"name":"PID","usage":"R","rpt":"1","fields":[{"position":"PID.1","length":4,"dataType":"SI","usage":"O"},{"position":"PID.3","length":250,"dataType":"CX","usage":"R","rpt":"*"},
		{"position":"PID.5","length":250,"dataType":"XPN","usage":"R","rpt":"*"},{"position":"PID.7","length":26,"dataType":"TS","usage":"O"},{"position":"PID.8","length":1,"dataType":"IS","usage":"O"},
		{"position":"PID.11","length":250,"dataType":"XAD","usage":"O","rpt":"*"}]},
	{"name":"ORDER","usage":"R","rpt":"*","isGroup":true,"segments":[
		{"name":"OBR","usage":"R","rpt":"1","fields":[{"position":"OBR.1","length":4,"dataType":"SI","usage":"O"},{"position":"OBR.2","length":22,"dataType":"EI","usage":"O"},
			{"position":"OBR.3","length":22,"dataType":"EI","usage":"O"},{"position":"OBR.4","length":250,"dataType":"CE","usage":"R"},{"position":"OBR.7","length":26,"dataType":"TS","usage":"O"}]},
		{"name":"OBSERVATION","usage":"O","rpt":"*","isGroup":true,"segments":[
			{"name":"OBX","usage":"R","rpt":"1","fields":[{"position":"OBX.1","length":4,"dataType":"SI","usage":"O"},{"position":"OBX.2","length":2,"dataType":"ID","usage":"O"},
				{"position":"OBX.3","length":250,"dataType":"CE","usage":"R"},{"position":"OBX.5","length":65536,"dataType":"VARIES","usage":"O","rpt":"*"},{"position":"OBX.6","length":250,"dataType":"CE","usage":"O"},
				{"position":"OBX.11","length":1,"dataType":"ID","usage":"R"},{"position":"OBX.14","length":26,"dataType":"TS","usage":"O"}]},
			{"name":"NTE","usage":"O","rpt":"*"}]}]}`

const benchRules = `[{"id":"r1","name":"value","when":"msg('OBX-2') == 'NM'","assert":"validateAs('OBX-5', msg('OBX-2'))","errorPath":"OBX-5"},
	{"id":"r2","name":"identifier","require":"PID-3.1"},{"id":"r3","name":"units","when":"msg('OBX-2') == 'NM'","assert":"valued('OBX-6')","severity":"WARNING"},
	{"id":"r4","name":"control id","assert":"matchesPattern('MSH-10', '^MSG[0-9]+$')"}]`

func benchORU(results int) []byte {
	var b strings.Builder
	b.WriteString("MSH|^~\\&|LAB|FAC|DST|DFAC|20260101120000||ORU^R01|MSG00002|P|2.4\r" +
		"PID|1||TEST0001^^^HOSP^MR~TEST0002^^^OTHER^PI||TESTER^EXAMPLE^A||19700101|F|||1 EXAMPLE STREET^^EXAMPLETOWN^^ZZ99 9ZZ\r" +
		"OBR|1|ORD1^EXAMPLE|FIL1|FBC^FULL BLOOD COUNT^L|||20260101110000\r")
	for i := 1; i <= results; i++ {
		fmt.Fprintf(&b, "OBX|%d|NM|C%d^COMPONENT %d^L||%d.5|g/L^GRAMS^UCUM|1.0-20.0|N|||F|||20260101113000\r", i, i, i, i)
	}
	return []byte(b.String())
}

func BenchmarkParseMessage(b *testing.B) {
	raw := benchORU(10)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := ParseMessage(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcess(b *testing.B) {
	for _, bc := range []struct{ name, def string }{
		{"structure", `{"messageType":"ORU_R01","version":"2.4","segments":[` + benchFields + `]}`},
		{"rules", `{"messageType":"ORU_R01","version":"2.4","segments":[` + benchFields + `],"rules":` + benchRules + `}`},
	} {
		p := NewHL7SchemaProcessor()
		compiled, err := p.ParseSchema([]byte(bc.def))
		if err != nil {
			b.Fatal(err)
		}
		raw := benchORU(10)
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				res, err := p.Process(raw, compiled, contracts.ProcessOptions{CollectAllErrors: true})
				if err != nil || !res.Valid || len(res.Warnings) > 0 {
					b.Fatal(res.Errors, res.Warnings, err)
				}
			}
		})
	}
}
