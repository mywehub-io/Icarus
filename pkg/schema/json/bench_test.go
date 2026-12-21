package json

import (
	"bytes"
	stdjson "encoding/json"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/jsonnum"
	"github.com/wehubfusion/Icarus/pkg/schema/contracts"
)

const benchSchema = `{"type":"OBJECT","properties":{
	"id":{"type":"NUMBER","required":true,"validation":{"minimum":0}},
	"name":{"type":"STRING","required":true,"validation":{"minLength":1,"maxLength":200}},
	"code":{"type":"STRING","validation":{"pattern":"^[A-Z]{2}[0-9]{3}$"}},
	"email":{"type":"STRING","validation":{"format":"email"}},
	"start":{"type":"DATE","validation":{"format":"date","minDate":"2000-01-01"}},
	"updated":{"type":"DATETIME","validation":{"format":"datetime"}},
	"ref":{"type":"UUID"},
	"status":{"type":"STRING","default":"new","validation":{"enum":["new","open","closed"]}},
	"address":{"type":"OBJECT","properties":{"line1":{"type":"STRING"},"city":{"type":"STRING","required":true},"postcode":{"type":"STRING"}}},
	"tags":{"type":"ARRAY","items":{"type":"STRING"},"validation":{"maxItems":10,"uniqueItems":true}}}}`

const benchItem = `{"id":12,"name":"Example Person","code":"AB123","email":"person@example.org","start":"2026-01-02","updated":"2026-01-02T03:04:05Z",
	"ref":"550e8400-e29b-41d4-a716-446655440000","address":{"line1":"1 Example Street","city":"Example"},"tags":["a","b","c"],"extra":7.50}`

func benchParsed(b *testing.B) (*Schema, interface{}) {
	s, err := NewParser().Parse([]byte(benchSchema))
	if err != nil {
		b.Fatal(err)
	}
	var v interface{}
	if err := jsonnum.Unmarshal([]byte(benchItem), &v); err != nil {
		b.Fatal(err)
	}
	return s, v
}

func BenchmarkValidateItem(b *testing.B) {
	s, v := benchParsed(b)
	val := NewValidator()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if res := val.ValidateWithRootPath(v, s, "root", false); !res.Valid {
			b.Fatal(res.Errors)
		}
	}
}

func BenchmarkTransformItem(b *testing.B) {
	s, v := benchParsed(b)
	t := NewTransformer()
	items := &Property{Type: s.Type, Properties: s.Properties}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		t.TransformItem(v, items, true, true)
	}
}

func BenchmarkProcess(b *testing.B) {
	p := NewJSONSchemaProcessor(NewParser(), NewValidator(), NewTransformer())
	compiled, err := p.ParseSchema([]byte(benchSchema))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := p.Process([]byte(benchItem), compiled, contracts.ProcessOptions{ApplyDefaults: true, StructureData: true, CollectAllErrors: true})
		if err != nil || !res.Valid {
			b.Fatal(res, err)
		}
	}
}

func BenchmarkValidateStream(b *testing.B) {
	s, _ := benchParsed(b)
	arr := &Schema{Type: TypeArray, Items: &Property{Type: TypeObject, Properties: s.Properties}}
	doc := []byte("[")
	for i := 0; i < 100; i++ {
		if i > 0 {
			doc = append(doc, ',')
		}
		doc = append(doc, benchItem...)
	}
	doc = append(doc, ']')
	val := NewValidator()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		dec := stdjson.NewDecoder(bytes.NewReader(doc))
		dec.UseNumber()
		res, err := val.ValidateStream(dec, arr, StreamOptions{OnItem: func(interface{}, int64) error { return nil }})
		if err != nil || !res.Valid {
			b.Fatal(res, err)
		}
	}
}
