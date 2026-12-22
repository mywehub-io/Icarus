package hl7

import (
	"fmt"
	"sync"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/schema/contracts"
)

// The programs of a schema's rules are kept between messages, so each message, many at once, must
// still be judged on its own content only (run with -race).
func TestRulesSeeOnlyTheirOwnMessage(t *testing.T) {
	p := NewHL7SchemaProcessor()
	compiled, err := p.ParseSchema([]byte(`{"messageType":"ADT_A01","version":"2.4","segments":[
		{"name":"MSH","usage":"R","rpt":"1","fields":[{"position":"MSH.12","length":0,"dataType":"ST","usage":"O"}]},
		{"name":"NTE","usage":"O","rpt":"*","fields":[{"position":"NTE.1","length":0,"dataType":"ST","usage":"O"},{"position":"NTE.2","length":0,"dataType":"ST","usage":"O"}]}],
		"rules":[{"id":"a","name":"same","assert":"msg('NTE-1') == msg('MSH-10') || msg('NTE-2') == 'skip'"},
			{"id":"b","name":"number","when":"valued('NTE-2')","assert":"toNumber('NTE-2') > 0.0"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				id := fmt.Sprintf("M%d.%d", g, i)
				raw := fmt.Sprintf("MSH|^~\\&|A|B|C|D|20260101||ADT^A01|%s|P|2.4\rNTE|%s|1\rNTE|other|2\rNTE|%s|-1", id, id, id)
				res, err := p.Process([]byte(raw), compiled, contracts.ProcessOptions{CollectAllErrors: true})
				if err != nil {
					t.Error(err)
					return
				}
				if len(res.Errors) < 2 || res.Errors[len(res.Errors)-2].Path != "NTE[2]" || res.Errors[len(res.Errors)-1].Path != "NTE[3]" {
					t.Errorf("message %s: %+v", id, res.Errors)
					return
				}
			}
		}()
	}
	wg.Wait()
}
