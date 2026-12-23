package gemini

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/staysup/agentbus/cost"
	"github.com/staysup/agentbus/event"
)

// A usage field of the wrong type costs its own count only: the text, the
// tool call and the other counts are recorded, in each form a reply takes.
func TestUnreadUsageKeepsTheReply(t *testing.T) {
	const chunk = `{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"},{"functionCall":{"id":"c1","name":"run","args":{"a":1}}}]},` +
		`"finishReason":"STOP"}],"usageMetadata":USAGE,"modelVersion":"gemini-3.8-flash-n"}`
	forms := map[string]struct{ contentType, body string }{
		"whole":  {"application/json", chunk},
		"list":   {"application/json", `[` + chunk + `]`},
		"stream": {"text/event-stream", `data: {"response": ` + chunk + `,"traceId":"t"}` + "\r\n\r\n"},
	}
	prompt := 7100
	for _, c := range []struct {
		usage, where string
		want         *event.Usage
	}{
		// The cached part is unknown, so the input count is too: the prompt
		// is kept whole beside it, never as input.
		{`{"promptTokenCount":7100,"candidatesTokenCount":20,"thoughtsTokenCount":5,"cachedContentTokenCount":"7001"}`,
			"response.usageMetadata.cachedContentTokenCount",
			&event.Usage{OutputTokens: 25, ContextTokens: &prompt, CostPartial: true}},
		{`{"promptTokenCount":"7001","candidatesTokenCount":20,"thoughtsTokenCount":5,"cachedContentTokenCount":100}`,
			"response.usageMetadata.promptTokenCount",
			&event.Usage{OutputTokens: 25, CacheReadTokens: 100, CostPartial: true}},
		{`{"promptTokenCount":7100,"candidatesTokenCount":20,"thoughtsTokenCount":"7001","cachedContentTokenCount":100}`,
			"response.usageMetadata.thoughtsTokenCount",
			&event.Usage{InputTokens: 7000, OutputTokens: 20, CacheReadTokens: 100, OutputIncomplete: true, CostPartial: true}},
		{`"7001"`, "response.usageMetadata", nil},
	} {
		for form, f := range forms {
			evs, err := Adapter{}.ResponseEvents(200, f.contentType, []byte(strings.Replace(f.body, "USAGE", c.usage, 1)))
			if err != nil {
				t.Errorf("%s, %s: the reply is lost: %v", form, c.where, err)
				continue
			}
			want := []event.Kind{event.ModelResponded, event.ToolRequested, event.SchemaUnexpected}
			if !reflect.DeepEqual(kinds(evs), want) {
				t.Errorf("%s, %s: kinds %v, want %v", form, c.where, kinds(evs), want)
				continue
			}
			if evs[0].Text != "hi" || evs[0].Error != "" || evs[1].ToolName != "run" || string(evs[1].ToolInput) != `{"a":1}` {
				t.Errorf("%s, %s: reply %+v, call %+v", form, c.where, evs[0], evs[1])
			}
			if !reflect.DeepEqual(evs[0].Usage, c.want) {
				t.Errorf("%s, %s: usage %+v, want %+v", form, c.where, evs[0].Usage, c.want)
			}
			if x := (event.Unexpected{Where: c.where, Value: "(unreadable)"}); *evs[2].Unexpected != x {
				t.Errorf("%s: unexpected %+v, want %+v", form, *evs[2].Unexpected, x)
			}
			if cost.Default().Stamp(&evs[0]); *evs[0].CostComplete {
				t.Errorf("%s, %s: the cost is complete", form, c.where)
			}
			if b, _ := json.Marshal(evs); strings.Contains(string(b), "7001") {
				t.Errorf("%s, %s: the vendor's value is in an event: %s", form, c.where, b)
			}
		}
	}
}
