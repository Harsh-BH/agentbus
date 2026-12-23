package openai

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/staysup/agentbus/cost"
	"github.com/staysup/agentbus/event"
)

// A usage field of the wrong type costs its own count only: the text, the
// tool call and the other counts are recorded, streamed or not.
func TestUnreadUsageKeepsTheReply(t *testing.T) {
	const response = `{"model":"gpt-6.2-sol","status":"completed","service_tier":"default","output":[` +
		`{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hi"}]},` +
		`{"type":"function_call","status":"completed","call_id":"c1","name":"run","arguments":"{\"a\":1}"}],"usage":USAGE}`
	prompt := 7100
	for _, c := range []struct {
		usage, where string
		want         *event.Usage
	}{
		// A part of the prompt is unknown, so the input count is too: the
		// prompt is kept whole beside it, never as input.
		{`{"input_tokens":7100,"output_tokens":20,"input_tokens_details":{"cached_tokens":"7001"}}`,
			"usage.input_tokens_details.cached_tokens",
			&event.Usage{OutputTokens: 20, ContextTokens: &prompt, ServiceTier: "default", CostPartial: true}},
		{`{"input_tokens":7100,"output_tokens":20,"input_tokens_details":{"cached_tokens":100,"cache_write_tokens":"7001"}}`,
			"usage.input_tokens_details.cache_write_tokens",
			&event.Usage{OutputTokens: 20, CacheReadTokens: 100, ContextTokens: &prompt, ServiceTier: "default", CostPartial: true}},
		{`{"input_tokens":7100,"output_tokens":20,"input_tokens_details":"7001"}`,
			"usage.input_tokens_details",
			&event.Usage{OutputTokens: 20, ContextTokens: &prompt, ServiceTier: "default", CostPartial: true}},
		{`{"input_tokens":"7001","output_tokens":20,"input_tokens_details":{"cached_tokens":100}}`,
			"usage.input_tokens",
			&event.Usage{OutputTokens: 20, CacheReadTokens: 100, ServiceTier: "default", CostPartial: true}},
		{`{"input_tokens":7100,"output_tokens":"7001","input_tokens_details":{"cached_tokens":100}}`,
			"usage.output_tokens",
			&event.Usage{InputTokens: 7000, CacheReadTokens: 100, OutputIncomplete: true, ServiceTier: "default", CostPartial: true}},
		{`"7001"`, "usage", nil},
	} {
		whole := strings.Replace(response, "USAGE", c.usage, 1)
		for form, f := range map[string]struct {
			contentType string
			body        []byte
		}{
			"whole":  {"application/json", []byte(whole)},
			"stream": {"text/event-stream", sse(`{"type":"response.completed","response":` + whole + `}`)},
		} {
			evs, err := Adapter{}.ResponseEvents(200, f.contentType, f.body)
			if err != nil {
				t.Errorf("%s, %s: the reply is lost: %v", form, c.where, err)
				continue
			}
			wantUnexpected(t, evs, event.Unexpected{Where: c.where, Value: "(unreadable)"})
			if len(evs) != 3 || evs[0].Text != "hi" || evs[0].Error != "" || evs[1].ToolName != "run" || string(evs[1].ToolInput) != `{"a":1}` {
				t.Errorf("%s, %s: events %+v", form, c.where, evs)
			}
			if !reflect.DeepEqual(evs[0].Usage, c.want) {
				t.Errorf("%s, %s: usage %+v, want %+v", form, c.where, evs[0].Usage, c.want)
			}
			evs[0].Vendor = "openai"
			if cost.Default().Stamp(&evs[0]); *evs[0].CostComplete {
				t.Errorf("%s, %s: the cost is complete", form, c.where)
			}
			if b, _ := json.Marshal(evs); strings.Contains(string(b), "7001") {
				t.Errorf("%s, %s: the vendor's value is in an event: %s", form, c.where, b)
			}
		}
	}
}
