package chatcompletions

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/staysup/agentbus/cost"
	"github.com/staysup/agentbus/event"
)

// A usage field of the wrong type costs its own count only: the text, the
// tool call and the other counts are recorded, streamed or not.
func TestUnreadUsageKeepsTheReply(t *testing.T) {
	forms := map[string]struct{ contentType, body string }{
		"whole": {"application/json", `{"model":"m","service_tier":"default","choices":[{"index":0,"message":{"role":"assistant","content":"hi",` +
			`"tool_calls":[{"id":"c1","type":"function","function":{"name":"run","arguments":"{\"a\":1}"}}]},"finish_reason":"tool_calls"}],"usage":USAGE}`},
		"stream": {"text/event-stream", `data: {"model":"m","service_tier":"default","choices":[{"index":0,"delta":{"content":"hi","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"run","arguments":"{\"a\":1}"}}]}}]}` + "\n\n" +
			`data: {"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
			`data: {"model":"m","choices":[],"usage":USAGE}` + "\n\ndata: [DONE]\n\n"},
	}
	prompt, charge := 7100, 0.25
	for _, c := range []struct {
		usage, where string
		want         *event.Usage
	}{
		// The cached part is unknown, so the input count is too: the prompt
		// is kept whole beside it, never as input.
		{`{"prompt_tokens":7100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":"7001"},"cost":0.25}`,
			"usage.prompt_tokens_details.cached_tokens",
			&event.Usage{OutputTokens: 20, ContextTokens: &prompt, ServiceTier: "default", CostUSD: &charge, CostPartial: true}},
		// Cache writes come out of the input count too (OpenRouter).
		{`{"prompt_tokens":7100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":100,"cache_write_tokens":"7001"},"cost":0.25}`,
			"usage.prompt_tokens_details.cache_write_tokens",
			&event.Usage{OutputTokens: 20, CacheReadTokens: 100, ContextTokens: &prompt, ServiceTier: "default", CostUSD: &charge, CostPartial: true}},
		{`{"prompt_tokens":"7001","completion_tokens":20,"prompt_tokens_details":{"cached_tokens":100},"cost":0.25}`,
			"usage.prompt_tokens",
			&event.Usage{OutputTokens: 20, CacheReadTokens: 100, ServiceTier: "default", CostUSD: &charge, CostPartial: true}},
		{`{"prompt_tokens":7100,"completion_tokens":"7001","prompt_tokens_details":{"cached_tokens":100},"cost":0.25}`,
			"usage.completion_tokens",
			&event.Usage{InputTokens: 7000, CacheReadTokens: 100, OutputIncomplete: true, ServiceTier: "default", CostUSD: &charge, CostPartial: true}},
		{`"7001"`, "usage", nil},
	} {
		for form, f := range forms {
			evs, err := Adapter{}.ResponseEvents(200, f.contentType, []byte(strings.Replace(f.body, "USAGE", c.usage, 1)))
			if err != nil {
				t.Errorf("%s, %s: the reply is lost: %v", form, c.where, err)
				continue
			}
			wantKinds(t, evs, event.ModelResponded, event.ToolRequested, event.SchemaUnexpected)
			if evs[0].Text != "hi" || evs[0].Error != "" || evs[1].ToolName != "run" || string(evs[1].ToolInput) != `{"a":1}` {
				t.Errorf("%s, %s: reply %+v, call %+v", form, c.where, evs[0], evs[1])
			}
			if c.want == nil {
				if evs[0].Usage != nil {
					t.Errorf("%s, %s: usage %+v, want none", form, c.where, evs[0].Usage)
				}
			} else {
				wantUsage(t, evs[0].Usage, *c.want)
			}
			if want := (event.Unexpected{Where: c.where, Value: "(unreadable)"}); *evs[2].Unexpected != want {
				t.Errorf("%s: unexpected %+v, want %+v", form, *evs[2].Unexpected, want)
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
