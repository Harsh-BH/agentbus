package anthropic

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/staysup/agentbus/cost"
	"github.com/staysup/agentbus/event"
)

const unreadWhole = `{"model":"claude-opus-5-5","role":"assistant","content":[{"type":"text","text":"hi"},` +
	`{"type":"tool_use","id":"c1","name":"run","input":{"a":1}}],"stop_reason":"tool_use","usage":USAGE}`

// unreadStream is a streamed reply with start as message_start's usage and
// delta as message_delta's.
func unreadStream(start, delta string) string {
	var b strings.Builder
	for _, l := range []string{
		`{"type":"message_start","message":{"model":"claude-opus-5-5","role":"assistant","content":[],"usage":` + start + `}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
		`{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"c1","name":"run","input":{}}}`,
		`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"a\":1}"}}`,
		`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":` + delta + `}`,
		`{"type":"message_stop"}`,
	} {
		b.WriteString("data: " + l + "\n\n")
	}
	return b.String()
}

// checkUnread reads a reply and holds it to: the text and the tool call
// recorded, the usage want, one report per place in where, the cost
// incomplete, and the vendor's value (7001) in no event.
func checkUnread(t *testing.T, name, contentType, body string, want *event.Usage, where ...event.Unexpected) {
	t.Helper()
	evs, err := Adapter{}.ResponseEvents(200, contentType, []byte(body))
	if err != nil {
		t.Errorf("%s: the reply is lost: %v", name, err)
		return
	}
	wantUnexpected(t, evs, where...)
	if len(evs) < 2 || evs[0].Text != "hi" || evs[0].Error != "" || evs[1].ToolName != "run" || string(evs[1].ToolInput) != `{"a":1}` {
		t.Errorf("%s: events %+v", name, evs)
		return
	}
	if !reflect.DeepEqual(evs[0].Usage, want) {
		t.Errorf("%s: usage %+v, want %+v", name, evs[0].Usage, want)
	}
	evs[0].Vendor = "anthropic"
	if cost.Default().Stamp(&evs[0]); *evs[0].CostComplete {
		t.Errorf("%s: the cost is complete", name)
	}
	if b, _ := json.Marshal(evs); strings.Contains(string(b), "7001") {
		t.Errorf("%s: the vendor's value is in an event: %s", name, b)
	}
}

func unreadAt(where string) event.Unexpected {
	return event.Unexpected{Where: where, Value: "(unreadable)"}
}

// A usage field of the wrong type costs its own count only.
func TestUnreadUsageKeepsTheReply(t *testing.T) {
	context, contextLow := 30, 100
	for _, c := range []struct {
		usage string
		want  *event.Usage
		where event.Unexpected
	}{
		{`{"input_tokens":10,"output_tokens":20,"cache_read_input_tokens":"7001","service_tier":"standard"}`,
			&event.Usage{InputTokens: 10, OutputTokens: 20, ServiceTier: "standard", CostPartial: true},
			unreadAt("usage.cache_read_input_tokens")},
		{`{"input_tokens":10,"output_tokens":"7001","service_tier":"standard"}`,
			&event.Usage{InputTokens: 10, OutputIncomplete: true, ServiceTier: "standard", CostPartial: true},
			unreadAt("usage.output_tokens")},
		{`{"input_tokens":10,"output_tokens":20,"cache_creation_input_tokens":5,"cache_creation":{"ephemeral_5m_input_tokens":"7001","ephemeral_1h_input_tokens":2},"service_tier":"standard"}`,
			&event.Usage{InputTokens: 10, OutputTokens: 20, CacheWriteTokens: 5, CacheWrite1hTokens: 2, ServiceTier: "standard", CostPartial: true},
			unreadAt("usage.cache_creation.ephemeral_5m_input_tokens")},
		{`{"input_tokens":10,"output_tokens":20,"server_tool_use":{"web_search_requests":"7001","web_fetch_requests":0},"service_tier":"standard"}`,
			&event.Usage{InputTokens: 10, OutputTokens: 20, ServerToolUse: map[string]int{"web_fetch_requests": 0}, ServiceTier: "standard", CostPartial: true},
			event.Unexpected{Where: "usage.server_tool_use", Field: "web_search_requests", Value: "(unreadable)"}},
		{`{"input_tokens":30,"output_tokens":20,"iterations":[{"type":"compaction","input_tokens":"7001","output_tokens":4},{"type":"message","input_tokens":30,"output_tokens":20}],"service_tier":"standard"}`,
			&event.Usage{InputTokens: 30, OutputTokens: 24, ContextTokens: &context, ServiceTier: "standard", CostPartial: true},
			unreadAt("usage.iterations[].input_tokens")},
		// A count of the final pass is unread: context_tokens is what is
		// known of the prompt, a lower bound, as its description says.
		{`{"input_tokens":900,"output_tokens":5,"iterations":[{"type":"message","input_tokens":"7001","cache_read_input_tokens":100,"output_tokens":5}],"service_tier":"standard"}`,
			&event.Usage{OutputTokens: 5, CacheReadTokens: 100, ContextTokens: &contextLow, ServiceTier: "standard", CostPartial: true},
			unreadAt("usage.iterations[].input_tokens")},
		// A pass whose type is unread is one report, not a missing type too,
		// and no claim that the call ended with no prompt.
		{`{"input_tokens":30,"output_tokens":20,"iterations":[{"type":7001,"input_tokens":30,"output_tokens":20}],"service_tier":"standard"}`,
			&event.Usage{InputTokens: 30, OutputTokens: 20, ServiceTier: "standard", CostPartial: true},
			unreadAt("usage.iterations[].type")},
		{`"7001"`, nil, unreadAt("usage")},
	} {
		checkUnread(t, "whole, "+c.where.Where, "application/json", strings.Replace(unreadWhole, "USAGE", c.usage, 1), c.want, c.where)
		if c.want != nil {
			// In a stream the same usage may come in message_delta.
			checkUnread(t, "stream, "+c.where.Where, "text/event-stream", unreadStream("null", c.usage), c.want, c.where)
		}
	}
}

// A stream sends usage twice, and each part can be the bad one.
func TestUnreadUsageInEachPartOfAStream(t *testing.T) {
	const start, delta = `{"input_tokens":10,"cache_read_input_tokens":3,"output_tokens":1,"service_tier":"standard"}`, `{"output_tokens":20}`
	for _, c := range []struct {
		name, start, delta string
		want               *event.Usage
		where              []event.Unexpected
	}{
		{"start", `{"input_tokens":"7001","cache_read_input_tokens":3,"output_tokens":1,"service_tier":"standard"}`, delta,
			&event.Usage{OutputTokens: 20, CacheReadTokens: 3, ServiceTier: "standard", CostPartial: true},
			[]event.Unexpected{unreadAt("usage.input_tokens")}},
		// message_start's placeholder stays, as the lower bound it is.
		{"delta", start, `{"output_tokens":"7001"}`,
			&event.Usage{InputTokens: 10, OutputTokens: 1, CacheReadTokens: 3, OutputIncomplete: true, ServiceTier: "standard", CostPartial: true},
			[]event.Unexpected{unreadAt("usage.output_tokens")}},
		{"start whole", `"7001"`, delta,
			&event.Usage{OutputTokens: 20, CostPartial: true}, []event.Unexpected{unreadAt("usage")}},
		{"delta whole", start, `"7001"`,
			&event.Usage{InputTokens: 10, OutputTokens: 1, CacheReadTokens: 3, OutputIncomplete: true, ServiceTier: "standard", CostPartial: true},
			[]event.Unexpected{unreadAt("usage")}},
		{"both whole", `"7001"`, `"7001"`, nil, []event.Unexpected{unreadAt("usage")}},
	} {
		checkUnread(t, c.name, "text/event-stream", unreadStream(c.start, c.delta), c.want, c.where...)
	}
}
