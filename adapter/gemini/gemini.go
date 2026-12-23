// Package gemini reads Google's Gemini generateContent format, as the
// Antigravity CLI (agy) sends it to Code Assist.
//
// agy 1.5.5 signed in with a Google account sends every model call to
// https://daily-cloudcode-pa.googleapis.com as POST
// /v1internal:streamGenerateContent?alt=sse (measured 2026-11-11 through a
// pass-through tap). Code Assist wraps the Gemini format: a request is
// {"model", "project", "requestId", "request": {contents, systemInstruction,
// tools, generationConfig, ...}} and each streamed chunk is {"response":
// {candidates, usageMetadata, modelVersion, responseId}, "traceId"}. The plain
// Gemini API sends the same objects without the wrapper; both are read.
//
// What the same capture showed, which this file relies on:
//   - a tool's result goes back as a functionResponse part in a content of
//     role "model", not "user";
//   - a reply that calls a tool also ends with finishReason "STOP", so a
//     reply ends the turn only when it calls no tool;
//   - functionCall parts carry an id, and the functionResponse repeats it.
package gemini

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/staysup/agentbus/adapter"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/redact"
)

type Adapter struct{}

func (Adapter) Vendor() string { return "gemini" }

// Calls: the model calls, a POST of :generateContent or
// :streamGenerateContent, Code Assist's /v1internal:streamGenerateContent or
// the Gemini API's /v1beta/models/<model>:streamGenerateContent, streamed
// with alt=sse or as a JSON list without it. A reply in another format, as
// alt=proto asks for, is not read, so that query is not one of them.
//
// And the Code Assist methods agy 1.5.6 calls before its first model call,
// each a POST with no query and a JSON reply: without loadCodeAssist it stops
// ("Eligibility check failed"), and it then calls the others (measured
// 2026-11-13 against a local listener). They are recorded by status
// (vendor.called), their bodies unread.
func (Adapter) Calls() []adapter.Call {
	alt := map[string][]string{"alt": {"sse"}}
	cs := []adapter.Call{
		{Method: "POST", Path: "/v1internal:streamGenerateContent", Query: alt, Replies: adapter.JSONOrSSEOrNone},
		{Method: "POST", Path: "/v1internal:generateContent", Replies: adapter.JSONOrSSEOrNone},
		{Method: "POST", Path: "/v1beta/models/*:streamGenerateContent", Query: alt, Replies: adapter.JSONOrSSEOrNone},
		{Method: "POST", Path: "/v1beta/models/*:generateContent", Replies: adapter.JSONOrSSEOrNone},
	}
	for _, m := range []string{"loadCodeAssist", "listExperiments", "fetchAdminControls", "fetchAvailableModels",
		"fetchUserInfo", "retrieveUserQuotaSummary"} {
		cs = append(cs, adapter.Call{Method: "POST", Path: "/v1internal:" + m, Replies: adapter.JSONOnly, Service: true})
	}
	return cs
}

type part struct {
	Text             *string         `json:"text,omitempty"`
	Thought          bool            `json:"thought,omitempty"`
	FunctionCall     *functionCall   `json:"functionCall,omitempty"`
	FunctionResponse *functionResult `json:"functionResponse,omitempty"`
}

type functionCall struct {
	ID   string          `json:"id"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

type functionResult struct {
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Response json.RawMessage `json:"response"`
}

type content struct {
	Role  string `json:"role"`
	Parts []part `json:"parts"`
}

type inner struct {
	Contents []content `json:"contents"`
	// Tools are kept raw: a tool holds functionDeclarations, or is a
	// built-in one named by its key alone, such as {"googleSearch":{}} or
	// {"codeExecution":{}} (Gemini API reference, Tool).
	Tools []map[string]json.RawMessage `json:"tools"`
}

// toolNames names the tools a request offers: each function declaration by
// its name, and a built-in tool by its key, which is the name it is offered
// under. A request with only built-in tools still offers tools, so it is
// never read as a side call (Codex review, 2026-12-15).
func toolNames(tools []map[string]json.RawMessage) []string {
	out := []string{}
	for _, t := range tools {
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if k != "functionDeclarations" {
				out = append(out, k)
				continue
			}
			var decls []struct {
				Name string `json:"name"`
			}
			if json.Unmarshal(t[k], &decls) != nil {
				continue
			}
			for _, d := range decls {
				out = append(out, d.Name)
			}
		}
	}
	return out
}

// request is a Code Assist request, or a plain Gemini one: then Request is
// nil and the inner fields are at the top.
type request struct {
	Model   string `json:"model"`
	Request *inner `json:"request"`
	inner
}

func (r *request) body() *inner {
	if r.Request != nil {
		return r.Request
	}
	return &r.inner
}

func decodeRequest(b []byte) (*request, error) {
	var r request
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// results are the functionResponse parts of c.
func results(c content) []*functionResult {
	var out []*functionResult
	for _, p := range c.Parts {
		if p.FunctionResponse != nil {
			out = append(out, p.FunctionResponse)
		}
	}
	return out
}

// text is the text parts of c joined, thoughts left out.
func text(parts []part) string {
	var b strings.Builder
	for _, p := range parts {
		if p.Text != nil && !p.Thought {
			b.WriteString(*p.Text)
		}
	}
	return b.String()
}

// turnStart is the index of the content that started the current turn: the
// last content of role user that carries no tool result. -1 when there is
// none.
func turnStart(cs []content) int {
	for i := len(cs) - 1; i >= 0; i-- {
		if cs[i].Role == "user" && len(results(cs[i])) == 0 {
			return i
		}
	}
	return -1
}

// personsWords is the person's request inside agy's <USER_REQUEST> tag, which
// agy 1.5.5 puts around it with metadata after it (the time, a changed
// setting). Text without the tag is kept whole.
func personsWords(s string) string {
	const open, closing = "<USER_REQUEST>", "</USER_REQUEST>"
	if i := strings.Index(s, open); i >= 0 {
		rest := s[i+len(open):]
		if j := strings.Index(rest, closing); j >= 0 {
			return strings.TrimSpace(rest[:j])
		}
	}
	return s
}

// Line is the request's systemInstruction, in a Code Assist request or a
// plain one.
func (Adapter) Line(b []byte) []byte {
	var raw struct {
		Request *struct {
			System json.RawMessage `json:"systemInstruction"`
		} `json:"request"`
		System json.RawMessage `json:"systemInstruction"`
	}
	if json.Unmarshal(b, &raw) != nil {
		return nil
	}
	if raw.Request != nil {
		return adapter.Canon(raw.Request.System)
	}
	return adapter.Canon(raw.System)
}

// Prompted: a user content carries prompt as its text, thoughts left out,
// whole or inside agy's <USER_REQUEST> tag (personsWords), as RequestEvents
// reads the person's words, or as one text part.
func (Adapter) Prompted(b []byte, prompt string) bool {
	r, err := decodeRequest(b)
	if err != nil {
		return false
	}
	var texts []string
	for _, c := range r.body().Contents {
		if c.Role != "user" {
			continue
		}
		t := text(c.Parts)
		texts = append(texts, t, personsWords(t))
		for _, p := range c.Parts {
			if p.Text != nil && !p.Thought {
				texts = append(texts, *p.Text, personsWords(*p.Text))
			}
		}
	}
	return adapter.HasPrompt(prompt, texts...)
}

// TurnBasis is the conversation up to and including the content that started
// the turn: each content's role and parts, re-encoded so key order and
// spacing do not matter, with thoughtSignature left out, an opaque value the
// harness may drop from earlier contents.
func (Adapter) TurnBasis(b []byte) []byte {
	r, err := decodeRequest(b)
	if err != nil {
		return nil
	}
	cs := r.body().Contents
	start := turnStart(cs)
	if start < 0 {
		return nil
	}
	var raw struct {
		Request *struct {
			Contents []json.RawMessage `json:"contents"`
		} `json:"request"`
		Contents []json.RawMessage `json:"contents"`
	}
	if json.Unmarshal(b, &raw) != nil {
		return nil
	}
	list := raw.Contents
	if raw.Request != nil {
		list = raw.Request.Contents
	}
	conv := make([]any, 0, start+1)
	for _, c := range list[:start+1] {
		v, err := canon(c)
		if err != nil {
			return nil
		}
		conv = append(conv, v)
	}
	out, err := json.Marshal(conv)
	if err != nil {
		return nil
	}
	return out
}

// canon decodes raw with numbers kept as written and every thoughtSignature
// removed. json.Marshal then writes keys sorted and no spacing.
func canon(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var strip func(any)
	strip = func(x any) {
		switch t := x.(type) {
		case map[string]any:
			delete(t, "thoughtSignature")
			for _, e := range t {
				strip(e)
			}
		case []any:
			for _, e := range t {
				strip(e)
			}
		}
	}
	strip(v)
	return v, nil
}

// RequestEvents: a request whose last content carries tool results continues
// a turn and reports each result. One whose last content is the person's
// words starts a turn. A command agy moved to the background reports its
// result when agy says the task finished, not with its placeholder.
func (Adapter) RequestEvents(b []byte) ([]event.Event, error) {
	r, err := decodeRequest(b)
	if err != nil {
		return nil, fmt.Errorf("gemini request: %w", err)
	}
	in := r.body()
	var evs []event.Event
	if n := len(in.Contents); n > 0 {
		last := in.Contents[n-1]
		if res := results(last); len(res) > 0 {
			for _, fr := range res {
				if backgroundTask(fr) != "" {
					continue // still running: its result comes with the task's end (taskResults)
				}
				evs = append(evs, event.Event{Kind: event.ToolCompleted, ToolID: callID(fr.ID, fr.Name),
					ToolOutput: resultText(fr.Response)})
			}
		} else if last.Role == "user" {
			if done := taskResults(in.Contents[:n-1], text(last.Parts)); len(done) > 0 {
				evs = append(evs, done...)
			} else {
				evs = append(evs, event.Event{Kind: event.TurnStarted, Text: personsWords(text(last.Parts))})
			}
		}
	}
	tools := toolNames(in.Tools)
	var u adapter.Unknowns
	for _, c := range in.Contents {
		if c.Role != "user" && c.Role != "model" {
			u.Value("request.contents[].role", c.Role)
		}
	}
	evs = append(evs, event.Event{Kind: event.ModelRequested, Model: r.Model, ToolsOffered: tools})
	return append(evs, u.Events()...), nil
}

// callID is a tool call's id, or its name when the vendor sent no id: the
// Gemini API's own calls carry none.
func callID(id, name string) string {
	if id != "" {
		return id
	}
	return name
}

// agy runs a command that outlasts its WaitMsBeforeAsync in the background
// (agy 1.5.29, 2026-12-11, measured through the gateway): run_command's
// result is then only a placeholder naming the task,
//
//	Tool is running as a background task with task id: <conv>/task-8
//	Task logs are available at: file:///…/task-8.log
//	…
//
// and once the command ends, agy sends the model a content of role user
// holding a system message with the real result, the whole content:
//
//	The following is a <SYSTEM_MESSAGE> not actually sent by the user. …
//
//	<SYSTEM_MESSAGE>
//	[Message] timestamp=… sender=<conv>/task-8 priority=… content=Task id "<conv>/task-8" finished with result:
//	Duration: 14s
//	Command exited with code 3.
//
//	Command output:
//	slow-done
//
//	Log: file:///…/task-8.log
//	</SYSTEM_MESSAGE>
const (
	backgroundPrefix = "Tool is running as a background task with task id: "
	backgroundLogs   = "Task logs are available at: "
	reportOpen       = "The following is a <SYSTEM_MESSAGE> not actually sent by the user."
	systemOpen       = "<SYSTEM_MESSAGE>\n"
	systemClose      = "\n</SYSTEM_MESSAGE>"
	messageStart     = "[Message] timestamp="
	finishedID       = ` content=Task id "`
	finishedEnd      = `" finished with result:`
)

// backgroundTask is the task id of agy's placeholder for a run_command it
// moved to the background: its first two lines, the task and its logs. ""
// for any other result. Only a call with an id of its own is deferred, so its
// later result pairs with no other call.
func backgroundTask(fr *functionResult) string {
	if fr.Name != "run_command" || fr.ID == "" {
		return ""
	}
	rest, ok := strings.CutPrefix(resultText(fr.Response), backgroundPrefix)
	if !ok {
		return ""
	}
	id, rest, _ := strings.Cut(rest, "\n")
	if !strings.HasPrefix(rest, backgroundLogs) {
		return ""
	}
	return strings.TrimSpace(id)
}

// taskResults are the tool.completed events of the background commands whose
// end s, the text of a content of role user that follows the contents before,
// reports: each paired with its call by the task id the call's placeholder
// named. Only agy's own report counts: a content that opens with agy's
// system-message line, and in its block a message whose sender is the task.
// The person's words open with <USER_REQUEST>, so they start a turn even when
// they quote a report. agy does not escape a command's output in its report,
// so a result is cut only where agy's own text must be: the block ends at its
// last closing tag, and a result ends only at the next line that is the
// finished header of a task still pending (pendingTasks). Any other line,
// however much it looks like agy's, is output: a printed header of a task no
// call started, or of one an earlier report already ended, too.
func taskResults(before []content, s string) []event.Event {
	pending := pendingTasks(before)
	block, hs := reportHeaders(s, pending)
	var evs []event.Event
	for i, h := range hs {
		end := len(block)
		if i+1 < len(hs) {
			end = max(hs[i+1].start-1, h.end) // the newline before the next header is agy's
		}
		evs = append(evs, event.Event{Kind: event.ToolCompleted, ToolID: pending[h.task], ToolOutput: block[h.end:end]})
	}
	return evs
}

// pendingTasks are the background tasks still running after cs, each with
// the call that started it: cs read in order, a placeholder adds its task, and
// a report of agy's ends the tasks whose headers it holds, read against the
// tasks pending at that point. So a task is pending only between its own
// placeholder and its own report, and a header a later command prints for it
// ends nothing.
func pendingTasks(cs []content) map[string]string {
	pending := map[string]string{} // task id -> call id
	for _, c := range cs {
		res := results(c)
		for _, fr := range res {
			if id := backgroundTask(fr); id != "" {
				pending[id] = fr.ID
			}
		}
		if c.Role == "user" && len(res) == 0 {
			_, hs := reportHeaders(text(c.Parts), pending)
			for _, h := range hs {
				delete(pending, h.task)
			}
		}
	}
	return pending
}

// header is a finished header in a report's block: the line block[start:end],
// of task.
type header struct {
	start, end int
	task       string
}

// reportHeaders are the block of agy's report s and the finished headers in
// it of the tasks pending holds, in order. A task ends once: after its first
// header it is no longer pending for the rest of the report, so a copy of
// that header a later command prints is that command's output. No block and
// no headers when s is not agy's report.
func reportHeaders(s string, pending map[string]string) (string, []header) {
	body, ok := strings.CutPrefix(s, reportOpen)
	if !ok {
		return "", nil
	}
	_, block, ok := strings.Cut(body, systemOpen)
	if !ok {
		return "", nil
	}
	if i := strings.LastIndex(block, systemClose); i >= 0 {
		block = block[:i]
	}
	var hs []header
	ended := map[string]bool{}
	for at := 0; at < len(block); {
		line, _, _ := strings.Cut(block[at:], "\n")
		if id, ok := finished(line); ok && !ended[id] {
			if _, ok := pending[id]; ok {
				ended[id] = true
				hs = append(hs, header{at, min(at+len(line)+1, len(block)), id})
			}
		}
		at += len(line) + 1
	}
	return block, hs
}

// finished is the task whose finished header line is: agy's
//
//	[Message] timestamp=… sender=<task> priority=… content=Task id "<task>" finished with result:
//
// false for any other line.
func finished(line string) (string, bool) {
	rest, ok := strings.CutPrefix(line, messageStart)
	if !ok {
		return "", false
	}
	fields, rest, ok := strings.Cut(rest, finishedID)
	if !ok {
		return "", false
	}
	id, ok := strings.CutSuffix(rest, finishedEnd)
	if !ok || !strings.Contains(" "+fields+" ", " sender="+id+" ") {
		return "", false
	}
	return id, true
}

// resultText is a functionResponse's output: the "output" string agy puts in
// its response object, else the response as JSON.
func resultText(raw json.RawMessage) string {
	var o struct {
		Output *string `json:"output"`
	}
	if json.Unmarshal(raw, &o) == nil && o.Output != nil {
		return *o.Output
	}
	return string(raw)
}

type usage struct {
	PromptTokenCount        int `json:"promptTokenCount"`
	CandidatesTokenCount    int `json:"candidatesTokenCount"`
	ThoughtsTokenCount      int `json:"thoughtsTokenCount"`
	CachedContentTokenCount int `json:"cachedContentTokenCount"`
	unread                  adapter.Unread
}

// UnmarshalJSON reads usage (adapter.ReadUsage).
func (u *usage) UnmarshalJSON(b []byte) error {
	*u = usage{}
	u.unread = adapter.ReadUsage(b, u)
	return nil
}

type chunk struct {
	Candidates []struct {
		Content      content `json:"content"`
		FinishReason string  `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata *usage `json:"usageMetadata"`
	ModelVersion  string `json:"modelVersion"`
}

// envelope is a Code Assist chunk, or a plain Gemini one: then Response is
// nil and the chunk's fields are at the top.
type envelope struct {
	Response *chunk `json:"response"`
	chunk
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

func (e *envelope) body() *chunk {
	if e.Response != nil {
		return e.Response
	}
	return &e.chunk
}

// reply is a whole reply, rebuilt from its chunks.
type reply struct {
	model  string
	parts  []part
	finish string
	usage  *usage
}

func (r *reply) add(c *chunk) {
	if c.ModelVersion != "" {
		r.model = c.ModelVersion
	}
	if c.UsageMetadata != nil {
		r.usage = c.UsageMetadata
	}
	// Only the first candidate: agy asks for one.
	if len(c.Candidates) > 0 {
		r.parts = append(r.parts, c.Candidates[0].Content.Parts...)
		if f := c.Candidates[0].FinishReason; f != "" {
			r.finish = f
		}
	}
}

// maxError bounds a vendor error message kept in an event.
const maxError = 1024

func shortError(msg string) string {
	// Cut at a space, never inside a word: no part of a key is kept.
	return strings.Clone(redact.Cut(msg, maxError))
}

// errorMessage is the message of a Google error body: an object
// {"error":{"message"}}, or a list of them, as a stream's error comes. Else
// the body as text.
func errorMessage(b []byte) string {
	var one envelope
	if json.Unmarshal(b, &one) == nil && one.Error != nil && one.Error.Message != "" {
		return one.Error.Message
	}
	var list []envelope
	if json.Unmarshal(b, &list) == nil && len(list) > 0 && list[0].Error != nil && list[0].Error.Message != "" {
		return list[0].Error.Message
	}
	return strings.TrimSpace(string(b))
}

// ResponseEvents reads a reply: server-sent events ("data: {...}" lines, as
// alt=sse gives), a JSON list of chunks (a stream without alt=sse), or one
// JSON object (generateContent).
func (Adapter) ResponseEvents(status int, contentType string, b []byte) ([]event.Event, error) {
	if status != 200 {
		return []event.Event{{Kind: event.ModelResponded, Status: status, Error: shortError(errorMessage(b))}}, nil
	}
	var r reply
	var problem string
	trimmed := bytes.TrimSpace(b)
	switch {
	case len(trimmed) > 0 && trimmed[0] == '[':
		var list []envelope
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, fmt.Errorf("gemini reply: %w", err)
		}
		for i := range list {
			if list[i].Error != nil {
				problem = shortError(list[i].Error.Message)
				break
			}
			r.add(list[i].body())
		}
	case len(trimmed) > 0 && trimmed[0] == '{':
		var one envelope
		if err := json.Unmarshal(trimmed, &one); err != nil {
			return nil, fmt.Errorf("gemini reply: %w", err)
		}
		if one.Error != nil {
			problem = shortError(one.Error.Message)
		} else {
			r.add(one.body())
		}
	default:
		sc := bufio.NewScanner(bytes.NewReader(b))
		sc.Buffer(make([]byte, 64*1024), 64*1024*1024)
		for sc.Scan() {
			line, ok := strings.CutPrefix(sc.Text(), "data:")
			if !ok {
				continue
			}
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var e envelope
			if err := json.Unmarshal([]byte(line), &e); err != nil {
				return nil, fmt.Errorf("gemini reply: a stream event is not JSON")
			}
			if e.Error != nil {
				problem = shortError(e.Error.Message)
				break
			}
			r.add(e.body())
		}
		if err := sc.Err(); err != nil {
			return nil, fmt.Errorf("gemini reply: %w", err)
		}
	}
	if problem == "" && r.finish == "" {
		problem = "the reply ended without a finish reason"
	}
	var u adapter.Unknowns
	if r.usage != nil {
		for _, x := range r.usage.unread.Reports("response.usageMetadata") {
			u.Admit(x)
		}
	}
	if r.finish != "" && !knownFinish.Has(r.finish) {
		u.Value("response.candidates[].finishReason", strings.ToLower(r.finish))
	}
	return append(fromReply(r, status, problem), u.Events()...), nil
}

// knownFinish are the finish reasons of the Gemini API reference.
var knownFinish = adapter.Names("STOP", "MAX_TOKENS", "SAFETY", "RECITATION", "LANGUAGE", "OTHER", "BLOCKLIST",
	"PROHIBITED_CONTENT", "SPII", "MALFORMED_FUNCTION_CALL", "IMAGE_SAFETY", "UNEXPECTED_TOOL_CALL",
	"FINISH_REASON_UNSPECIFIED")

// fromReply turns a reply into events. A reply with a problem reports only
// model.responded.
func fromReply(r reply, status int, problem string) []event.Event {
	resp := event.Event{Kind: event.ModelResponded, Model: r.model, Text: text(r.parts), StopReason: r.finish,
		Status: status, Error: problem}
	if u := r.usage; u != nil {
		// promptTokenCount counts the cached tokens too, and thoughts are
		// paid as output: the same split as the other adapters'.
		resp.Usage = &event.Usage{
			InputTokens:     u.PromptTokenCount - u.CachedContentTokenCount,
			OutputTokens:    u.CandidatesTokenCount + u.ThoughtsTokenCount,
			CacheReadTokens: u.CachedContentTokenCount,
		}
		resp.Usage = u.unread.Mark(resp.Usage, adapter.Counts{
			Prompt: u.PromptTokenCount, PromptAt: "promptTokenCount",
			CachedAt: []string{"cachedContentTokenCount"},
			OutputAt: []string{"candidatesTokenCount", "thoughtsTokenCount"},
		})
	}
	evs := []event.Event{resp}
	if problem != "" {
		return evs
	}
	calls := 0
	for _, p := range r.parts {
		fc := p.FunctionCall
		if fc == nil {
			continue
		}
		calls++
		e := event.Event{Kind: event.ToolRequested, ToolID: callID(fc.ID, fc.Name), ToolName: fc.Name}
		if len(fc.Args) == 0 || json.Valid(fc.Args) {
			e.ToolInput = fc.Args
		} else {
			e.Error = "the tool input is not valid JSON"
		}
		evs = append(evs, e)
	}
	// A reply that calls a tool also ends in STOP: the harness calls the
	// model again with the results, so the turn goes on.
	if calls == 0 {
		evs = append(evs, event.Event{Kind: event.TurnCompleted, Outcome: turnEnd(r.finish), StopReason: r.finish})
	}
	return evs
}

// turnEnd maps a finish reason to the framework's outcome.
func turnEnd(finish string) event.Outcome {
	switch finish {
	case "STOP":
		return event.Finished
	case "MAX_TOKENS":
		return event.Partial
	case "SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "IMAGE_SAFETY":
		return event.Refused
	default:
		return event.Unknown
	}
}
