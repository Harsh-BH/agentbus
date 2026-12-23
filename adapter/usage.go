package adapter

import (
	"bytes"
	"encoding/json"
	"reflect"
	"sort"
	"strings"

	"github.com/staysup/agentbus/event"
)

// unreadable is the Value reported for a usage field the adapter knows whose
// value is not of the type it reads, such as "cached_tokens":"100". Where
// names the field; the vendor's value is never kept.
const unreadable = "(unreadable)"

// Unread is the usage fields of one reply that could not be read. The zero
// value is none.
type Unread struct {
	fields []unreadField
	// lost: the usage was not an object, so nothing of it was read.
	lost bool
}

// unreadField is one of them: its path under the usage object, as its struct
// tags name it, such as prompt_tokens_details.cached_tokens or
// iterations[].input_tokens; "" is the usage itself. key is the vendor's own
// key in a map field, such as a tool's name in server_tool_use.
type unreadField struct{ path, key string }

// ReadUsage reads the usage object b into the struct v points to, by its json
// tags: the one rule for how every adapter decodes usage. A value of the wrong
// type leaves its own field unset and is noted, and every other field is read.
// No value is converted: a count in a string is not a number here. As in
// encoding/json, null leaves a field unset and is not noted.
//
// A usage type calls it from its UnmarshalJSON, which then never fails: one
// bad count must not lose the reply around it.
func ReadUsage(b []byte, v any) Unread {
	var u Unread
	u.read(b, reflect.ValueOf(v).Elem(), "")
	return u
}

func (u *Unread) note(path, key string) {
	f := unreadField{path, key}
	for _, x := range u.fields {
		if x == f {
			return
		}
	}
	// Paths are as many as the struct's fields; the vendor's own keys are
	// bounded, as reports are.
	if key == "" || len(u.fields) < MaxUnexpected {
		u.fields = append(u.fields, f)
	}
	u.lost = u.lost || path == ""
}

func (u *Unread) read(b json.RawMessage, v reflect.Value, path string) {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		return
	}
	switch {
	case v.Kind() == reflect.Pointer && v.Type().Elem().Kind() == reflect.Struct:
		if b[0] != '{' {
			u.note(path, "")
			return
		}
		p := reflect.New(v.Type().Elem())
		u.read(b, p.Elem(), path)
		v.Set(p)
	case v.Kind() == reflect.Struct:
		var m map[string]json.RawMessage
		if json.Unmarshal(b, &m) != nil {
			u.note(path, "")
			return
		}
		u.readFields(m, v, path)
	case v.Kind() == reflect.Slice:
		var list []json.RawMessage
		if json.Unmarshal(b, &list) != nil {
			u.note(path, "")
			return
		}
		out := reflect.MakeSlice(v.Type(), len(list), len(list))
		for i, x := range list {
			u.read(x, out.Index(i), path+"[]")
		}
		v.Set(out)
	case v.Kind() == reflect.Map:
		var m map[string]json.RawMessage
		if json.Unmarshal(b, &m) != nil {
			u.note(path, "")
			return
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := reflect.MakeMap(v.Type())
		for _, k := range keys {
			p := reflect.New(v.Type().Elem())
			if json.Unmarshal(m[k], p.Interface()) != nil {
				u.note(path, k)
				continue
			}
			out.SetMapIndex(reflect.ValueOf(k), p.Elem())
		}
		v.Set(out)
	default:
		p := reflect.New(v.Type())
		if json.Unmarshal(b, p.Interface()) != nil {
			u.note(path, "")
			return
		}
		v.Set(p.Elem())
	}
}

// readFields reads m into v's exported fields. An embedded struct, such as
// OpenRouterCost, reads from the same object.
func (u *Unread) readFields(m map[string]json.RawMessage, v reflect.Value, path string) {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if f.Anonymous && name == "" {
			u.readFields(m, v.Field(i), path)
			continue
		}
		at := name
		if path != "" {
			at = path + "." + name
		}
		u.read(m[name], v.Field(i), at)
	}
}

// Has says whether the field at one of paths is unknown: it, or an object or
// list it sits in, could not be read.
func (u Unread) Has(paths ...string) bool {
	for _, f := range u.fields {
		for _, p := range paths {
			rest, ok := strings.CutPrefix(p, f.path)
			if ok && (f.path == "" || rest == "" || rest[0] == '.' || rest[0] == '[') {
				return true
			}
		}
	}
	return false
}

// Add notes o's fields too, for a usage a stream sends in two parts. Nothing
// is lost of a usage with one part that could be read.
func (u *Unread) Add(o Unread) {
	lost := u.lost && o.lost
	for _, f := range o.fields {
		u.note(f.path, f.key)
	}
	u.lost = lost
}

// Reports names each unread field for schema.unexpected. where is the usage
// object's own place, such as "usage".
func (u Unread) Reports(where string) []event.Unexpected {
	var out []event.Unexpected
	for _, f := range u.fields {
		at := where
		if f.path != "" {
			at += "." + f.path
		}
		out = append(out, event.Unexpected{Where: at, Field: f.key, Value: unreadable})
	}
	return out
}

// Counts says which vendor fields the framework's counts are made of, so Mark
// can tell which of them an unread field leaves unknown.
type Counts struct {
	// Prompt is a prompt count that includes the cached tokens, PromptAt its
	// path, and CachedAt the paths of what is taken off it to give
	// InputTokens. PromptAt is "" when the vendor's input count is
	// InputTokens as it is.
	Prompt   int
	PromptAt string
	CachedAt []string
	// OutputAt are the paths OutputTokens is summed from.
	OutputAt []string
}

// Mark returns out with what the unread fields leave unknown: the cost is
// partial; an input count one of whose parts is unknown is left out, not
// worked out from the rest, and the whole prompt, when it is known, is kept as
// ContextTokens; an output count is a lower bound. It returns nil when nothing
// of the usage was read: absent is not zero. With no unread field it returns
// out as it is.
func (u Unread) Mark(out *event.Usage, c Counts) *event.Usage {
	if u.lost {
		return nil
	}
	if len(u.fields) == 0 {
		return out
	}
	out.CostPartial = true
	if c.PromptAt != "" {
		switch {
		case u.Has(c.PromptAt):
			out.InputTokens = 0
		case u.Has(c.CachedAt...):
			out.InputTokens = 0
			out.ContextTokens = &c.Prompt
		}
	}
	if u.Has(c.OutputAt...) {
		out.OutputIncomplete = true
	}
	return out
}
