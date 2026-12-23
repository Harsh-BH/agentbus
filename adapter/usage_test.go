package adapter

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/staysup/agentbus/event"
)

type testUsage struct {
	In      int    `json:"in"`
	Tier    string `json:"tier"`
	Details struct {
		Cached int `json:"cached"`
	} `json:"details"`
	Split *struct {
		Short int `json:"short"`
	} `json:"split"`
	Passes []struct {
		In int `json:"in"`
	} `json:"passes"`
	Tools map[string]int `json:"tools"`
	OpenRouterCost
	private int
}

func TestReadUsage(t *testing.T) {
	const good = `"in":1,"tier":"t","details":{"cached":2},"split":{"short":3},"passes":[{"in":4}],"tools":{"a":5},"cost":0.5`
	for _, c := range []struct {
		body string
		want []event.Unexpected
	}{
		{`{` + good + `}`, nil},
		{`{"in":null,"details":null,"split":null,"passes":null,"tools":null,"cost":null}`, nil},
		{`{"in":"100"}`, []event.Unexpected{{Where: "usage.in", Value: unreadable}}},
		{`{"in":1.5}`, []event.Unexpected{{Where: "usage.in", Value: unreadable}}},
		{`{"in":99999999999999999999}`, []event.Unexpected{{Where: "usage.in", Value: unreadable}}},
		{`{"tier":7}`, []event.Unexpected{{Where: "usage.tier", Value: unreadable}}},
		{`{"details":{"cached":{"n":1}}}`, []event.Unexpected{{Where: "usage.details.cached", Value: unreadable}}},
		{`{"details":[1]}`, []event.Unexpected{{Where: "usage.details", Value: unreadable}}},
		{`{"split":"3"}`, []event.Unexpected{{Where: "usage.split", Value: unreadable}}},
		{`{"passes":[{"in":"4"},{"in":"5"},6]}`, []event.Unexpected{{Where: "usage.passes[].in", Value: unreadable}, {Where: "usage.passes[]", Value: unreadable}}},
		{`{"passes":{}}`, []event.Unexpected{{Where: "usage.passes", Value: unreadable}}},
		{`{"tools":{"b":"5","a":5}}`, []event.Unexpected{{Where: "usage.tools", Field: "b", Value: unreadable}}},
		{`{"cost":"0.5","cost_details":{"upstream_inference_cost":"1"}}`, []event.Unexpected{
			{Where: "usage.cost", Value: unreadable}, {Where: "usage.cost_details.upstream_inference_cost", Value: unreadable}}},
		{`"none"`, []event.Unexpected{{Where: "usage", Value: unreadable}}},
	} {
		var v testUsage
		u := ReadUsage([]byte(c.body), &v)
		if got := u.Reports("usage"); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: reports %+v, want %+v", c.body, got, c.want)
		}
	}

	// Every field beside the bad ones is read.
	var v testUsage
	ReadUsage([]byte(strings.Replace(`{`+good+`}`, `"in":1`, `"in":"1"`, 1)), &v)
	if v.In != 0 || v.Tier != "t" || v.Details.Cached != 2 || v.Split == nil || v.Split.Short != 3 ||
		len(v.Passes) != 1 || v.Passes[0].In != 4 || v.Tools["a"] != 5 || v.Cost == nil || *v.Cost != 0.5 {
		t.Errorf("read %+v", v)
	}
}

// Has is true for a field inside an object that could not be read, and never
// for a field whose name only starts the same.
func TestUnreadHas(t *testing.T) {
	u := Unread{fields: []unreadField{{path: "details"}, {path: "passes"}, {path: "in"}}}
	for path, want := range map[string]bool{"details": true, "details.cached": true, "passes[].in": true, "in": true,
		"input": false, "details_more": false, "out": false} {
		if u.Has(path) != want {
			t.Errorf("Has(%q) = %v, want %v", path, !want, want)
		}
	}
}

// A path is always kept, however many of the vendor's own keys were bad.
func TestUnreadKeysAreBounded(t *testing.T) {
	var keys []string
	for i := 0; i < 100; i++ {
		keys = append(keys, fmt.Sprintf(`"k_%d":"x"`, i))
	}
	var v testUsage
	u := ReadUsage([]byte(`{"tools":{`+strings.Join(keys, ",")+`},"cost":"1"}`), &v)
	if len(u.fields) != MaxUnexpected+1 || !u.Has("cost") {
		t.Errorf("%d fields kept, cost known: %v", len(u.fields), !u.Has("cost"))
	}
}

// The gateway cleans a report again, and a vendor's own key is cleaned as any
// name is.
func TestUnreadReportsSurviveClean(t *testing.T) {
	x := event.Unexpected{Where: "response.usageMetadata.promptTokenCount", Value: unreadable}
	if got := Clean(Clean(x)); got != x {
		t.Errorf("Clean = %+v, want %+v", got, x)
	}
	if got := Clean(event.Unexpected{Where: "w", Field: "sk-ant-api03-abc", Value: unreadable}); got.Field != notAName {
		t.Errorf("a key that is no name was kept: %+v", got)
	}
}
