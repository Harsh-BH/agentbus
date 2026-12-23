package gatecheck

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// CI runs the launch check on the checkout, and the job a landing waits for,
// CI (ubuntu-latest), fails when it fails: the step is in a job that one
// needs, may not fail quietly, and that one reads every job it needs. Nothing
// ran the check between releases, and on 0.7.1's release day it was behind the
// product in four places.
func TestCIRunsTheLaunchCheck(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	type step struct {
		If       string            `yaml:"if"`
		Run      string            `yaml:"run"`
		Env      map[string]string `yaml:"env"`
		Continue any               `yaml:"continue-on-error"`
	}
	var w struct {
		Jobs map[string]struct {
			Name     string    `yaml:"name"`
			If       string    `yaml:"if"`
			Needs    yaml.Node `yaml:"needs"`
			Continue any       `yaml:"continue-on-error"`
			Steps    []step    `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(b, &w); err != nil {
		t.Fatal(err)
	}
	var in []string
	for id, j := range w.Jobs {
		for _, s := range j.Steps {
			if !strings.Contains(s.Run, "make launch-check") {
				continue
			}
			in = append(in, id)
			if s.Continue != nil || j.Continue != nil || j.If != "" || (s.If != "" && s.If != "${{ !cancelled() }}") {
				t.Errorf("ci.yml's job %s may skip the launch check or pass when it fails", id)
			}
			// The shell's own exit is the step's: nothing may follow it.
			lines := strings.Split(strings.TrimSpace(s.Run), "\n")
			if last := lines[len(lines)-1]; !strings.HasSuffix(last, "make launch-check'") {
				t.Errorf("ci.yml's launch check step ends with %q, want the check itself", last)
			}
		}
	}
	if len(in) != 1 {
		t.Fatalf("ci.yml runs make launch-check in jobs %v, want one", in)
	}

	all, ok := w.Jobs["test"]
	if !ok || all.Name != "CI (ubuntu-latest)" {
		t.Fatal("ci.yml has no job test named CI (ubuntu-latest)")
	}
	// Without always() a failed job skips this one, and GitHub counts a
	// skipped required check as passed.
	if all.If != "${{ always() }}" && all.If != "always()" {
		t.Errorf("CI (ubuntu-latest) runs if %q, want always()", all.If)
	}
	if all.Continue != nil {
		t.Error("CI (ubuntu-latest) may pass when its step fails")
	}
	for _, s := range all.Steps {
		if s.If != "" || s.Continue != nil || strings.Contains(s.Run, "||") || strings.Contains(s.Run, ";") {
			t.Errorf("CI (ubuntu-latest) has a step that may hide a failed job: %q", s.Run)
		}
	}
	var needs []string
	if err := all.Needs.Decode(&needs); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(needs, in[0]) {
		t.Errorf("CI (ubuntu-latest) needs %v, not %s, which runs the launch check", needs, in[0])
	}
	for _, id := range needs {
		read := false
		for _, s := range all.Steps {
			for name, v := range s.Env {
				if v == "${{ needs."+id+".result }}" && strings.Contains(s.Run, `test "$`+name+`" = success`) {
					read = true
				}
			}
		}
		if !read {
			t.Errorf("CI (ubuntu-latest) does not test the result of %s", id)
		}
	}
}
