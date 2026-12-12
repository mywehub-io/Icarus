package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func set(name string) string {
	return filepath.Join("..", "..", "pkg", "registry", "testdata", "sets", name+".binpb")
}

func TestRun(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   []string
		code   int
		stdout string
		stderr string
	}{
		{name: "no command", code: 2, stderr: "usage:"},
		{name: "unknown command", args: []string{"check"}, code: 2, stderr: `unknown command "check"`},
		{name: "help", args: []string{"help"}, code: 0, stdout: "usage:"},
		{name: "version", args: []string{"version"}, code: 0},
		{name: "no head", args: []string{"lint"}, code: 2, stderr: "--head is required"},
		{name: "extra argument", args: []string{"lint", "--head", set("base"), "more"}, code: 2, stderr: `unexpected argument "more"`},
		{name: "bad format", args: []string{"lint", "--head", set("base"), "--error-format", "xml"}, code: 2, stderr: "text or json"},
		{name: "missing head", args: []string{"lint", "--head", set("missing")}, code: 1, stderr: "missing.binpb"},
		{name: "missing base", args: []string{"lint", "--head", set("base"), "--base", set("missing")}, code: 1, stderr: "missing.binpb"},
		{name: "clean", args: []string{"lint", "--head", set("base")}, code: 0},
		{name: "additive", args: []string{"lint", "--head", set("additive"), "--base", set("base")}, code: 0},
		{name: "findings", args: []string{"lint", "--head", set("move"), "--base", set("base")}, code: 100, stdout: "(REGISTRY_MOVE_WIRE)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tc.args, &stdout, &stderr); code != tc.code {
				t.Errorf("exit %d, want %d\nstdout:\n%s\nstderr:\n%s", code, tc.code, &stdout, &stderr)
			}
			if !strings.Contains(stdout.String(), tc.stdout) {
				t.Errorf("stdout lacks %q:\n%s", tc.stdout, &stdout)
			}
			if !strings.Contains(stderr.String(), tc.stderr) {
				t.Errorf("stderr lacks %q:\n%s", tc.stderr, &stderr)
			}
			if tc.code == 0 && tc.stdout == "" && tc.name != "version" && stdout.Len() > 0 {
				t.Errorf("unexpected output:\n%s", &stdout)
			}
		})
	}
}

// The JSON form is one finding a line, with buf's keys.
func TestLintJSON(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"lint", "--head", set("move"), "--base", set("base"), "--error-format", "json"}, &stdout, &stderr)
	if code != 100 {
		t.Fatalf("exit %d\n%s", code, &stderr)
	}
	sc := bufio.NewScanner(&stdout)
	n := 0
	for sc.Scan() {
		var f map[string]any
		if err := json.Unmarshal(sc.Bytes(), &f); err != nil {
			t.Fatalf("%s: %v", sc.Text(), err)
		}
		for _, key := range []string{"path", "start_line", "start_column", "end_line", "end_column", "type", "message"} {
			if _, ok := f[key]; !ok {
				t.Errorf("%s: no %s", sc.Text(), key)
			}
		}
		n++
	}
	if n == 0 {
		t.Error("no findings")
	}
}
