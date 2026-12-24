package cli

import (
	"bytes"
	"strings"
	"testing"
)

// run executes the root command with args and returns stdout and the error. These cases stop
// before any cluster is contacted (input validation, leave --dry-run).
func run(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := NewRootCommand()
	var out, errOut bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(append(args, "--context", "test"))
	err := root.Execute()
	return out.String(), err
}

func TestCommands(t *testing.T) {
	t.Setenv(keyVariable, "")
	tests := []struct {
		name    string
		args    []string
		wantErr string // "" means success
		wantOut string // substring of stdout
	}{
		{"init without headscale", []string{"init", "--image", "i"}, `required flag(s) "headscale"`, ""},
		{"init http headscale", []string{"init", "--image", "i", "--headscale", "http://hs"}, "https URL", ""},
		{"init without key", []string{"init", "--image", "i", "--headscale", "https://hs"}, "HEADSCALE_KEY", ""},
		{"token bad name", []string{"token", "--name", "Hub_1", "--out", "f"}, "invalid cluster name", ""},
		{"token name too long", []string{"token", "--name", strings.Repeat("a", 64), "--out", "f"}, "invalid cluster name", ""},
		{"join without token", []string{"join", "--image", "i"}, `required flag(s) "token-file"`, ""},
		{"join missing file", []string{"join", "--image", "i", "--token-file", "/nowhere"}, "no such file", ""},
		{"join other file", []string{"join", "--image", "i", "--token-file", "cli_test.go"}, "not a token", ""},
		{"leave dry run", []string{"leave", "--dry-run"}, "", "finish what is here"},
		{"clusters without a cluster", []string{"clusters"}, `context "test" not found`, ""},
		{"apps without a cluster", []string{"apps"}, `context "test" not found`, ""},
		{"extra argument", []string{"leave", "extra"}, "unknown command", ""},
		{"unknown command", []string{"deploy"}, "unknown command", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out, err := run(t, tc.args...)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
			if !strings.Contains(out, tc.wantOut) {
				t.Fatalf("output %q does not contain %q", out, tc.wantOut)
			}
		})
	}
}
