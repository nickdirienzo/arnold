package main

import (
	"bytes"
	"encoding/xml"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVersionAndHelpNeedNoCredentials(t *testing.T) {
	for _, args := range [][]string{{"version"}, {"--version"}, {"--help"}} {
		var out bytes.Buffer
		if e := run(args, &out); e != nil {
			t.Fatal(e)
		}
		if !strings.Contains(out.String(), "arnold") {
			t.Fatal("missing help/version")
		}
	}
}
func TestLaunchdRendersStandaloneBinaryAndEscapesPaths(t *testing.T) {
	var out bytes.Buffer
	e := renderLaunchd([]string{"--directory", "/tmp/A & B", "--binary", "/tmp/arnold"}, &out)
	if e != nil {
		t.Fatal(e)
	}
	decoder := xml.NewDecoder(bytes.NewReader(out.Bytes()))
	for {
		_, e = decoder.Token()
		if e == io.EOF {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
	}
	text := out.String()
	for _, required := range []string{"/tmp/arnold", "A &amp; B", "--env-file", "dev.arnold.slack", "KeepAlive",
		"<string>--log-dir</string><string>/tmp/A &amp; B/state</string>",
		"<key>StandardOutPath</key><string>/tmp/A &amp; B/state/stdout.log</string>",
		"<key>StandardErrorPath</key><string>/tmp/A &amp; B/state/stderr.log</string>"} {
		if !strings.Contains(text, required) {
			t.Fatal("missing", required)
		}
	}
	for _, forbidden := range []string{"node", "src/main.js", "SLACK_BOT_TOKEN"} {
		if strings.Contains(text, forbidden) {
			t.Fatal("nonbinary runtime or embedded credentials")
		}
	}
}

// The service writes its own bounded logs, and early failures (here a missing
// configuration) already reach them through the redirected descriptors.
func TestRunLogDirRedirectsDescriptorsToPrivateLogs(t *testing.T) {
	dir := t.TempDir()
	logs := filepath.Join(dir, "state")
	inherited := func(name string) *os.File {
		f, e := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	stdoutTarget, stderrTarget = inherited("launchd-out"), inherited("launchd-err")
	t.Cleanup(func() { stdoutTarget, stderrTarget = os.Stdout, os.Stderr })

	var out bytes.Buffer
	e := run([]string{"run", "--env-file", "", "--log-dir", logs, "--config", filepath.Join(dir, "missing.json")}, &out)
	if e == nil {
		t.Fatal("expected missing configuration error")
	}
	stderrTarget.WriteString("arnold: " + e.Error() + "\n")
	b, err := os.ReadFile(filepath.Join(logs, "stderr.log"))
	if err != nil || !strings.Contains(string(b), "arnold: ") {
		t.Fatalf("fatal error not captured in stderr.log: %q %v", b, err)
	}
	for _, name := range []string{"stdout.log", "stderr.log"} {
		st, err := os.Stat(filepath.Join(logs, name))
		if err != nil || st.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v %v", name, st, err)
		}
	}
	if st, _ := os.Stat(logs); st.Mode().Perm() != 0o700 {
		t.Fatalf("log directory mode %v", st.Mode().Perm())
	}
}
