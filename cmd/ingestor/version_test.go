package main

import (
	"bytes"
	"runtime"
	"strings"
	"testing"
)

func TestRun_VersionPrintsBuildInformation(t *testing.T) {
	var out, errOut bytes.Buffer
	old := stdout
	stdout = &out
	t.Cleanup(func() { stdout = old })

	for _, arg := range []string{"version", "-version", "--version"} {
		out.Reset()
		errOut.Reset()
		if code := run([]string{arg}, lookup(nil), &errOut); code != 0 {
			t.Fatalf("%s: exit %d (%s)", arg, code, errOut.String())
		}
		line := out.String()
		if !strings.HasPrefix(line, "ingestor ") || !strings.Contains(line, runtime.Version()) || !strings.HasSuffix(line, "\n") {
			t.Fatalf("%s printed %q", arg, line)
		}
		if errOut.Len() != 0 {
			t.Fatalf("%s wrote to stderr: %q", arg, errOut.String())
		}
	}
	if code := run([]string{"version", "extra"}, lookup(nil), &errOut); code != 2 {
		t.Fatalf("unexpected arguments: exit %d, want 2", code)
	}
}

// The version subcommand must not depend on a valid configuration: an
// operator checks the binary before configuring it.
func TestRun_VersionIgnoresTheConfiguration(t *testing.T) {
	var out, errOut bytes.Buffer
	old := stdout
	stdout = &out
	t.Cleanup(func() { stdout = old })
	if code := run([]string{"version"}, lookup(map[string]string{"WORKERS": "0"}), &errOut); code != 0 {
		t.Fatalf("exit %d (%s)", code, errOut.String())
	}
}

func TestRun_HelpNamesTheSubcommands(t *testing.T) {
	var buf bytes.Buffer
	if code := run([]string{"-h"}, lookup(nil), &buf); code != 0 {
		t.Fatalf("exit %d", code)
	}
	for _, want := range []string{"ingestor healthcheck", "ingestor version", "DATA_DIR"} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("help output lacks %q:\n%s", want, buf.String())
		}
	}
}
