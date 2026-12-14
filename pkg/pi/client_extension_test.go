package pi

import (
	"slices"
	"testing"
)

// TestBuildArgs_ExtensionPath verifies the extension file is passed to pi
// via --extension so the report_done tool is registered in every guest
// session. See issue #312.
func TestBuildArgs_ExtensionPath(t *testing.T) {
	c := NewClient(PiClientConfig{
		CWD:           "/tmp",
		Provider:      "example",
		ExtensionPath: "/task/tmp/report_done.js",
	})
	args := c.buildArgs()
	i := slices.Index(args, "--extension")
	if i == -1 {
		t.Fatalf("args %v missing --extension", args)
	}
	if i+1 >= len(args) || args[i+1] != "/task/tmp/report_done.js" {
		t.Errorf("--extension not followed by the path: %v", args)
	}
}

func TestBuildArgs_NoExtensionPath(t *testing.T) {
	c := NewClient(PiClientConfig{CWD: "/tmp"})
	if slices.Contains(c.buildArgs(), "--extension") {
		t.Errorf("args %v must not carry --extension when unset", c.buildArgs())
	}
}
