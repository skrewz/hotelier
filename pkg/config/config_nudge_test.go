package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// max_task_nudges (issue #313): a run that settled without report_done is
// nudged in its still-running pi session up to this many times before the
// task is given up on as FAILED.

func TestDefaultGuestConfig_MaxTaskNudges(t *testing.T) {
	if got := DefaultGuestConfig().MaxTaskNudges; got != 5 {
		t.Errorf("default max_task_nudges = %d, want 5", got)
	}
}

func TestLoadGuestConfig_MaxTaskNudgesAbsentKeepsDefault(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guest.yaml")
	if err := os.WriteFile(path, []byte("id: \"guest-1\"\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := LoadGuestConfig(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MaxTaskNudges != 5 {
		t.Errorf("max_task_nudges = %d, want default 5", cfg.MaxTaskNudges)
	}
}

// An explicit 0 is a real value, not "unset": it disables nudging, leaving
// a settle without report_done terminal INCOMPLETE (the issue #312
// behaviour).
func TestLoadGuestConfig_MaxTaskNudgesExplicitZero(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guest.yaml")
	if err := os.WriteFile(path, []byte("id: \"guest-1\"\nmax_task_nudges: 0\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := LoadGuestConfig(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MaxTaskNudges != 0 {
		t.Errorf("max_task_nudges = %d, want explicit 0 to survive", cfg.MaxTaskNudges)
	}
}

func TestLoadGuestConfig_MaxTaskNudgesOverride(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guest.yaml")
	if err := os.WriteFile(path, []byte("id: \"guest-1\"\nmax_task_nudges: 2\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := LoadGuestConfig(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MaxTaskNudges != 2 {
		t.Errorf("max_task_nudges = %d, want 2", cfg.MaxTaskNudges)
	}
}

func TestLoadGuestConfig_MaxTaskNudgesNegativeRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guest.yaml")
	if err := os.WriteFile(path, []byte("id: \"guest-1\"\nmax_task_nudges: -1\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	_, err := LoadGuestConfig(path)
	if err == nil || !strings.Contains(err.Error(), "max_task_nudges") {
		t.Fatalf("expected an error naming max_task_nudges, got %v", err)
	}
}
