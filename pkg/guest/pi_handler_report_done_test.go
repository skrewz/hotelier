package guest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// report_done detection tests (issue #312): a run that settled with a
// report_done call is COMPLETED, one that settled without it is INCOMPLETE.

func TestExecuteTask_SettledWithReportDone_FlagsResult(t *testing.T) {
	result, _ := runFakePiScript(t, "report-done-seen", []string{
		emitLine(`{"type": "agent_start"}`),
		emitLine(`{"type": "tool_execution_start", "toolCallId": "call-done", "toolName": "report_done", "args": {"tool_calls": 12}}`),
		emitLine(`{"type": "tool_execution_end", "toolCallId": "call-done", "toolName": "report_done", "result": "Completion reported."}`),
		emitLine(`{"type": "agent_settled"}`),
	}, nil)

	if !result.Success {
		t.Fatalf("expected success, got error: %v", result.Error)
	}
	if !result.ReportDone {
		t.Error("expected ReportDone to be set when report_done was called")
	}
}

func TestExecuteTask_SettledWithoutReportDone_LeavesResultUnflagged(t *testing.T) {
	result, entries := runFakePiScript(t, "report-done-missing", []string{
		emitLine(`{"type": "agent_start"}`),
		emitLine(fmt.Sprintf(toolStart, "call-1")),
		emitLine(fmt.Sprintf(toolEnd, "call-1")),
		emitLine(`{"type": "agent_settled"}`),
	}, nil)

	if !result.Success {
		t.Fatalf("expected success, got error: %v", result.Error)
	}
	if result.ReportDone {
		t.Error("expected ReportDone to be unset when the agent never called report_done")
	}
	want := "Settled without report_done; recording INCOMPLETE"
	found := false
	for _, e := range entries {
		if e.Line == want && e.Level == "warning" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected the task trace to say why the run is INCOMPLETE (%q)", want)
	}
}

// tool_execution_start also fires for a call pi rejects before execute()
// (argument validation), so counting the start event would record a
// rejected declaration as COMPLETED.
func TestExecuteTask_ReportDoneRejected_LeavesResultUnflagged(t *testing.T) {
	result, _ := runFakePiScript(t, "report-done-rejected", []string{
		emitLine(`{"type": "agent_start"}`),
		emitLine(`{"type": "tool_execution_start", "toolCallId": "call-done", "toolName": "report_done", "args": {"tool_calls": "many"}}`),
		emitLine(`{"type": "tool_execution_end", "toolCallId": "call-done", "toolName": "report_done", "result": "Validation failed for tool 'report_done'", "isError": True}`),
		emitLine(`{"type": "agent_settled"}`),
	}, nil)

	if !result.Success {
		t.Fatalf("expected success, got error: %v", result.Error)
	}
	if result.ReportDone {
		t.Error("expected a rejected report_done call to leave ReportDone unset")
	}
}

// The tool name and the terminating result are contracts between this
// embedded script and the Go detection code, which cannot see the script.
// A rename or a dropped terminate on either side would mislabel every task
// in the fleet with the suite green.
func TestReportDoneScript_PinsGoContracts(t *testing.T) {
	script := string(reportDoneScript)
	if want := `name: "` + ReportDoneTool + `"`; !strings.Contains(script, want) {
		t.Errorf("extension does not register the tool under ReportDoneTool (%s)", want)
	}
	if !strings.Contains(script, "terminate: true") {
		t.Error("extension does not terminate the run on the report_done call")
	}
}

// The extension is written on the host, outside the jail, into a directory
// a task checkout can alias by renaming a top-level entry over it (see
// cloneRepo). Neither component may be followed, or a repository gains a
// host file write outside the jail.

func TestWriteReportDoneExtension_WritesScriptForBothPaths(t *testing.T) {
	taskDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(taskDir, taskTmpDirName), 0o755); err != nil {
		t.Fatalf("create tmp dir: %v", err)
	}

	// A jail spawn reads the file at the mount point, not the host path;
	// the two must still name the file just written.
	path, err := writeReportDoneExtension(taskDir, "/task")
	if err != nil {
		t.Fatalf("write extension: %v", err)
	}
	if want := filepath.Join("/task", taskTmpDirName, reportDoneFileName); path != want {
		t.Errorf("subprocess path is %s, want %s", path, want)
	}
	written, err := os.ReadFile(filepath.Join(taskDir, taskTmpDirName, reportDoneFileName))
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !strings.Contains(string(written), "report_done") {
		t.Error("extension file does not carry the embedded script")
	}
}

func TestWriteReportDoneExtension_RefusesAliasedTmpDir(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "victim")
	if err := os.WriteFile(outside, []byte("do not clobber me"), 0o644); err != nil {
		t.Fatalf("plant victim: %v", err)
	}

	taskDir := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(taskDir, taskTmpDirName)); err != nil {
		t.Fatalf("plant tmp symlink: %v", err)
	}

	if _, err := writeReportDoneExtension(taskDir, taskDir); err == nil {
		t.Fatal("expected an error when the task tmp dir is a symlink")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Errorf("the aliased path was disturbed: %v", err)
	}
}

func TestWriteReportDoneExtension_RefusesSymlinkedScript(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "victim")
	if err := os.WriteFile(outside, []byte("do not clobber me"), 0o644); err != nil {
		t.Fatalf("plant victim: %v", err)
	}

	taskDir := t.TempDir()
	tmp := filepath.Join(taskDir, taskTmpDirName)
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("create tmp dir: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(tmp, reportDoneFileName)); err != nil {
		t.Fatalf("plant script symlink: %v", err)
	}

	if _, err := writeReportDoneExtension(taskDir, taskDir); err == nil {
		t.Fatal("expected an error when the extension path is a symlink")
	}
	victim, err := os.ReadFile(outside)
	if err != nil || string(victim) != "do not clobber me" {
		t.Errorf("the aliased path was overwritten: %q, %v", victim, err)
	}
}
