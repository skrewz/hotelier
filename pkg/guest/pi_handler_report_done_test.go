package guest

import (
	"fmt"
	"testing"
)

// report_done detection tests (issue #312). The guest must record whether
// the agent called the report_done extension tool during a run that
// settled: success plus report_done is a COMPLETED task, success without
// it is INCOMPLETE (the signature of a provider stream truncated at a
// valid stop).

func TestExecuteTask_SettledWithReportDone_FlagsResult(t *testing.T) {
	result, _ := runFakePiScript(t, "report-done-seen", []string{
		emitLine(`{"type": "agent_start"}`),
		emitLine(`{"type": "tool_execution_start", "toolCallId": "call-done", "toolName": "report_done", "args": {"summary": "all work landed"}}`),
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
	result, _ := runFakePiScript(t, "report-done-missing", []string{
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
}
