package guest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// Nudge tests (issue #313): a run that settles without report_done is
// nudged in its still-running pi session — pi RPC mode stays alive after
// agent_settled, so a follow-up prompt starts a new run with the same
// conversation history. Once maxTaskNudges nudge messages have been sent,
// a settle still lacking the declaration gives the task up as FAILED.
//
// The fakes here block on stdin after each settle, mirroring the real pi:
// each line the guest writes (a nudge prompt) starts another run.

// settleThenWait emits a run that settles without report_done, then emits
// a further settle for each of the next repeats prompts. The prompted runs
// do settle, so a test using it reaches the nudge ceiling.
func settleThenWait(repeats int) []string {
	return []string{
		emitLine(`{"type": "agent_start"}`),
		emitLine(`{"type": "agent_settled"}`),
		fmt.Sprintf("for _ in range(%d):", repeats),
		"    _line = sys.stdin.readline()",
		"    if not _line: break",
		`    emit({"type": "agent_start"})`,
		`    emit({"type": "agent_settled"})`,
	}
}

// settleThenRead emits one run that settles without report_done and then
// reads up to repeats prompts without answering them: the events a test
// appends after this belong to the run the nudge starts, so the fixture
// settles exactly once unless the guest nudges.
func settleThenRead(repeats int) []string {
	return []string{
		emitLine(`{"type": "agent_start"}`),
		emitLine(`{"type": "agent_settled"}`),
		fmt.Sprintf("for _ in range(%d):", repeats),
		"    _line = sys.stdin.readline()",
		"    if not _line: break",
	}
}

func TestExecuteTask_SettlesWithoutReportDone_NudgedRunThatReportsDoneCompletes(t *testing.T) {
	script := append(settleThenRead(1),
		// The nudge prompt itself, echoed as text so the test can pin
		// the message the agent saw.
		"emit({\"type\": \"message_update\", \"assistantMessageEvent\": {\"type\": \"text_delta\", \"delta\": _line}})",
		emitLine(`{"type": "tool_execution_start", "toolCallId": "call-done", "toolName": "report_done"}`),
		emitLine(`{"type": "tool_execution_end", "toolCallId": "call-done", "toolName": "report_done", "result": "Completion reported."}`),
		emitLine(`{"type": "agent_settled"}`),
		"sys.exit(0)",
	)

	result, entries := runFakePiScript(t, "nudge-completes", script, func(h *PIHandler) {
		h.maxTaskNudges = 5
	})

	if !result.Success {
		t.Fatalf("expected success, got error: %v", result.Error)
	}
	if !result.ReportDone {
		t.Error("expected the nudged run's report_done call to flag the result")
	}
	if n := countLines(entries, "sending nudge"); n != 1 {
		t.Errorf("expected exactly one nudge message, got %d", n)
	}
	if n := countLines(entries, "sending nudge 1/5"); n != 1 {
		t.Errorf("expected the nudge to be logged as 1/5, got %d line(s)", n)
	}
	if !strings.Contains(result.Output, nudgeMessage) {
		t.Errorf("the nudge prompt text is missing from what pi received: %q", result.Output)
	}
}

func TestExecuteTask_NudgesExhausted_TaskFails(t *testing.T) {
	result, entries := runFakePiScript(t, "nudge-exhausted", settleThenWait(3), func(h *PIHandler) {
		h.maxTaskNudges = 2
	})

	if result.Success {
		t.Fatal("expected the task to fail once the nudge ceiling was spent")
	}
	if !strings.Contains(result.Error, "report_done") {
		t.Errorf("failure error should name report_done, got %q", result.Error)
	}
	if n := countLines(entries, "sending nudge 1/2"); n != 1 {
		t.Errorf("expected nudge 1/2 logged once, got %d", n)
	}
	if n := countLines(entries, "sending nudge 2/2"); n != 1 {
		t.Errorf("expected nudge 2/2 logged once, got %d", n)
	}
	if n := countLines(entries, "sending nudge"); n != 2 {
		t.Errorf("expected exactly 2 nudge messages sent, got %d", n)
	}
}

func TestExecuteTask_NudgeCeilingZero_KeepsIncompleteResult(t *testing.T) {
	result, entries := runFakePiScript(t, "nudge-disabled", settleThenRead(0), func(h *PIHandler) {
		h.maxTaskNudges = 0
	})

	if !result.Success {
		t.Fatalf("expected success, got error: %v", result.Error)
	}
	if result.ReportDone {
		t.Error("expected ReportDone unset with nudging disabled")
	}
	if n := countLines(entries, "sending nudge"); n != 0 {
		t.Errorf("expected no nudges with the ceiling at 0, got %d", n)
	}
	if n := countLines(entries, "Settled without report_done; recording INCOMPLETE"); n != 1 {
		t.Errorf("expected the INCOMPLETE trace line with nudging disabled, got %d", n)
	}
}

// A session that cannot hear the nudge must end the task FAILED naming the
// delivery failure, rather than waiting on a run that was never started.
// The write is stood in for here: while the subprocess lives, exec keeps
// the pipe's read end open as well, so no fake pi can make the write fail
// on its own.
func TestExecuteTask_NudgeCannotBeDelivered_TaskFails(t *testing.T) {
	result, entries := runFakePiScript(t, "nudge-undeliverable", settleThenRead(0), func(h *PIHandler) {
		h.maxTaskNudges = 1
		h.sendPrompt = func(ctx context.Context, msg string) error {
			if msg == nudgeMessage {
				return errors.New("write command: broken pipe")
			}
			return h.client.Prompt(ctx, msg)
		}
	})

	if result.Success {
		t.Fatal("expected failure when the session could not be nudged")
	}
	if !strings.Contains(result.Error, "nudge could not be delivered") {
		t.Errorf("failure should name the delivery failure, got %q", result.Error)
	}
	if n := countLines(entries, "sending nudge 1/1"); n != 1 {
		t.Errorf("expected the nudge to be logged as 1/1, got %d line(s)", n)
	}
}

// A pi that exited right after settling cannot be nudged either. Whichever
// half of the race lands first — the write failing, or the closed event
// stream being noticed — the task fails on the nudge path, and never as a
// crash that would claim no settle was ever received.
func TestExecuteTask_SessionDiesAfterSettling_TaskFailsOnNudgePath(t *testing.T) {
	result, _ := runFakePiScript(t, "nudge-dead", []string{
		emitLine(`{"type": "agent_start"}`),
		emitLine(`{"type": "agent_settled"}`),
		"sys.exit(0)",
	}, func(h *PIHandler) {
		h.maxTaskNudges = 1
	})

	if result.Success {
		t.Fatal("expected failure when the session died after settling")
	}
	if !strings.Contains(result.Error, "report_done") {
		t.Errorf("failure should name report_done, got %q", result.Error)
	}
	if strings.Contains(result.Error, "no agent_settled received") {
		t.Errorf("a task that settled must not be reported as an exit without one: %q", result.Error)
	}
}

func countLines(entries []LogEntry, substr string) int {
	n := 0
	for _, e := range entries {
		if strings.Contains(e.Line, substr) {
			n++
		}
	}
	return n
}
