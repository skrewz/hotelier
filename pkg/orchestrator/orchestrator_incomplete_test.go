package orchestrator

import (
	"math"
	"testing"

	"hotelier/pkg/queue"
	"hotelier/pkg/registry"
)

// IncompleteTask covers issue #312: a task whose guest settled cleanly but
// never called report_done lands in INCOMPLETE rather than COMPLETED.

func TestIncompleteTask_AtomicStateChange(t *testing.T) {
	o := newTestOrchestrator(t)
	_ = o.RegisterGuest("guest-1", "Test Guest", []string{})

	task := &queue.Task{ID: "task-1", Prompt: "test"}
	_ = o.AddTask(task)
	_ = o.AssignTask("task-1", "guest-1")
	_ = o.AcknowledgeTask("task-1", "guest-1")

	err := o.IncompleteTask("task-1", "guest-1", "truncated output")
	if err != nil {
		t.Fatalf("IncompleteTask failed: %v", err)
	}

	task, ok := o.GetTask("task-1")
	if !ok {
		t.Fatal("task not found")
	}
	if task.Status != queue.TaskStatusIncomplete {
		t.Errorf("expected task INCOMPLETE, got %s", task.Status)
	}
	if task.Result != "truncated output" {
		t.Errorf("expected result 'truncated output', got %s", task.Result)
	}

	guest, ok := o.GetGuest("guest-1")
	if !ok {
		t.Fatal("guest not found")
	}
	if guest.State != registry.GuestStateIdle {
		t.Errorf("expected guest IDLE, got %s", guest.State)
	}
	if guest.TaskID != "" {
		t.Errorf("expected guest task_id cleared, got %s", guest.TaskID)
	}
}

func TestIncompleteTask_FromAssignedState(t *testing.T) {
	o := newTestOrchestrator(t)
	_ = o.RegisterGuest("guest-1", "Test Guest", []string{})

	task := &queue.Task{ID: "task-1", Prompt: "test"}
	_ = o.AddTask(task)
	_ = o.AssignTask("task-1", "guest-1")
	// No AcknowledgeTask — INCOMPLETE is reachable from ASSIGNED, like
	// COMPLETED and FAILED.

	if err := o.IncompleteTask("task-1", "guest-1", "out"); err != nil {
		t.Fatalf("IncompleteTask from ASSIGNED failed: %v", err)
	}
	task, _ = o.GetTask("task-1")
	if task.Status != queue.TaskStatusIncomplete {
		t.Errorf("expected INCOMPLETE, got %s", task.Status)
	}
}

func TestIncompleteTask_Idempotent(t *testing.T) {
	o := newTestOrchestrator(t)
	_ = o.RegisterGuest("guest-1", "Test Guest", []string{})

	task := &queue.Task{ID: "task-1", Prompt: "test"}
	_ = o.AddTask(task)
	_ = o.AssignTask("task-1", "guest-1")
	_ = o.AcknowledgeTask("task-1", "guest-1")
	_ = o.IncompleteTask("task-1", "guest-1", "first")

	if err := o.IncompleteTask("task-1", "guest-1", "second"); err != nil {
		t.Errorf("expected idempotent incomplete, got error: %v", err)
	}
	task, _ = o.GetTask("task-1")
	if task.Status != queue.TaskStatusIncomplete {
		t.Errorf("expected still INCOMPLETE, got %s", task.Status)
	}
	if task.Result != "first" {
		t.Errorf("expected result unchanged, got %s", task.Result)
	}
}

// TestIncompleteTask_OtherTransitionsIdempotentOnIncomplete checks that the
// existing terminal-transition guards treat INCOMPLETE as terminal: a settled
// task must not be re-decided after it has already settled.
func TestIncompleteTask_OtherTransitionsIdempotentOnIncomplete(t *testing.T) {
	o := newTestOrchestrator(t)
	_ = o.RegisterGuest("guest-1", "Test Guest", []string{})

	task := &queue.Task{ID: "task-1", Prompt: "test"}
	_ = o.AddTask(task)
	_ = o.AssignTask("task-1", "guest-1")
	_ = o.AcknowledgeTask("task-1", "guest-1")
	_ = o.IncompleteTask("task-1", "guest-1", "settled without report_done")

	if err := o.CompleteTask("task-1", "guest-1", "late"); err != nil {
		t.Errorf("CompleteTask on INCOMPLETE should be idempotent, got: %v", err)
	}
	if err := o.FailTask("task-1", "guest-1", "late"); err != nil {
		t.Errorf("FailTask on INCOMPLETE should be idempotent, got: %v", err)
	}
	if err := o.CancelTask("task-1", "guest-1"); err != nil {
		t.Errorf("CancelTask on INCOMPLETE should be idempotent, got: %v", err)
	}

	task, _ = o.GetTask("task-1")
	if task.Status != queue.TaskStatusIncomplete {
		t.Errorf("expected INCOMPLETE to stick, got %s", task.Status)
	}
}

// TestIncompleteTask_RequeueRefused pins the deliberate choice that
// INCOMPLETE is terminal like the other end states: re-queueing it is an
// explicit operator action via a fresh task, not an automatic path.
func TestIncompleteTask_RequeueRefused(t *testing.T) {
	o := newTestOrchestrator(t)
	_ = o.RegisterGuest("guest-1", "Test Guest", []string{})

	task := &queue.Task{ID: "task-1", Prompt: "test"}
	_ = o.AddTask(task)
	_ = o.AssignTask("task-1", "guest-1")
	_ = o.AcknowledgeTask("task-1", "guest-1")
	_ = o.IncompleteTask("task-1", "guest-1", "out")

	if err := o.RequeueTask("task-1"); err == nil {
		t.Error("expected RequeueTask to refuse a terminal INCOMPLETE task")
	}
}

func TestIncompleteTaskObservesIncomplete(t *testing.T) {
	o, obs := wired(t)
	mustTask(t, o, "t1")
	mustAssign(t, o, "t1", "g1")
	if err := o.IncompleteTask("t1", "g1", "out"); err != nil {
		t.Fatalf("IncompleteTask: %v", err)
	}
	last := obs.last(t)
	if last.name != EventIncomplete {
		t.Fatalf("event = %s, want incomplete", last.name)
	}
	if math.IsNaN(last.seconds) || last.seconds < 0 {
		t.Errorf("duration seconds = %v, want a real non-negative duration", last.seconds)
	}
}

// TestIsTerminalStatusCoversIncomplete keeps the isTerminalStatus helper and
// the queue's enumeration honest: exactly the four end states are terminal.
func TestIsTerminalStatusCoversIncomplete(t *testing.T) {
	o := newTestOrchestrator(t)
	for _, tc := range []struct {
		status   queue.TaskStatus
		terminal bool
	}{
		{queue.TaskStatusPending, false},
		{queue.TaskStatusAssigned, false},
		{queue.TaskStatusRunning, false},
		{queue.TaskStatusCompleted, true},
		{queue.TaskStatusFailed, true},
		{queue.TaskStatusCancelled, true},
		{queue.TaskStatusIncomplete, true},
	} {
		if got := o.isTerminalStatus(tc.status); got != tc.terminal {
			t.Errorf("isTerminalStatus(%s) = %v, want %v", tc.status, got, tc.terminal)
		}
	}
}

// TestReconcileGuest_TerminalIncomplete releases a reconnecting guest that
// still points at an INCOMPLETE task: INCOMPLETE must be reconciled like
// the other terminal states, not fall through as if the task were pending.
func TestReconcileGuest_TerminalIncomplete(t *testing.T) {
	o := newTestOrchestrator(t)
	_ = o.RegisterGuest("guest-1", "Test Guest", []string{})

	task := &queue.Task{ID: "task-1", Prompt: "test"}
	_ = o.AddTask(task)
	_ = o.AssignTask("task-1", "guest-1")
	_ = o.AcknowledgeTask("task-1", "guest-1")
	task.Status = queue.TaskStatusIncomplete

	state := o.ReconcileGuest("guest-1")
	if state.Status != queue.TaskStatusIncomplete {
		t.Errorf("reconcile status = %s, want INCOMPLETE", state.Status)
	}
	guest, ok := o.GetGuest("guest-1")
	if !ok {
		t.Fatal("guest not found")
	}
	if guest.State != registry.GuestStateIdle || guest.TaskID != "" {
		t.Errorf("guest should be released: state=%s task=%q", guest.State, guest.TaskID)
	}
}
