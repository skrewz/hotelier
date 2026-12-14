package server

import (
	"context"
	"encoding/json"
	"testing"

	"hotelier/pkg/queue"
	"hotelier/pkg/rpc"
)

// handleGuestResult routing for issue #312: a successful report counts as
// COMPLETED only when the guest says the agent called report_done; a run
// that settled without the call is recorded as INCOMPLETE.

func reportResultWithFlag(t *testing.T, srv *Server, taskID string, success, reportDone bool, includeFlag bool) *rpc.RPCError {
	t.Helper()
	payload := map[string]interface{}{"task_id": taskID, "success": success, "output": "the output"}
	if includeFlag {
		payload["report_done"] = reportDone
	}
	params, _ := json.Marshal(payload)
	_, rpcErr := srv.handleGuestResult(rpc.ContextWithConnection(context.Background(), "conn-guest-a"), params)
	return rpcErr
}

func runningTaskForReporter(t *testing.T, srv *Server) {
	t.Helper()
	task := addAssignedTask(t, srv, "task-x", "guest-a")
	if err := srv.TaskQueue().Start(task.ID); err != nil {
		t.Fatalf("start: %v", err)
	}
}

func statusAfterResult(t *testing.T, srv *Server) queue.TaskStatus {
	t.Helper()
	got, ok := srv.Orchestrator().GetTask("task-x")
	if !ok {
		t.Fatal("task-x vanished")
	}
	return got.Status
}

func TestGuestResult_SuccessWithReportDone_Completes(t *testing.T) {
	srv := newTestServer(t)
	connectTestGuest(t, srv, "guest-a")
	runningTaskForReporter(t, srv)

	if rpcErr := reportResultWithFlag(t, srv, "task-x", true, true, true); rpcErr != nil {
		t.Fatalf("report: %v", rpcErr)
	}
	if got := statusAfterResult(t, srv); got != queue.TaskStatusCompleted {
		t.Errorf("status = %s, want COMPLETED", got)
	}
}

func TestGuestResult_SuccessWithoutReportDone_IsIncomplete(t *testing.T) {
	srv := newTestServer(t)
	connectTestGuest(t, srv, "guest-a")
	runningTaskForReporter(t, srv)

	if rpcErr := reportResultWithFlag(t, srv, "task-x", true, false, true); rpcErr != nil {
		t.Fatalf("report: %v", rpcErr)
	}
	got := statusAfterResult(t, srv)
	if got != queue.TaskStatusIncomplete {
		t.Errorf("status = %s, want INCOMPLETE", got)
	}
	if task, _ := srv.Orchestrator().GetTask("task-x"); task.Result != "the output" {
		t.Errorf("incomplete report should still store the output, got %q", task.Result)
	}
}

// TestGuestResult_SuccessWithoutReportDoneField_IsIncomplete pins the
// wire-compat reading: a report that omits the field entirely cannot
// claim the agent declared done, so it lands in INCOMPLETE too.
func TestGuestResult_SuccessWithoutReportDoneField_IsIncomplete(t *testing.T) {
	srv := newTestServer(t)
	connectTestGuest(t, srv, "guest-a")
	runningTaskForReporter(t, srv)

	if rpcErr := reportResultWithFlag(t, srv, "task-x", true, false, false); rpcErr != nil {
		t.Fatalf("report: %v", rpcErr)
	}
	if got := statusAfterResult(t, srv); got != queue.TaskStatusIncomplete {
		t.Errorf("status = %s, want INCOMPLETE", got)
	}
}

func TestGuestResult_FailureWithReportDone_Fails(t *testing.T) {
	srv := newTestServer(t)
	connectTestGuest(t, srv, "guest-a")
	runningTaskForReporter(t, srv)

	if rpcErr := reportResultWithFlag(t, srv, "task-x", false, true, true); rpcErr != nil {
		t.Fatalf("report: %v", rpcErr)
	}
	if got := statusAfterResult(t, srv); got != queue.TaskStatusFailed {
		t.Errorf("status = %s, want FAILED (failure outranks report_done)", got)
	}
}
