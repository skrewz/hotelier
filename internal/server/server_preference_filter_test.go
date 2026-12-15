package server

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hotelier/pkg/queue"
	"hotelier/pkg/rpc"
)

// Task preference filter endpoint tests (issue #281). The endpoint is a
// write: POST sets or clears the live filter and echoes what is now in
// force. Reading the value back happens on GET /api/tasks, which carries it
// so any page can show what the queue is acting on (issue maitred#299) —
// the dashboard's #filter= fragment persists only what a field holds.

func postFilter(srv *Server, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/filter", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.HandleTaskFilter(w, req)
	return w
}

func TestHandleTaskFilter_SetAndClear(t *testing.T) {
	srv := newTestServer(t)

	w := postFilter(srv, `{"filter":"example-repo"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if got := srv.Orchestrator().PreferenceFilter(); got != "example-repo" {
		t.Fatalf("expected filter on the orchestrator, got %q", got)
	}
	var echoed map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &echoed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if echoed["filter"] != "example-repo" {
		t.Fatalf("expected the response to echo what is in force, got %v", echoed["filter"])
	}

	// An empty filter clears it (the UI's Clear button path).
	w = postFilter(srv, `{"filter":""}`)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if got := srv.Orchestrator().PreferenceFilter(); got != "" {
		t.Fatalf("expected cleared filter, got %q", got)
	}
}

// One operator action is one log line: the handler must not log alongside
// the queue.
func TestHandleTaskFilter_LogsOnce(t *testing.T) {
	srv := newTestServer(t)

	var logBuf bytes.Buffer
	out := srv.log.Writer()
	srv.log.SetOutput(&logBuf)
	w := postFilter(srv, `{"filter":"widget"}`)
	srv.log.SetOutput(out)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if n := strings.Count(logBuf.String(), "preference filter"); n != 1 {
		t.Fatalf("expected one log line for one set, got %d:\n%s", n, logBuf.String())
	}
}

// The preference filter is the first global, persistent scheduler control,
// so a browser request to it must come from this server's own origin: a
// cross-origin form post needs no CORS preflight and json.Decoder ignores
// the content type, so without this check any page an operator visited
// could bend or reset the drain order (CSRF). Non-browser clients send no
// fetch metadata and are unaffected — the endpoint stays unauthenticated,
// as every route here is.
func TestHandleTaskFilter_RejectsCrossSiteRequests(t *testing.T) {
	srv := newTestServer(t)

	for _, tc := range []struct {
		name   string
		origin string
		sfs    string
		xfp    string
		tls    bool
		wantOK bool
	}{
		{"hostile origin", "https://evil.example", "", "", false, false},
		{"undeclarable origin", "null", "", "", false, false},
		{"cross-site fetch metadata", "", "cross-site", "", false, false},
		{"same-origin origin", "http://example.com", "", "", false, true},
		{"same-origin fetch metadata", "", "same-origin", "", false, true},
		{"no fetch metadata (non-browser client)", "", "", "", false, true},
		// "Site" in fetch-metadata terms is scheme-blind, so a same-host
		// origin differing in scheme must not pass on the host match alone.
		{"https origin over plain http", "https://example.com", "", "", false, false},
		{"http origin on a TLS request", "http://example.com", "", "", true, false},
		// The TLS-terminating-edge case: X-Forwarded-Proto states the
		// client-facing scheme, and the Origin must agree with it.
		{"https origin behind a TLS edge", "https://example.com", "", "https", false, true},
		{"http origin behind a TLS edge", "http://example.com", "", "https", false, false},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/tasks/filter", strings.NewReader(`{"filter":"widget"}`))
		if tc.origin != "" {
			req.Header.Set("Origin", tc.origin)
		}
		if tc.sfs != "" {
			req.Header.Set("Sec-Fetch-Site", tc.sfs)
		}
		if tc.xfp != "" {
			req.Header.Set("X-Forwarded-Proto", tc.xfp)
		}
		if tc.tls {
			req.TLS = &tls.ConnectionState{}
		}
		w := httptest.NewRecorder()
		srv.HandleTaskFilter(w, req)

		want := http.StatusOK
		if !tc.wantOK {
			want = http.StatusForbidden
			if got := srv.Orchestrator().PreferenceFilter(); got != "" {
				t.Fatalf("%s: rejected request changed the filter: %q", tc.name, got)
			}
		}
		if w.Code != want {
			t.Fatalf("%s: expected %d, got %d: %s", tc.name, want, w.Code, w.Body.String())
		}
		srv.Orchestrator().SetPreferenceFilter("")
	}
}

func TestHandleTaskFilter_RejectsBadInput(t *testing.T) {
	srv := newTestServer(t)

	for _, body := range []string{"", "not json", `{}`, `{"filter":42}`} {
		w := postFilter(srv, body)
		if w.Code != http.StatusBadRequest {
			t.Errorf("body %q: expected 400, got %d", body, w.Code)
		}
	}
	if got := srv.Orchestrator().PreferenceFilter(); got != "" {
		t.Errorf("rejected input changed the filter: %q", got)
	}

	w := postFilter(srv, `{"filter":"keep"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("setup failed: %d", w.Code)
	}
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		req := httptest.NewRequest(method, "/api/tasks/filter", nil)
		w = httptest.NewRecorder()
		srv.HandleTaskFilter(w, req)
		if w.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s: expected 405, got %d", method, w.Code)
		}
	}
	if got := srv.Orchestrator().PreferenceFilter(); got != "keep" {
		t.Errorf("unsupported method changed the filter: %q", got)
	}
}

// The filter is a fragment of a repository name or title, so a value past
// the bound is not a mistake but an attack: it must be refused, not stored
// in the queue and repeated into the log.
func TestHandleTaskFilter_RejectsOverlongFilter(t *testing.T) {
	srv := newTestServer(t)

	if w := postFilter(srv, `{"filter":"keep"}`); w.Code != http.StatusOK {
		t.Fatalf("setup failed: %d", w.Code)
	}

	body, err := json.Marshal(map[string]string{"filter": strings.Repeat("x", maxPreferenceFilterLen+1)})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if w := postFilter(srv, string(body)); w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for an over-long filter, got %d", w.Code)
	}
	if got := srv.Orchestrator().PreferenceFilter(); got != "keep" {
		t.Fatalf("rejected filter changed the queue: %q", got)
	}

	// The bound counts the filter text, not the JSON envelope around it.
	body, err = json.Marshal(map[string]string{"filter": strings.Repeat("y", maxPreferenceFilterLen)})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if w := postFilter(srv, string(body)); w.Code != http.StatusOK {
		t.Fatalf("expected a filter at the bound to be accepted, got %d", w.Code)
	}
	if got := srv.Orchestrator().PreferenceFilter(); got != strings.Repeat("y", maxPreferenceFilterLen) {
		t.Fatalf("expected the filter at the bound to stand, got %q", got)
	}
}

func TestHandleGetTasks_PendingOrderFollowsFilter(t *testing.T) {
	srv := newTestServer(t)

	mk := func(id, title, repo string, when time.Time) {
		task := &queue.Task{ID: id, Prompt: "x", Title: title, RepoRef: repo, CreatedAt: when}
		if err := srv.TaskQueue().Restore(task); err != nil {
			t.Fatalf("Restore %s: %v", id, err)
		}
	}
	base := time.Now().Add(-time.Hour)
	mk("plain", "Unrelated", "https://example.com/other.git", base)
	mk("hit", "Widget polish", "https://example.com/org/example-repo.git", base.Add(time.Minute))

	if w := postFilter(srv, `{"filter":"widget"}`); w.Code != http.StatusOK {
		t.Fatalf("set filter: %d %s", w.Code, w.Body.String())
	}

	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	w := httptest.NewRecorder()
	srv.HandleTasks(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("list tasks: %d %s", w.Code, w.Body.String())
	}
	var list struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil {
		t.Fatalf("unmarshal list: %v", err)
	}
	if len(list.Tasks) != 2 || list.Tasks[0].ID != "hit" {
		t.Fatalf("expected the preference-matched task first, got %v", list.Tasks)
	}
}

// The dashboard's filter element must say what the backend is applying even
// on a page that never submitted it, so the live value rides the response
// every page already polls (issue maitred#299).
func TestHandleGetTasks_CarriesPreferenceFilter(t *testing.T) {
	srv := newTestServer(t)

	if got := getTasksPreferenceFilter(t, srv); got != "" {
		t.Fatalf("expected no filter before one is set, got %q", got)
	}
	if w := postFilter(srv, `{"filter":"widget"}`); w.Code != http.StatusOK {
		t.Fatalf("set filter: %d %s", w.Code, w.Body.String())
	}
	if got := getTasksPreferenceFilter(t, srv); got != "widget" {
		t.Fatalf("expected the live filter on the task list, got %q", got)
	}
	if w := postFilter(srv, `{"filter":""}`); w.Code != http.StatusOK {
		t.Fatalf("clear filter: %d %s", w.Code, w.Body.String())
	}
	if got := getTasksPreferenceFilter(t, srv); got != "" {
		t.Fatalf("expected the cleared filter on the task list, got %q", got)
	}
}

// An open dashboard shows the filter the queue is acting on, so when one
// client changes it interactively every other client must hear of it at
// once rather than on its next poll (issue #316). The settled value rides a
// browser-role notification, the same channel task.updated travels on.
func TestHandleTaskFilter_BroadcastsToBrowsers(t *testing.T) {
	srv := newTestServer(t)
	hub := srv.Hub()
	go hub.Run()

	browser := rpc.NewTestConnection("browser-conn-filter", hub)
	hub.Register(browser)
	hub.SetConnectionRole("browser-conn-filter", rpc.ConnectionRoleBrowser)
	guest := rpc.NewTestConnection("guest-conn-filter", hub)
	hub.Register(guest)
	hub.SetConnectionRole("guest-conn-filter", rpc.ConnectionRoleGuest)
	time.Sleep(10 * time.Millisecond)

	if w := postFilter(srv, `{"filter":"  widget  "}`); w.Code != http.StatusOK {
		t.Fatalf("set filter: %d %s", w.Code, w.Body.String())
	}
	// The notification carries what is in force — the trimmed value — so a
	// receiving page has nothing left to normalise.
	if msg := recvNotification(t, browser); msg == nil {
		t.Fatal("expected the browser connection to hear of the set")
	} else if msg["method"] != "prefFilter.updated" || msg["params"].(map[string]interface{})["filter"] != "widget" {
		t.Fatalf("expected prefFilter.updated carrying the trimmed filter, got %v", msg)
	}
	if msg := recvNotification(t, guest); msg != nil {
		t.Fatalf("expected no notification on a guest connection, got %v", msg)
	}

	// Clearing is a change too: the element must blank on the other pages
	// rather than naming a filter the queue no longer holds.
	if w := postFilter(srv, `{"filter":""}`); w.Code != http.StatusOK {
		t.Fatalf("clear filter: %d %s", w.Code, w.Body.String())
	}
	if msg := recvNotification(t, browser); msg == nil {
		t.Fatal("expected the browser connection to hear of the clear")
	} else if msg["params"].(map[string]interface{})["filter"] != "" {
		t.Fatalf("expected the clear to broadcast the empty filter, got %v", msg)
	}
}

// A write that never reached the queue must not be announced alongside it.
func TestHandleTaskFilter_RejectedWritesBroadcastNothing(t *testing.T) {
	srv := newTestServer(t)
	hub := srv.Hub()
	go hub.Run()

	browser := rpc.NewTestConnection("browser-conn-reject", hub)
	hub.Register(browser)
	hub.SetConnectionRole("browser-conn-reject", rpc.ConnectionRoleBrowser)
	time.Sleep(10 * time.Millisecond)

	for _, body := range []string{"not json", `{"filter":42}`} {
		if w := postFilter(srv, body); w.Code != http.StatusBadRequest {
			t.Fatalf("body %q: expected 400, got %d", body, w.Code)
		}
		if msg := recvNotification(t, browser); msg != nil {
			t.Fatalf("rejected body %q broadcast %v", body, msg)
		}
	}

	req := httptest.NewRequest(http.MethodPost, "/api/tasks/filter", strings.NewReader(`{"filter":"widget"}`))
	req.Header.Set("Origin", "https://evil.example")
	w := httptest.NewRecorder()
	srv.HandleTaskFilter(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", w.Code)
	}
	if msg := recvNotification(t, browser); msg != nil {
		t.Fatalf("rejected cross-site write broadcast %v", msg)
	}
}

func getTasksPreferenceFilter(t *testing.T, srv *Server) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	w := httptest.NewRecorder()
	srv.HandleTasks(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("list tasks: %d %s", w.Code, w.Body.String())
	}
	var payload struct {
		PreferenceFilter *string `json:"preference_filter"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal list: %v", err)
	}
	if payload.PreferenceFilter == nil {
		t.Fatalf("expected a preference_filter key on the task list, got %s", w.Body.String())
	}
	return *payload.PreferenceFilter
}

// recvNotification reads the next message the hub queued for a test
// connection, answering nil when none arrives within a short bound. A
// notification is a notification: it must carry no id.
func recvNotification(t *testing.T, conn *rpc.Connection) map[string]interface{} {
	t.Helper()
	deadline := time.After(500 * time.Millisecond)
	for {
		if data, ok := conn.Recv(); ok {
			var msg map[string]interface{}
			if err := json.Unmarshal(data, &msg); err != nil {
				t.Fatalf("unmarshal notification: %v", err)
			}
			if _, isResponse := msg["id"]; isResponse {
				continue
			}
			return msg
		}
		select {
		case <-deadline:
			return nil
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestTryAssignTask_PrefersPreferenceMatch(t *testing.T) {
	srv := newTestServer(t)
	hub := srv.Hub()
	go hub.Run()

	srv.Registry().Register("g1", "G1", nil)
	conn := rpc.NewTestConnection("conn-g1", hub)
	hub.Register(conn)
	hub.RegisterGuestConnection("g1", "conn-g1")
	time.Sleep(10 * time.Millisecond)

	base := time.Now().Add(-time.Hour)
	older := &queue.Task{ID: "older", Prompt: "unrelated", CreatedAt: base}
	matcher := &queue.Task{ID: "matcher", Title: "Widget polish", CreatedAt: base.Add(time.Minute)}
	if err := srv.TaskQueue().Restore(older); err != nil {
		t.Fatalf("Restore older: %v", err)
	}
	if err := srv.TaskQueue().Restore(matcher); err != nil {
		t.Fatalf("Restore matcher: %v", err)
	}

	if w := postFilter(srv, `{"filter":"widget"}`); w.Code != http.StatusOK {
		t.Fatalf("set filter: %d", w.Code)
	}

	// There is no WebSocket connection behind this test guest, so the
	// assignment is recorded and then pushed back to the queue when the
	// push fails. What is under test is the *pick*: the assignment log
	// line names the task tryAssignTask chose. The orchestrator logs
	// through the same logger as the server, so redirecting its output
	// captures the pick.
	var logBuf bytes.Buffer
	out := srv.log.Writer()
	srv.log.SetOutput(&logBuf)

	srv.tryAssignTask("g1")

	srv.log.SetOutput(out)

	matched, ok := srv.TaskQueue().Get("matcher")
	if !ok || matched.Status != queue.TaskStatusAssigned {
		t.Fatalf("expected the matching task to be assigned, got %v (found: %v) log:\n%s", matched, ok, logBuf.String())
	}
	if task, _ := srv.TaskQueue().Get("older"); task.Status != queue.TaskStatusPending {
		t.Fatalf("expected the non-matching task to stay pending, got %s", task.Status)
	}
}
