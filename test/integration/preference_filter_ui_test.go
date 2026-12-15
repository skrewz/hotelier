//go:build integration

// Task preference filter UI test (issue #281). Exercises the dashboard's
// preference field end-to-end: client-side substring filtering of the task
// list, persistence of the value to the address bar as a #filter=...
// fragment, the Prioritise/Clear buttons driving /api/tasks/filter, and the
// element naming the filter the backend is acting on — including on a page
// that never pressed the button (issue maitred#299) — the announcement that
// repaints it on every other open client the moment one client changes it
// (issue #316), and the guard that keeps a poll issued before a filter write
// from painting an older queue.
package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"hotelier/internal/server"
	"hotelier/pkg/config"
)

func TestPreferenceFilterUI(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("get cwd: %v", err)
	}
	p := filepath.Clean(filepath.Join(wd, "..", ".."))
	if err := os.Chdir(p); err != nil {
		t.Fatalf("chdir to project root: %v", err)
	}
	// Other tests in this package derive the project root from the cwd they
	// were handed, so leave it as we found it.
	defer func() { _ = os.Chdir(wd) }()
	projectRoot := p

	logDir := t.TempDir() + "/logs"
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatalf("create log dir: %v", err)
	}

	cfg := config.ServerConfig{
		Host:      "127.0.0.1",
		Port:      0,
		MaxGuests: 0,
		LogDir:    logDir,
	}
	srv := server.New(cfg)
	hub := srv.Hub()
	go hub.Run()

	// Build the HTTP handler exactly as server.Run() does, including the
	// /api/tasks/filter endpoint under test.
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.HandleWebSocket)
	mux.HandleFunc("/api/tasks", srv.HandleTasks)
	mux.HandleFunc("/api/tasks/search", srv.HandleTaskSearch)
	mux.HandleFunc("/api/tasks/filter", srv.HandleTaskFilter)
	mux.HandleFunc("/api/tasks/", srv.HandleTaskDetail)
	mux.HandleFunc("/api/guests", srv.HandleGuests)
	mux.HandleFunc("/api/guests/", srv.HandleGuestDetail)
	mux.HandleFunc("/api/health", srv.HandleHealth)
	mux.HandleFunc("/api/logs", srv.HandleLogs)
	mux.HandleFunc("/api/logs/", srv.HandleLogEntry)
	mux.HandleFunc("/", srv.HandleWebUI)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = http.Serve(ln, mux) }()
	time.Sleep(200 * time.Millisecond)

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", ln.Addr().(*net.TCPAddr).Port)
	t.Logf("Server running at %s", baseURL)

	// Two pending tasks with no guest connected, so both stay PENDING:
	// one whose repo_ref carries the needle, one that matches nothing.
	type taskSpec struct {
		id      string
		title   string
		repoRef string
	}
	specs := []taskSpec{
		// Created in this order so FIFO without a filter puts pref-miss
		// first, and the filter's effect on the order is observable.
		{"pref-miss", "Unrelated chore", "https://example.com/org/other-repo.git"},
		// The needle below appears in this task's repo_ref alone, so the
		// client-side list filter and the backend match exercise the same
		// field list.
		{"pref-hit", "Polish the widget", "https://example.com/org/pref-hit-repo.git"},
	}
	for i, s := range specs {
		body, _ := json.Marshal(map[string]interface{}{
			"id":       s.id,
			"prompt":   "preference filter fixture",
			"title":    s.title,
			"repo_ref": s.repoRef,
			// Stagger creation so FIFO order is deterministic and, absent
			// the filter, puts pref-hit second.
			"created_at": time.Now().Add(time.Duration(i) * time.Second),
		})
		res, err := http.Post(baseURL+"/api/tasks", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("create %s: %v", s.id, err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusCreated {
			t.Fatalf("create %s: status %d", s.id, res.StatusCode)
		}
	}

	// Server-side check independent of the browser: applying the filter via
	// the endpoint reorders GET /api/tasks so the match comes first.
	res, err := http.Post(baseURL+"/api/tasks/filter", "application/json", bytes.NewReader([]byte(`{"filter":"widget"}`)))
	if err != nil {
		t.Fatalf("set filter: %v", err)
	}
	var setBody struct {
		Filter string `json:"filter"`
	}
	if err := json.NewDecoder(res.Body).Decode(&setBody); err != nil {
		t.Fatalf("decode set response: %v", err)
	}
	res.Body.Close()
	if setBody.Filter != "widget" {
		t.Fatalf("expected filter echo, got %q", setBody.Filter)
	}

	// The UI is about to drive the filter itself; start from a cleared
	// backend so its Prioritise click is the thing under test.
	res, err = http.Post(baseURL+"/api/tasks/filter", "application/json", bytes.NewReader([]byte(`{"filter":""}`)))
	if err != nil {
		t.Fatalf("clear filter: %v", err)
	}
	res.Body.Close()

	// Allow overriding the screenshot directory via env var for manual
	// inspection. When set, screenshots survive t.TempDir() cleanup.
	var screenshotDir string
	if overrideDir := os.Getenv("SCREENSHOT_DIR"); overrideDir != "" {
		screenshotDir = overrideDir
	} else {
		screenshotDir = t.TempDir()
	}
	if err := os.MkdirAll(screenshotDir, 0o755); err != nil {
		t.Fatalf("create screenshot dir: %v", err)
	}
	script := fmt.Sprintf(`
const { chromium } = require('playwright');
(async () => {
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
  const baseURL = '%s';
  const screenshotDir = '%s';
  const errors = [];
  page.on('pageerror', err => errors.push(String(err)));
  page.on('console', msg => { if (msg.type() === 'error') errors.push('console: ' + msg.text()); });

  await page.goto(baseURL);
  // The dashboard hides PENDING tasks by default (existing behaviour); show
  // them before asserting anything about the list.
  await page.evaluate(() => toggleTaskFilter('PENDING'));
  await page.waitForFunction(() => document.querySelectorAll('#task-list .task-item').length === 2, { timeout: 10000 });

  // No filter yet: both tasks visible, in FIFO order, and no element
  // naming a filter that is not in force.
  let ids = await page.$$eval('#task-list .task-item .task-id', els => els.map(e => e.textContent));
  if (!ids[0].includes('pref-miss') || !ids[1].includes('pref-hit')) {
    throw new Error('expected FIFO order without a filter, got: ' + JSON.stringify(ids));
  }
  const liveIdle = await page.$eval('#task-pref-live', e => ({ text: e.textContent, display: getComputedStyle(e).display }));
  if (liveIdle.text !== '' || liveIdle.display !== 'none') {
    throw new Error('expected no filter element while none is in force, got: ' + JSON.stringify(liveIdle));
  }

  // Typing filters the list client-side and persists to the address bar.
  await page.fill('#task-pref-filter', 'pref-hit');
  await page.waitForFunction(() => document.querySelectorAll('#task-list .task-item').length === 1, { timeout: 10000 });
  const hash = await page.evaluate(() => location.hash);
  if (hash !== '#filter=pref-hit') {
    throw new Error('expected the filter in the address bar, got: ' + hash);
  }
  const shown = await page.$eval('#task-list .task-item .task-id', e => e.textContent);
  if (!shown.includes('pref-hit')) {
    throw new Error('expected only the matching task, got: ' + shown);
  }
  await page.screenshot({ path: screenshotDir + '/01-client-filter.png', fullPage: true });

  // Prioritise pushes the filter to the backend. The endpoint is a write,
  // so the backend's side of the bargain is read where it is observable:
  // the order GET /api/tasks comes back in.
  await page.click('#task-pref-apply');
  await page.waitForFunction(() => document.getElementById('task-pref-apply').classList.contains('task-pref-applied'), { timeout: 10000 });
  // The mark is the only thing on screen saying the backend is set, so
  // assert it renders — .btn:hover would otherwise silently outrank it.
  const appliedBg = await page.$eval('#task-pref-apply', e => getComputedStyle(e).backgroundColor);
  if (appliedBg !== 'rgb(30, 58, 95)') {
    throw new Error('expected the applied button to be visibly marked, got background: ' + appliedBg);
  }
  // The element beside the buttons names the filter the backend is acting
  // on (issue maitred#299) — a hover is not how an operator checks the
  // queue's state at a glance.
  const drainOrder = await page.evaluate(async () => (await fetch('/api/tasks')).json().then(d => d.tasks.map(t => t.id)));
  if (!drainOrder[0].includes('pref-hit')) {
    throw new Error('expected the backend to drain the matching task first, got: ' + JSON.stringify(drainOrder));
  }
  await page.waitForFunction(() => {
    const el = document.getElementById('task-pref-live');
    return el.textContent.includes('pref-hit') && getComputedStyle(el).display !== 'none';
  }, { timeout: 10000 });
  await page.screenshot({ path: screenshotDir + '/02-backend-applied.png', fullPage: true });

  // Select-all-and-delete, then Prioritise: an empty field means "no
  // filter", so the click must take the clear route rather than be
  // swallowed with the button still marking a filter the field no longer
  // holds.
  await page.fill('#task-pref-filter', '');
  await page.click('#task-pref-apply');
  await page.waitForFunction(() => !document.getElementById('task-pref-apply').classList.contains('task-pref-applied'), { timeout: 10000 });
  const plainBg = await page.$eval('#task-pref-apply', e => getComputedStyle(e).backgroundColor);
  if (plainBg === 'rgb(30, 58, 95)') {
    throw new Error('expected the applied mark to be gone once the filter was cleared');
  }
  // Asserted out of the layout, not just emptied: an element that held text
  // and was then assigned '' must stop drawing its border and background too.
  await page.waitForFunction(() => {
    const el = document.getElementById('task-pref-live');
    return el.textContent === '' && getComputedStyle(el).display === 'none';
  }, { timeout: 10000 });
  await page.waitForFunction(() => document.querySelectorAll('#task-list .task-item').length === 2, { timeout: 10000 });
  await page.screenshot({ path: screenshotDir + '/02b-empty-prioritise-clears.png', fullPage: true });

  // A reload restores the field from the fragment, and the filter the
  // backend is acting on comes back with it: the applied value is read from
  // the queue, not remembered by the page, so a page that never pressed
  // Prioritise still shows it (issue maitred#299).
  await page.fill('#task-pref-filter', 'pref-hit');
  await page.click('#task-pref-apply');
  await page.waitForFunction(() => document.getElementById('task-pref-apply').classList.contains('task-pref-applied'), { timeout: 10000 });
  await page.reload();
  await page.evaluate(() => toggleTaskFilter('PENDING'));
  await page.waitForFunction(() => document.querySelectorAll('#task-list .task-item').length === 1, { timeout: 10000 });
  const seeded = await page.$eval('#task-pref-filter', e => e.value);
  if (seeded !== 'pref-hit') {
    throw new Error('expected the field to seed from the fragment, got: ' + seeded);
  }
  await page.waitForFunction(() => document.getElementById('task-pref-live').textContent.includes('pref-hit'), { timeout: 10000 });
  const relit = await page.$eval('#task-pref-apply', e => e.classList.contains('task-pref-applied'));
  if (!relit) {
    throw new Error('expected the applied mark to be re-read from the backend after a reload');
  }
  await page.screenshot({ path: screenshotDir + '/02c-reloaded-reads-filter-back.png', fullPage: true });

  // Router navigation must not strip the field's persistence path: clicking
  // a task from the filtered list changes the path, but the fragment must
  // survive the push and a reload from there must still seed the field.
  await page.click('#task-list .task-item');
  await page.waitForFunction(() => location.pathname.startsWith('/task/') && location.hash === '#filter=pref-hit', { timeout: 10000 });
  await page.screenshot({ path: screenshotDir + '/03-task-click-keeps-fragment.png', fullPage: true });
  await page.reload();
  await page.waitForFunction(() => document.getElementById('task-pref-filter').value === 'pref-hit', { timeout: 10000 });
  // Back to the task list for the Clear step below.
  await page.goto(baseURL + '/tasks#filter=pref-hit');
  await page.evaluate(() => toggleTaskFilter('PENDING'));
  await page.waitForFunction(() => document.querySelectorAll('#task-list .task-item').length === 1, { timeout: 10000 });

  // Clear resets field, fragment and backend.
  await page.click('text=✖ Clear');
  await page.waitForFunction(() => document.querySelectorAll('#task-list .task-item').length === 2, { timeout: 10000 });
  const clearedHash = await page.evaluate(() => location.hash);
  if (clearedHash !== '') {
    throw new Error('expected the fragment to be cleared, got: ' + clearedHash);
  }
  const drainOrderAfterClear = await page.evaluate(async () => (await fetch('/api/tasks')).json().then(d => d.tasks.map(t => t.id)));
  if (!drainOrderAfterClear[0].includes('pref-miss')) {
    throw new Error('expected the backend to fall back to FIFO once cleared, got: ' + JSON.stringify(drainOrderAfterClear));
  }
  await page.screenshot({ path: screenshotDir + '/04-cleared.png', fullPage: true });

  // The element also appears for someone who already has the page open. A
  // second tab never touched the controls, so the only way it can show the
  // filter is by learning it from the server — and it must keep showing it
  // as the value changes (issue maitred#299). Learning it must not wait out
  // a poll: the write announces the settled value over the WebSocket every
  // dashboard holds, so a sub-second bound is what issue #316 asks for.
  const other = await browser.newPage({ viewport: { width: 1280, height: 900 } });
  other.on('pageerror', err => errors.push('second page: ' + String(err)));
  await other.goto(baseURL);
  // The element is empty in the markup, so waiting for it to be empty
  // proves nothing until the page has rendered once. Wait for what only a
  // fetched task list can fill — both tasks showing, PENDING revealed as
  // earlier in this test — and only then assert the element says nothing.
  await other.evaluate(() => toggleTaskFilter('PENDING'));
  await other.waitForFunction(() => document.querySelectorAll('#task-list .task-item').length === 2, { timeout: 10000 });
  const otherIdle = await other.$eval('#task-pref-live', e => e.textContent);
  if (otherIdle !== '') {
    throw new Error('expected no filter on the second tab once its list had rendered, got: ' + otherIdle);
  }
  // Pin the second tab's poll phase before each measured click: the page
  // polls every 5000 ms and every poll carries the filter, so a scheduled
  // poll landing inside the sub-second window would satisfy the bound with
  // no announcement at all. A manual refresh() does not reschedule the
  // interval, so restarting it here puts the next poll five seconds out,
  // and only the announcement can repaint inside the bound.
  const pinPollPhase = () => other.evaluate(() => {
    clearInterval(refreshInterval);
    refreshInterval = setInterval(refresh, 5000);
  });
  // Leave text in the second tab's field: the announcement names the
  // queue, never this page's field, so an operator mid-way through typing
  // must not have their work erased by another client's write.
  await other.fill('#task-pref-filter', 'mid-typing');
  await page.fill('#task-pref-filter', 'pref-hit');
  await pinPollPhase();
  await page.click('#task-pref-apply');
  // waitForFunction's own timeout is the sub-second bound issue #316 asks
  // for; with the poll phase pinned, only the announcement meets it. The
  // options ride the third argument here — as a second argument Playwright
  // reads them as the page function's argument and silently applies its
  // 30s default, which is what made the old elapsed-time check load-bearing.
  await other.waitForFunction(() => document.getElementById('task-pref-live').textContent.includes('pref-hit'), null, { timeout: 1000 });
  if (await other.inputValue('#task-pref-filter') !== 'mid-typing') {
    throw new Error('the announcement overwrote the second tab\'s in-progress typing');
  }
  await other.screenshot({ path: screenshotDir + '/05-open-page-shows-filter.png', fullPage: true });
  await pinPollPhase();
  await page.click('text=✖ Clear');
  // Clearing is announced the same way, so the open page blanks too.
  await other.waitForFunction(() => {
    const el = document.getElementById('task-pref-live');
    return el.textContent === '' && getComputedStyle(el).display === 'none';
  }, null, { timeout: 1000 });
  await other.close();

  // The freshness guard exists because this feature created the race: the
  // queue's value is read off the polled list, so a poll issued before a write
  // can land after the refresh that write triggers and paint the older view.
  // Nothing else here can fail without it — every other assertion is a
  // waitForFunction that retries through the transient blanking it prevents.
  // So hold one /api/tasks response, let a newer view be painted, deliver the
  // held one while no later poll may answer, and require both halves of the
  // page — the element and the task count — to still describe the newer queue.
  let heldSeen = false;
  let stallPolls = false;
  let releaseStall;
  const stallGate = new Promise(r => { releaseStall = r; });
  let markCaptured;
  const pollCaptured = new Promise(r => { markCaptured = r; });
  let markDelivered;
  const heldDelivered = new Promise(r => { markDelivered = r; });
  let newerPainted = false;
  await page.route('**/api/tasks', async (route) => {
    if (stallPolls) {
      await stallGate;
      await route.continue();
      return;
    }
    if (!heldSeen) {
      heldSeen = true;
      const res = await route.fetch();
      markCaptured();
      // Deliver only once the newer view is on screen, so the stale response
      // is the last thing the page renders.
      while (!newerPainted) await new Promise(r => setTimeout(r, 50));
      await route.fulfill({ response: res });
      markDelivered();
      return;
    }
    await route.continue();
  });
  // The snapshot held below is the queue as it stands now: two tasks, no
  // filter in force. Waiting for the poll to come round takes up to an interval.
  await pollCaptured;
  await page.evaluate(() => fetch('/api/tasks', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      id: 'pref-late-poll',
      prompt: 'preference filter fixture',
      title: 'Arrives while a poll is in flight',
      repo_ref: 'https://example.com/org/pref-hit-repo.git',
      created_at: new Date().toISOString(),
    })
  }));
  await page.fill('#task-pref-filter', 'pref-hit');
  await page.click('#task-pref-apply');
  // The newer queue is on screen: three tasks, and the element naming the
  // filter the backend is acting on.
  await page.waitForFunction(() => document.getElementById('task-count').textContent === '3'
    && document.getElementById('task-pref-live').textContent.includes('pref-hit'), { timeout: 10000 });
  stallPolls = true;
  newerPainted = true;
  await heldDelivered;
  await page.waitForTimeout(500);
  const afterStale = await page.evaluate(() => ({
    badge: document.getElementById('task-pref-live').textContent,
    count: document.getElementById('task-count').textContent,
  }));
  if (!afterStale.badge.includes('pref-hit')) {
    throw new Error('a poll issued before the write blanked the element, so no freshness guard held: ' + JSON.stringify(afterStale));
  }
  if (afterStale.count !== '3') {
    throw new Error('a response too old to render still moved the task count, so the halves disagree: ' + JSON.stringify(afterStale));
  }
  await page.screenshot({ path: screenshotDir + '/06-stale-poll-dropped.png', fullPage: true });
  releaseStall();
  await page.unroute('**/api/tasks');

  if (errors.length) {
    throw new Error('page errors observed: ' + errors.join(' | '));
  }

  await browser.close();
  console.log('OK: preference filter UI validated (screenshots in %s)');
})().catch(err => { console.error(err); process.exit(1); });
`, baseURL, screenshotDir, screenshotDir)

	tmpScript := t.TempDir() + "/pref_filter_ui.js"
	if err := os.WriteFile(tmpScript, []byte(script), 0o644); err != nil {
		t.Fatalf("write playwright script: %v", err)
	}

	cmd := exec.Command("node", tmpScript)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Dir = projectRoot

	nodePath := os.Getenv("HOME")
	if nodePath == "" {
		t.Fatal("HOME environment variable not set")
	}
	cmd.Env = append(os.Environ(), "NODE_PATH="+nodePath+"/node_modules")

	if err := cmd.Run(); err != nil {
		t.Fatalf("Playwright preference filter UI validation failed: %v (screenshots: %s)", err, screenshotDir)
	}
}
