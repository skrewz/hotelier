package guest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"hotelier/pkg/fsutil"
	"hotelier/pkg/jail"
	"hotelier/pkg/logutil"
	"hotelier/pkg/persona"
	"hotelier/pkg/pi"
)

// PIHandler executes tasks using the pi AI guest via RPC subprocess.
type PIHandler struct {
	baseCWD string // original working directory, used for path resolution
	client  *pi.PiClient
	log     *log.Logger
	debug   bool
	// piExecPath is the resolved full path to the pi executable
	// ("" = resolve via PATH).
	piExecPath string
	// homeCopies is the set of home paths (relative to the guest home
	// directory) copied into every task's jail, from the guest config's
	// home_copies field (issue #201). Nil or empty keeps the jail's
	// built-in default set. Set at construction via SetHomeCopies.
	homeCopies []string
	// tags are the capabilities this guest advertises, from the guest
	// config's tags field. They decide the jail's uid map shape (issue
	// #306) — see jailNeedsRangeMap. Set at construction via SetTags before
	// any task runs, so task goroutines read them without a lock (like
	// homeCopies).
	tags    []string
	debugMu sync.Mutex
	mu      sync.Mutex
	// removeDir removes a directory tree: task cleanup, the startup sweep
	// and the stale destination cloneRepo moves into (issues #180, #301).
	// Set once at construction by NewPIHandlerDebug — every call site calls
	// it unconditionally, so a handler built directly in a test must set it.
	// Tests override it to simulate removal failures. It is read from task
	// goroutines without a lock, so a fixture must assign it before any task
	// starts and never while one runs.
	removeDir func(string) error
	// jailEnabled controls whether each task runs inside a namespace jail
	// (issue #51). It is always true when the handler is constructed via
	// NewPIHandler/NewPIHandlerDebug — jail isolation is unavoidable in
	// production. Tests that exercise non-jail code paths in environments
	// without unprivileged user namespaces may set it to false directly.
	jailEnabled bool
	// idleTimeout, idleCheckInterval and idleCeiling control the idle
	// watchdog in ExecuteTask (issue #300). Zero selects the production
	// defaults (defaultIdleTimeout / defaultIdleCheckInterval /
	// defaultIdleCeiling); tests shorten them so a silent period past the
	// window costs about a second.
	idleTimeout       time.Duration
	idleCheckInterval time.Duration
	idleCeiling       time.Duration
	// maxTaskNudges is the ceiling on nudge messages sent to a task's pi
	// session when a run settles without calling report_done (issue #313).
	// Its zero value disables nudging, leaving such a settle terminal
	// INCOMPLETE (issue #312); the production default of 5 lives in
	// config.DefaultGuestConfig and reaches the handler through
	// SetMaxTaskNudges before any task runs, so task goroutines read it
	// without a lock (like homeCopies).
	maxTaskNudges int
	// sendPrompt, when set, stands in for PiClient.Prompt for the prompts
	// ExecuteTask writes. Production leaves it nil and reaches the client;
	// tests override it to simulate a prompt that cannot be delivered — no
	// fake subprocess fails a write deterministically, because exec keeps
	// the pipe's read end open until Wait. Like removeDir it is set before
	// any task runs and read from task goroutines without a lock.
	sendPrompt func(context.Context, string) error
}

const (
	// defaultIdleTimeout is how long a task may emit no events with no tool
	// call in flight before the watchdog aborts it. It is not reachable from
	// configuration.
	defaultIdleTimeout = 10 * time.Minute
	// defaultIdleCheckInterval is how often the watchdog wakes to check.
	defaultIdleCheckInterval = 30 * time.Second
	// defaultIdleCeiling caps how long the watchdog may stay disarmed by
	// calls in flight. A call that never returns — one an untrusted prompt
	// steered the agent into, or an end event that never arrived — would
	// otherwise disarm the watchdog for the rest of the task, and a guest
	// whose task_timeout is 0 (the guest default, which attaches no task
	// deadline) has nothing else to fall back on. Four hours sits well past
	// any silent call worth keeping; where a longer task deadline is
	// configured, this ceiling fires first.
	defaultIdleCeiling = 4 * time.Hour
)

// nudgeMessage is the follow-up prompt sent to a session that settled
// without calling report_done (issue #313). It starts a new run in pi with
// the same conversation history.
const nudgeMessage = "Early task exit detected; if this task is completed, please use the `report_done` tool."

// NewPIHandler creates a new PIHandler.
func NewPIHandler(cwd string, provider, model, thinkingLevel string) *PIHandler {
	return NewPIHandlerDebug(cwd, provider, model, thinkingLevel, false)
}

// BaseCWD returns the original working directory set during construction.
func (h *PIHandler) BaseCWD() string {
	return h.baseCWD
}

// SetHomeCopies configures the home paths (relative to the guest home
// directory) copied into each task's namespace jail, from the guest
// config's home_copies field (issue #201). A nil or empty set keeps the
// jail's built-in default set. Entries must be non-empty relative paths
// without ".." components — the guest config is validated at load, and
// this method is called once at construction before any task runs.
func (h *PIHandler) SetHomeCopies(entries []string) {
	h.homeCopies = entries
}

// SetTags records the capabilities this guest advertises (the guest
// config's tags field). Like SetHomeCopies it is called once at
// construction, before any task runs: the jail's uid map shape reads them
// (issue #306).
func (h *PIHandler) SetTags(tags []string) {
	h.tags = tags
}

// SetMaxTaskNudges configures the ceiling on nudge messages sent to a
// task's pi session when a run settles without calling report_done (issue
// #313). 0 disables nudging: such a settle stays terminal INCOMPLETE
// (issue #312). A negative ceiling is clamped to 0 rather than taken as a
// ceiling that no settle can reach, which would fail the task on its first
// settle without sending a single nudge. Like SetHomeCopies it is called
// once at construction, before any task runs.
func (h *PIHandler) SetMaxTaskNudges(n int) {
	if n < 0 {
		n = 0
	}
	h.maxTaskNudges = n
}

// NewPIHandlerDebug creates a new PIHandler with optional RPC debug logging.
// When debug is true, all RPC communication is logged to stdout.
//
// The pi executable is resolved once at construction time so that every
// subsequent spawn (initial, restart, per-task reset) uses the same binary
// as the one that was available at guest startup. Without this, a restart
// re-resolves "pi" via PATH and can fail with 'executable file not found in
// $PATH' even though the initial spawn succeeded. See issue #33.
func NewPIHandlerDebug(cwd string, provider, model, thinkingLevel string, debug bool) *PIHandler {
	logger := log.New(os.Stdout, "[pi-handler] ", log.LstdFlags)

	// Resolve the pi executable path once. If pi is not on PATH the path
	// stays empty and Start() fails with the usual descriptive error.
	var piExecPath string
	if path, err := exec.LookPath("pi"); err == nil {
		piExecPath = path
		logger.Printf("resolved pi executable: %s", piExecPath)
	} else {
		logger.Printf("pi not found on PATH (%v); will resolve at start time", err)
	}

	cfg := pi.PiClientConfig{
		CWD:           cwd,
		Provider:      provider,
		Model:         model,
		ThinkingLevel: thinkingLevel,
		Log:           logger,
		Debug:         debug,
		ExecPath:      piExecPath,
	}
	return &PIHandler{
		baseCWD:     cwd,
		client:      pi.NewClient(cfg),
		log:         logger,
		debug:       debug,
		piExecPath:  piExecPath,
		removeDir:   fsutil.RemoveAllForce,
		jailEnabled: true,
	}
}

// Start initializes the pi RPC subprocess.
// It creates the base working directory first, since the pi subprocess is
// started with it as its CWD and os/exec fails with a chdir error if the
// directory does not exist (e.g. /tmp cleared by a reboot).
// It then sweeps any stale task directories left behind by a previous,
// dead execution (issue #180) before starting the pi subprocess.
//
// Note: like the transient restart client (see restartClient), this
// initial client runs WITHOUT a namespace jail (issue #51). It is replaced
// by resetClientWithEnv — which builds the task's jail — before any task
// prompt is sent, so no task ever runs outside the jail; the no-jail
// window spans guest startup until the first task.
func (h *PIHandler) Start(ctx context.Context) error {
	if err := os.MkdirAll(h.baseCWD, 0o755); err != nil {
		return fmt.Errorf("create workdir %s: %w", h.baseCWD, err)
	}
	h.sweepStaleTaskDirs()
	if err := h.client.Start(ctx); err != nil {
		return fmt.Errorf("start pi client: %w", err)
	}
	h.log.Printf("pi client started")
	if h.debug {
		h.log.Printf("[DEBUG] RPC debug logging enabled")
	}
	return nil
}

// sweepStaleTaskDirs removes every entry under <baseCWD>/tasks/.
// A freshly started guest has no in-flight tasks by definition, so any
// directory found there is an orphan from a previous, dead execution —
// e.g. the guest was hard-killed (SIGKILL, OOM, power loss) before
// ExecuteTask's deferred cleanup could run. Without this sweep the
// orphaned directories (each a full git clone plus task scratch space)
// accumulate unboundedly and can fill the RAM-backed /tmp (issue #180).
//
// The sweep is best-effort: each removed directory and any removal error
// is logged at info level, and a failure to remove one entry never fails
// Start. It only acts if tasks/ already exists and does not create it —
// prepareTaskDir creates the directory on demand via MkdirAll.
func (h *PIHandler) sweepStaleTaskDirs() {
	tasksDir := filepath.Join(h.baseCWD, "tasks")
	entries, err := os.ReadDir(tasksDir)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		h.log.Printf("[SWEEP] read tasks dir %s: %v", tasksDir, err)
		return
	}
	for _, entry := range entries {
		path := filepath.Join(tasksDir, entry.Name())
		if err := h.removeDir(path); err != nil {
			h.log.Printf("[SWEEP] failed to remove stale task dir %s: %v", path, err)
			continue
		}
		h.log.Printf("[SWEEP] removed stale task dir: %s", path)
	}
}

// Stop terminates the pi RPC subprocess.
func (h *PIHandler) Stop(ctx context.Context) {
	h.log.Printf("stopping pi client")
	done := make(chan struct{})
	go func() {
		_ = h.client.Stop(ctx)
		close(done)
	}()

	select {
	case <-done:
		h.log.Printf("pi client stopped")
	case <-time.After(10 * time.Second):
		h.log.Printf("pi client stop timed out, forcing cleanup")
		// Force kill by terminating the process directly
		if h.client != nil && h.client.GetProcessState() == nil {
			_ = h.client.Cmd().Process.Kill()
		}
	}
}

// IsRunning returns whether the handler is running.
func (h *PIHandler) IsRunning() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.client != nil && h.client.IsRunning()
}

// logTaskStart records the start of a task in the guest's process log.
// The prompt's size is logged rather than its text (issue #241).
func (h *PIHandler) logTaskStart(taskID, prompt string) {
	h.log.Printf("[PI] executing task %s", taskID)
	h.log.Printf("[PI] prompt: %s", logutil.Content(prompt))
}

// GetClient returns the underlying pi client (for testing).
func (h *PIHandler) GetClient() *pi.PiClient {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.client
}

// promptSession writes one prompt to the task's live pi session: the task
// prompt itself and every nudge (issue #313).
func (h *PIHandler) promptSession(ctx context.Context, message string) error {
	if h.sendPrompt != nil {
		return h.sendPrompt(ctx, message)
	}
	return h.client.Prompt(ctx, message)
}

// ExecuteTask runs a task through the pi guest and streams logs back via the callback.
// It creates a per-task working directory and sets that as the CWD for the pi subprocess.
// If the pi client is not running when ExecuteTask is called, it attempts to restart
// the client before proceeding. This handles the case where the subprocess was killed
// externally (e.g. pkill pi) or crashed between tasks.
//
// If the task has a persona, the persona's files are copied into the working directory
// and its environment variables are applied to the pi subprocess.
func (h *PIHandler) ExecuteTask(ctx context.Context, task TaskAssignment, sendLog func(LogEntry) error) (*TaskResult, error) {
	h.mu.Lock()
	clientRunning := h.client != nil && h.client.IsRunning()
	h.mu.Unlock()

	if !clientRunning {
		h.log.Printf("[PI] pi client not running, attempting restart")
		if err := sendLog(LogEntry{TaskID: task.TaskID, Line: "Pi client not running, attempting restart", Level: "warning"}); err != nil {
			h.log.Printf("[PI] failed to send restart warning log: %v", err)
		}
		if err := h.restartClient(ctx); err != nil {
			return nil, fmt.Errorf("pi client not running and restart failed: %w", err)
		}
		h.log.Printf("[PI] pi client restarted successfully")
		if err := sendLog(LogEntry{TaskID: task.TaskID, Line: "Pi client restarted successfully", Level: "system"}); err != nil {
			h.log.Printf("[PI] failed to send restart success log: %v", err)
		}
	}

	h.logTaskStart(task.TaskID, task.Prompt)

	// Send operational log that task execution is starting.
	if err := sendLog(LogEntry{TaskID: task.TaskID, Line: fmt.Sprintf("Executing task %s", task.TaskID), Level: "system"}); err != nil {
		h.log.Printf("[PI] failed to send operational log: %v", err)
	}

	// Apply persona logging (the actual file application happens inside
	// prepareTaskDir — before the clone for repo_ref, or unconditionally
	// otherwise — so credentials are available for git auth).
	if task.Persona != nil {
		h.log.Printf("[PERSONA] applying persona %q for task %s", task.Persona.Name, task.TaskID)
		if err := sendLog(LogEntry{TaskID: task.TaskID, Line: fmt.Sprintf("Applying persona: %s", task.Persona.Name), Level: "system"}); err != nil {
			h.log.Printf("[PERSONA] failed to send persona log: %v", err)
		}
	}

	// Create a task-specific working directory.
	// If the task has a repo_ref, the repo is cloned here.
	// If a persona is specified, its files are applied before the clone
	// (for credentials) and re-applied after (for overlays).
	// Clean up the task directory when the task completes (success or failure).
	// Guests should clean up after themselves. Set up the defer before
	// prepareTaskDir so the error path also gets cleaned up (e.g. if
	// cloneRepo fails and leaves an empty task directory behind).
	var workDir string
	var jail *jail.Jail
	defer func() {
		var removeJail func() error
		var jailPath string
		if jail != nil {
			removeJail = jail.Cleanup
			jailPath = jail.Path()
		}
		h.cleanupArtifacts(task.TaskID, removeJail, jailPath, workDir, sendLog)
	}()

	workDir, err := h.prepareTaskDir(ctx, task.TaskID, task.RepoRef, sendLog, task.Persona)
	if err != nil {
		return nil, fmt.Errorf("prepare task dir: %w", err)
	}

	// Set up the namespace jail for task isolation (issue #51). The jail
	// is a sibling of the task directory; the pi subprocess — and
	// everything it spawns — sees host absolute paths for the toolchain,
	// /etc and the home paths (dirs and dot-files, per the guest's
	// home_copies config), and the task directory at the fixed
	// path /task.
	if h.jailEnabled {
		var err error
		jail, err = h.setupJail(workDir, task.TaskID, task.Tags, sendLog)
		if err != nil {
			return nil, fmt.Errorf("set up jail: %w", err)
		}
	}

	// The task directory's path as seen by the pi subprocess: /task
	// inside the namespace jail (the task dir is mounted there), the host
	// path otherwise. Persona <workpath> expansions and TMPDIR must use
	// the in-jail path or they would point at a location that does not
	// exist inside the jail.
	taskPath := workDir
	if jail != nil {
		taskPath = "/task"
	}

	// Write the report_done extension into the task's tmp directory and
	// point pi at it via --extension, so every guest session registers
	// the tool (issue #312). taskPath is that same directory as the
	// subprocess sees it: the host path without a jail, /task/tmp within
	// one — which is already the subprocess's TMPDIR.
	extensionPath, err := writeReportDoneExtension(workDir, taskPath)
	if err != nil {
		return nil, err
	}

	// Resolve persona env vars for the pi subprocess.
	// Files were already applied inside prepareTaskDir for both
	// the repo and non-repo paths.
	var personaEnv map[string]string
	if task.Persona != nil {
		personaEnv = task.Persona.ResolvedEnv(taskPath)
		h.log.Printf("[PERSONA] resolved persona %q: %d env vars, %d file copies", task.Persona.Name, len(personaEnv), len(task.Persona.Files))
		if err := sendLog(LogEntry{TaskID: task.TaskID, Line: fmt.Sprintf("Persona %q applied: %d env vars, %d file copies", task.Persona.Name, len(personaEnv), len(task.Persona.Files)), Level: "system"}); err != nil {
			h.log.Printf("[PERSONA] failed to send apply log: %v", err)
		}
	}

	// Build the prompt for pi — include repo context
	prompt := h.buildPrompt(task)

	// Recreate the pi client with the task-specific working directory.
	// We need to do this because the client was created with the base CWD,
	// but we want the pi subprocess to run inside the cloned repo tree.
	h.log.Printf("[PI] spawning pi subprocess in: %s", workDir)
	if err := sendLog(LogEntry{TaskID: task.TaskID, Line: fmt.Sprintf("Spawning pi subprocess in: %s", workDir), Level: "system"}); err != nil {
		h.log.Printf("[PI] failed to send operational log: %v", err)
	}
	// Build the task environment: TMPDIR for isolation + persona env vars.
	// TMPDIR points to a per-task temp directory to prevent resource contention
	// between concurrent tasks. See issue #59.
	taskEnv := map[string]string{
		"TMPDIR": filepath.Join(taskPath, taskTmpDirName),
	}
	// Merge persona env vars (persona vars take precedence over defaults)
	for k, v := range personaEnv {
		taskEnv[k] = v
	}

	var jailSpecPath string
	if jail != nil {
		jailSpecPath = jail.SpecPath()
	}
	if err := h.resetClientWithEnv(ctx, workDir, task.TaskID, jailSpecPath, extensionPath, sendLog, taskEnv); err != nil {
		h.log.Printf("[PI] spawn failed: %v", err)
		_ = sendLog(LogEntry{TaskID: task.TaskID, Line: fmt.Sprintf("Spawn failed: %v", err), Level: "error"})
		return nil, fmt.Errorf("reset pi client with working dir %s: %w", workDir, err)
	}
	h.log.Printf("[PI] spawn succeeded, client running: %v", h.client.IsRunning())
	if err := sendLog(LogEntry{TaskID: task.TaskID, Line: "Pi subprocess spawned successfully", Level: "system"}); err != nil {
		h.log.Printf("[PI] failed to send operational log: %v", err)
	}

	// Verify the client is still running before sending the prompt.
	// The process could have started and then immediately crashed.
	if !h.client.IsRunning() {
		err := fmt.Errorf("pi client not running after spawn")
		h.log.Printf("[PI] %v", err)
		_ = sendLog(LogEntry{TaskID: task.TaskID, Line: err.Error(), Level: "error"})
		return nil, err
	}

	// Send the prompt
	h.log.Printf("[PI] sending prompt to pi")
	if err := sendLog(LogEntry{TaskID: task.TaskID, Line: fmt.Sprintf("Prompt: %s", prompt), Level: "system"}); err != nil {
		h.log.Printf("[PI] failed to send operational log: %v", err)
	}
	if err := h.promptSession(ctx, prompt); err != nil {
		return nil, fmt.Errorf("send prompt: %w", err)
	}
	h.log.Printf("[PI] prompt sent, waiting for events")
	if err := sendLog(LogEntry{TaskID: task.TaskID, Line: "Prompt sent, waiting for events", Level: "system"}); err != nil {
		h.log.Printf("[PI] failed to send operational log: %v", err)
	}

	// Collect streaming output
	var mu sync.Mutex
	var output strings.Builder

	// Subscribe to events
	eventCh := h.client.Subscribe()

	done := make(chan struct{})

	// Track last activity for idle detection
	var lastActivityMu sync.Mutex
	lastActivity := time.Now()
	updateActivity := func() {
		lastActivityMu.Lock()
		defer lastActivityMu.Unlock()
		lastActivity = time.Now()
	}
	getLastActivity := func() time.Time {
		lastActivityMu.Lock()
		defer lastActivityMu.Unlock()
		return lastActivity
	}

	// Track tool/compaction calls in flight for the idle watchdog
	// (issue #300). A running call can be entirely silent — pi only emits
	// tool_execution_update when a tool reports a partial result, and
	// compaction emits nothing between start and end — so event silence
	// alone is not evidence of a wedged agent while any call is open.
	// The set is keyed by call identity rather than counted: parallel calls
	// finish in completion order, nested calls (parentToolCallId) emit their
	// own lifecycle, and an end settles only the call it names, so a stray
	// or duplicated end cannot re-arm the window while a slower call is
	// still running. Compaction events carry no id and run one at a time, so
	// all compactions share a key. If an end never arrives — pi killed
	// mid-call, or a call that never returns — the watchdog stays disarmed
	// until idleCeiling expires. The set is scoped to this execution, so
	// aborting or cancelling the task resets it.
	const compactionKey = "compaction"
	// Calls are keyed by toolCallId, which pi sends on every
	// tool_execution_* event (see the event table in pi's docs/json.md).
	var inFlightMu sync.Mutex
	inFlight := map[string]string{}
	markInFlight := func(key, label string) {
		inFlightMu.Lock()
		defer inFlightMu.Unlock()
		inFlight[key] = label
	}
	settleInFlight := func(key string) {
		inFlightMu.Lock()
		defer inFlightMu.Unlock()
		delete(inFlight, key)
	}
	// callsInFlight counts the calls keeping the watchdog disarmed and names
	// them for the log.
	callsInFlight := func() (int, string) {
		inFlightMu.Lock()
		defer inFlightMu.Unlock()
		labels := make([]string, 0, len(inFlight))
		for _, label := range inFlight {
			labels = append(labels, label)
		}
		sort.Strings(labels)
		return len(labels), strings.Join(labels, ", ")
	}

	// Track whether pi sent a settle event (agent_settled, or the legacy
	// guest_end) before exiting. If not, the process crashed or was killed —
	// an abnormal exit. Note: agent_end does NOT count — pi emits it with
	// willRetry=true before an automatic retry (e.g. after a 429), so the run
	// is not over yet. See issue #161.
	// Ordering: goroutine sets settledReceived → returns → deferred close(done)
	// fires → main loop receives on done → reads settledReceived.
	// The channel close provides the happens-before guarantee.
	// reportDoneSeen records whether a report_done call ran during the run
	// that just ended (issue #312), so it is cleared before each run a nudge
	// starts. settledReceived is per-task and never cleared: a session that
	// dies between settling and being nudged must not be reported as a crash
	// that never settled. Same ordering as settledReceived.
	var settledReceived bool
	var reportDoneSeen bool

	// Nudge loop state (issue #313): pi RPC mode stays alive after
	// agent_settled, so a run that settled without report_done can be
	// asked — up to maxNudges times — to finish by calling the tool. The
	// settle after the last nudge gives the task up as FAILED.
	maxNudges := h.maxTaskNudges
	nudgesSent := 0

	// consumeEvents streams one run's events until it settles; the run
	// loop below restarts it after each nudge.
	consumeEvents := func(done chan struct{}) {
		defer close(done)
		eventCount := 0
		for event := range eventCh {
			eventCount++
			updateActivity()

			// Log significant events; suppress message_update noise
			if event.Type != "message_update" {
				h.log.Printf("[PI] event #%d: type=%s", eventCount, event.Type)
			}

			if pi.IsSettled(event) {
				// Mark that pi settled — the run is truly over and will not
				// continue automatically (no pending retry/compaction/follow-up).
				settledReceived = true
				// Text deltas have already been streamed via sendLog.
				// No need to re-send the final text — it would duplicate.
				return
			}

			if pi.IsThinkingDelta(event) {
				delta := pi.ExtractThinkingDelta(event)
				if delta != "" {
					// Send thinking deltas as "thinking" level.
					// The server-side accumulator will batch these into complete messages.
					if err := sendLog(LogEntry{TaskID: task.TaskID, Line: delta, Level: "thinking"}); err != nil {
						h.log.Printf("[PI] failed to send thinking log: %v", err)
					}
				}
				continue
			}

			if pi.IsTextDelta(event) {
				delta := pi.ExtractTextDelta(event)
				if delta != "" {
					mu.Lock()
					output.WriteString(delta)
					mu.Unlock()

					// Send the full delta as one log entry, preserving newlines.
					// The server-side accumulator will batch these into complete messages.
					if err := sendLog(LogEntry{TaskID: task.TaskID, Line: delta, Level: "text"}); err != nil {
						h.log.Printf("[PI] failed to send log: %v", err)
					}
				}
			}

			if pi.IsToolExecution(event) {
				toolName := pi.ToolName(event)
				toolID := pi.ToolCallId(event)

				switch event.Type {
				case "tool_execution_start":
					markInFlight(toolID, fmt.Sprintf("%s id: %s", toolName, toolID))
					args := pi.ToolArgs(event)
					entry := LogEntry{
						TaskID:   task.TaskID,
						Line:     fmt.Sprintf("[TOOL_START] %s: %s (id: %s)", toolName, args, toolID),
						Level:    "tool",
						ToolType: "start",
						ToolName: toolName,
						ToolID:   toolID,
						ToolArgs: args,
						// Raw argument JSON so the UI can render a diff for
						// edit tool calls (issue #2).
						ToolArgsJSON: string(event.Args),
					}
					if err := sendLog(entry); err != nil {
						h.log.Printf("[PI] failed to send tool log: %v", err)
					}
					h.log.Printf("[TOOL] %s started (id: %s)", toolName, toolID)

				case "tool_execution_update":
					partial := pi.ToolPartialResult(event)
					if partial != "" {
						entry := LogEntry{
							TaskID:     task.TaskID,
							Line:       fmt.Sprintf("[TOOL_OUTPUT] %s (id: %s): %s", toolName, toolID, partial),
							Level:      "tool",
							ToolType:   "output",
							ToolName:   toolName,
							ToolID:     toolID,
							ToolOutput: partial,
						}
						if err := sendLog(entry); err != nil {
							h.log.Printf("[PI] failed to send tool output: %v", err)
						}
					}

				case "tool_execution_end":
					settleInFlight(toolID)
					result := pi.ToolResult(event)
					isErr := event.IsError
					// A call pi rejects before execute() still emits
					// tool_execution_start, so the declaration counts only
					// when the tool actually ran (issue #312).
					if toolName == ReportDoneTool && !isErr {
						reportDoneSeen = true
					}
					var line string
					if isErr {
						line = fmt.Sprintf("[TOOL_END] %s (id: %s) [ERROR]", toolName, toolID)
					} else if result != "" {
						line = fmt.Sprintf("[TOOL_END] %s (id: %s): %s", toolName, toolID, result)
					} else {
						line = fmt.Sprintf("[TOOL_END] %s (id: %s)", toolName, toolID)
					}
					entry := LogEntry{
						TaskID:     task.TaskID,
						Line:       line,
						Level:      "tool",
						ToolType:   "end",
						ToolName:   toolName,
						ToolID:     toolID,
						ToolOutput: result,
						ToolError:  isErr,
					}
					if err := sendLog(entry); err != nil {
						h.log.Printf("[PI] failed to send tool end log: %v", err)
					}
					h.log.Printf("[TOOL] %s ended (id: %s) elapsed=%s", toolName, toolID, time.Since(lastActivity))
				}
			}

			if pi.IsCompaction(event) {
				reason := pi.CompactionReason(event)
				switch pi.CompactionType(event) {
				case "start":
					markInFlight(compactionKey, fmt.Sprintf("compaction (reason: %s)", reason))
					entry := LogEntry{
						TaskID:           task.TaskID,
						Line:             fmt.Sprintf("[COMPACTION_START] (reason: %s)", reason),
						Level:            "compaction",
						CompactionType:   "start",
						CompactionReason: reason,
					}
					if err := sendLog(entry); err != nil {
						h.log.Printf("[PI] failed to send compaction log: %v", err)
					}
					h.log.Printf("[COMPACTION] started (reason: %s)", reason)

				case "end":
					settleInFlight(compactionKey)
					summary := pi.CompactionSummary(event)
					tokensBefore, tokensAfter := pi.CompactionTokens(event)
					errMsg := pi.CompactionErrorMessage(event)
					if event.Aborted && errMsg == "" {
						errMsg = "aborted"
					}
					var line string
					if errMsg != "" {
						line = fmt.Sprintf("[COMPACTION_END] (reason: %s) [ERROR] %s", reason, errMsg)
					} else if tokensBefore > 0 {
						line = fmt.Sprintf("[COMPACTION_END] (reason: %s, %d -> %d tokens)", reason, tokensBefore, tokensAfter)
					} else {
						line = fmt.Sprintf("[COMPACTION_END] (reason: %s)", reason)
					}
					entry := LogEntry{
						TaskID:                 task.TaskID,
						Line:                   line,
						Level:                  "compaction",
						CompactionType:         "end",
						CompactionReason:       reason,
						CompactionSummary:      summary,
						CompactionTokensBefore: tokensBefore,
						CompactionTokensAfter:  tokensAfter,
						CompactionError:        errMsg != "",
					}
					if err := sendLog(entry); err != nil {
						h.log.Printf("[PI] failed to send compaction log: %v", err)
					}
					h.log.Printf("[COMPACTION] ended (reason: %s, error: %v)", reason, errMsg != "")
				}
			}
		}
	}

	go consumeEvents(done)

	// Wait for completion or context cancellation.
	// The context is driven by the guest's task timeout (configurable) or
	// by a server-sent task.cancel RPC (via silence detection). No hardcoded
	// timeout here — the server's silence detection replaces the old fixed limit.
	idleTimeout := h.idleTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultIdleTimeout
	}
	idleInterval := h.idleCheckInterval
	if idleInterval <= 0 {
		idleInterval = defaultIdleCheckInterval
	}
	idleCeiling := h.idleCeiling
	if idleCeiling <= 0 {
		idleCeiling = defaultIdleCeiling
	}
	idleCheck := time.NewTicker(idleInterval)
	defer idleCheck.Stop()
	// notedDisarm keeps the "watchdog disarmed" line to once per episode:
	// an hour-long call would otherwise print an identical line every tick.
	notedDisarm := false

runLoop:
	for {
		select {
		case <-done:
			idleCheck.Stop()

			// Capture exit diagnostics
			diagnostics := h.captureExitDiagnostics(settledReceived)

			// If pi did not settle, it crashed or was killed.
			// Mark the task as failed with diagnostic information.
			if !settledReceived {
				h.log.Printf("[PI] task %s: pi exited without settling (abnormal exit)", task.TaskID)
				h.log.Printf("[PI] exit code: %d, exit error: %v", diagnostics.ExitCode, diagnostics.ExitError)
				if len(diagnostics.StderrLines) > 0 {
					start := max(0, len(diagnostics.StderrLines)-3)
					h.log.Printf("[PI] last stderr lines: %v", diagnostics.StderrLines[start:])
				}
				if len(diagnostics.LastEventTypes) > 0 {
					start := max(0, len(diagnostics.LastEventTypes)-3)
					h.log.Printf("[PI] last event types: %v", diagnostics.LastEventTypes[start:])
				}

				// Append diagnostics to output for visibility
				mu.Lock()
				output.WriteString("\n\n--- Exit Diagnostics ---\n")
				output.WriteString(fmt.Sprintf("Exit code: %d\n", diagnostics.ExitCode))
				if diagnostics.ExitError != "" {
					output.WriteString(fmt.Sprintf("Exit error: %s\n", diagnostics.ExitError))
				}
				if len(diagnostics.StderrLines) > 0 {
					output.WriteString(fmt.Sprintf("Stderr (%d lines):\n", len(diagnostics.StderrLines)))
					for _, line := range diagnostics.StderrLines {
						output.WriteString(fmt.Sprintf("  %s\n", line))
					}
				}
				if len(diagnostics.LastEventTypes) > 0 {
					output.WriteString(fmt.Sprintf("Last event types: %v\n", diagnostics.LastEventTypes))
				}
				mu.Unlock()

				return &TaskResult{
					TaskID:      task.TaskID,
					Success:     false,
					Output:      output.String(),
					Error:       "pi subprocess exited without settling (no agent_settled received)",
					Diagnostics: diagnostics,
				}, nil
			}

			// A settle without the report_done declaration is terminal
			// INCOMPLETE only when nudging is disabled (issue #312). With a
			// ceiling set, the still-running session is asked to finish
			// (issue #313); the settle that follows the last nudge, or a
			// nudge that cannot be delivered, gives the task up as FAILED.
			if !reportDoneSeen && maxNudges > 0 {
				if nudgesSent >= maxNudges {
					errMsg := fmt.Sprintf("task settled without calling report_done after %d nudge(s)", nudgesSent)
					if err := sendLog(LogEntry{TaskID: task.TaskID, Line: "Settled without report_done " + errMsg, Level: "warning"}); err != nil {
						h.log.Printf("[PI] failed to send log: %v", err)
					}
					return &TaskResult{
						TaskID:      task.TaskID,
						Success:     false,
						Output:      output.String(),
						Error:       errMsg,
						Diagnostics: diagnostics,
					}, nil
				}

				nudgesSent++
				nudgeLine := fmt.Sprintf("Settled without report_done; sending nudge %d/%d", nudgesSent, maxNudges)
				if err := sendLog(LogEntry{TaskID: task.TaskID, Line: nudgeLine, Level: "warning"}); err != nil {
					h.log.Printf("[PI] failed to send log: %v", err)
				}
				// Write the nudge before restarting the consumer. The client
				// hands back one buffered channel (pi.NewClient), so the new
				// run's events queue until the consumer is reading again —
				// the same reason the first prompt is written before the
				// subscription is taken. A nudge that cannot be delivered
				// then returns with no consumer still writing to output.
				if err := h.promptSession(ctx, nudgeMessage); err != nil {
					h.log.Printf("[PI] task %s: nudge could not be delivered: %v", task.TaskID, err)
					errMsg := fmt.Sprintf("settled without report_done, and the nudge could not be delivered: %v", err)
					return &TaskResult{
						TaskID:      task.TaskID,
						Success:     false,
						Error:       errMsg,
						Diagnostics: diagnostics,
					}, nil
				}
				reportDoneSeen = false
				done = make(chan struct{})
				go consumeEvents(done)
				notedDisarm = false
				// The done case stopped the watchdog ticker; re-arm it for the
				// nudged run.
				idleCheck.Reset(idleInterval)
				continue runLoop
			}

			// Normal completion — still attach diagnostics for reference.
			// Only a settle that stays INCOMPLETE says so (issue #312).
			if !reportDoneSeen {
				if err := sendLog(LogEntry{TaskID: task.TaskID, Line: "Settled without report_done; recording INCOMPLETE", Level: "warning"}); err != nil {
					h.log.Printf("[PI] failed to send log: %v", err)
				}
			}
			return &TaskResult{
				TaskID:      task.TaskID,
				Success:     true,
				Output:      output.String(),
				ReportDone:  reportDoneSeen,
				Diagnostics: diagnostics,
			}, nil
		case <-ctx.Done():
			idleCheck.Stop()
			h.log.Printf("[PI] task %s cancelled by context", task.TaskID)
			_ = h.client.Abort()

			// Capture diagnostics even on cancellation
			diagnostics := h.captureExitDiagnostics(settledReceived)
			return &TaskResult{
				TaskID:      task.TaskID,
				Success:     false,
				Error:       "task cancelled",
				Diagnostics: diagnostics,
			}, nil
		case <-idleCheck.C:
			idle := time.Since(getLastActivity())
			if idle <= idleTimeout {
				// Back inside the window, so the next call to disarm the
				// watchdog is an episode worth logging on its own.
				notedDisarm = false
				continue
			}
			n, labels := callsInFlight()
			if n > 0 && idle <= idleCeiling {
				// Something is running — silence is expected, not a wedged
				// agent (issue #300). The window re-arms from the end event
				// that empties the set, which refreshes lastActivity like any
				// other event.
				if !notedDisarm {
					notedDisarm = true
					h.log.Printf("[PI] task %s: %d call(s) in flight (%s) — idle watchdog disarmed (silent for %s)", task.TaskID, n, labels, idle.Round(time.Second))
				}
				continue
			}
			if n > 0 {
				// A call is open, but silence has outlasted the ceiling on a
				// disarmed watchdog: an end that will never arrive, or a call
				// that never returns. Aborting is the smaller risk than
				// holding this guest's task slot open forever.
				h.log.Printf("[PI] task %s idle for %s with %d call(s) in flight (%s) — past the %s ceiling on a disarmed watchdog", task.TaskID, idle, n, labels, idleCeiling)
			} else {
				h.log.Printf("[PI] task %s idle for %s — agent may be stuck", task.TaskID, idle)
			}
			_ = h.client.Abort()

			// Capture diagnostics even on idle timeout
			diagnostics := h.captureExitDiagnostics(settledReceived)
			errMsg := fmt.Sprintf("agent idle for %s", idle.Round(time.Second))
			if n > 0 {
				errMsg = fmt.Sprintf("agent idle for %s with %d call(s) in flight", idle.Round(time.Second), n)
			}
			return &TaskResult{
				TaskID:      task.TaskID,
				Success:     false,
				Error:       errMsg,
				Diagnostics: diagnostics,
			}, nil
		}
	}
}

// taskTmpDirName is the per-task temp subdirectory of a task dir: it is
// the pi subprocess's TMPDIR (issue #59) and holds the report_done
// extension the guest loads (issue #312), so the host path and the
// subprocess path of that file are composed from this one name.
const taskTmpDirName = "tmp"

// prepareTaskDir creates a task-specific directory and returns
// the path to use as the working directory for the pi subprocess.
// If repoRef is non-empty, the repository is cloned into the task directory
// using git clone. If a persona is provided, its files are applied before
// the clone (for credentials) and re-applied after (for overlays like
// AGENTS.md). The persona's resolved environment variables are passed to
// the git clone command for authentication.
func (h *PIHandler) prepareTaskDir(ctx context.Context, taskID, repoRef string, sendLog func(LogEntry) error, persona *persona.Persona) (string, error) {
	// Use a random suffix so that concurrent or re-queued executions of the
	// same task never collide on the same directory path. This avoids the
	// rename race where a stale .git (or any other file) from a previous
	// interrupted run would cause os.Rename to fail with "file exists".
	randSuffix, err := randomHexSuffix(6)
	if err != nil {
		return "", fmt.Errorf("generate task dir random suffix: %w", err)
	}
	taskDir := filepath.Join(h.baseCWD, "tasks", taskID+"-"+randSuffix)
	if err := os.MkdirAll(taskDir, 0o755); err != nil {
		return "", fmt.Errorf("create task dir %s: %w", taskDir, err)
	}

	// Create a tmp subdirectory for this task's TMPDIR.
	// This isolates temp files (git, npm, etc.) from other concurrent tasks.
	// See issue #59.
	tmpDir := filepath.Join(taskDir, taskTmpDirName)
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return "", fmt.Errorf("create task tmp dir %s: %w", tmpDir, err)
	}

	if repoRef != "" {
		// Apply persona files before clone so credentials are available.
		// (e.g. SSH keys, git configs)
		if persona != nil {
			if err := persona.ApplyFiles(taskDir); err != nil {
				return "", fmt.Errorf("apply persona files before clone: %w", err)
			}
		}

		// Resolve persona env for git clone credentials
		var personaEnv map[string]string
		if persona != nil {
			personaEnv = persona.ResolvedEnv(taskDir)
		}

		if err := h.cloneRepo(ctx, taskDir, repoRef, sendLog, personaEnv); err != nil {
			return "", err
		}

		// Diagnostic: log task dir state before re-applying persona.
		h.log.Printf("[WORKDIR] task dir state before re-apply persona:")
		filepath.Walk(taskDir, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return nil
			}
			rel, _ := filepath.Rel(taskDir, path)
			h.log.Printf("[WORKDIR]   %s mode=%o", rel, info.Mode().Perm())
			return nil
		})

		// Re-apply persona files after clone. The clone may have overwritten
		// files that the persona wants to overlay (e.g. AGENTS.md).
		if persona != nil {
			if err := persona.ApplyFiles(taskDir); err != nil {
				return "", fmt.Errorf("apply persona files after clone: %w", err)
			}
		}

		return taskDir, nil
	}

	// Apply persona files when no repo is being cloned.
	// When repoRef is set, persona files are applied before and after
	// the clone inside the repoRef branch above.
	if persona != nil {
		if err := persona.ApplyFiles(taskDir); err != nil {
			return "", fmt.Errorf("apply persona files: %w", err)
		}
	}

	h.log.Printf("[WORKDIR] using task dir: %s", taskDir)
	if sendLog != nil {
		_ = sendLog(LogEntry{TaskID: taskID, Line: fmt.Sprintf("Using task directory: %s", taskDir), Level: "system"})
	}
	return taskDir, nil
}

// cloneRepo clones the specified git repository into the task directory.
// The personaEnv map is passed to the git clone command so that persona-
// provided credentials are available for authentication.
// After cloning, the task directory contains the repo contents and the
// pi subprocess will run inside it.
func (h *PIHandler) cloneRepo(ctx context.Context, taskDir, repoRef string, sendLog func(LogEntry) error, personaEnv map[string]string) error {
	h.log.Printf("[WORKDIR] cloning repo %q into %s", repoRef, taskDir)
	if sendLog != nil {
		_ = sendLog(LogEntry{TaskID: filepath.Base(taskDir), Line: fmt.Sprintf("Cloning repository: %s", repoRef), Level: "system"})
	}

	// Create a temporary directory for the clone, then move contents
	// into the task directory. This avoids issues with git refusing to
	// clone into a non-empty directory.
	tmpDir, err := os.MkdirTemp(filepath.Dir(taskDir), "clone-*")
	if err != nil {
		return fmt.Errorf("create temp dir for clone: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	// Build git clone command with persona environment.
	// Start from the host environment and overlay persona vars so that
	// essential variables (HOME, USER, TERM, LANG) are preserved.
	cmd := exec.CommandContext(ctx, "git", "clone", repoRef, tmpDir)
	cmd.Env = os.Environ()
	for k, v := range personaEnv {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", k, v))
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("git clone %s: %w (output: %s)", repoRef, err, string(output))
	}

	// Move cloned contents into the task directory.
	// git clone <url> <dir> puts contents directly in <dir>.
	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		return fmt.Errorf("read cloned dir %s: %w", tmpDir, err)
	}

	for _, entry := range entries {
		src := filepath.Join(tmpDir, entry.Name())
		dst := filepath.Join(taskDir, entry.Name())
		entryInfo, _ := entry.Info()
		h.log.Printf("[WORKDIR] moving %s (mode=%o) -> %s", entry.Name(), entryInfo.Mode().Perm(), dst)
		// A destination can only pre-exist because persona files are applied
		// before the clone: ApplyFiles creates fc.To's parent directories, so
		// a persona path naming a top-level entry in the repo leaves
		// something here, and a directory would make the rename below fail
		// with ENOTEMPTY. It is never a leftover from an earlier run —
		// prepareTaskDir gives every task directory a random suffix, so this
		// path is new to this execution — and persona files are re-applied
		// after the clone anyway. Removal goes through the same seam as every
		// other tree under a task directory (issue #301).
		if _, err := os.Lstat(dst); err == nil {
			if err := h.removeDir(dst); err != nil {
				return fmt.Errorf("remove existing %s: %w", dst, err)
			}
		}
		if err := os.Rename(src, dst); err != nil {
			return fmt.Errorf("move %s to %s: %w", src, dst, err)
		}
	}

	h.log.Printf("[WORKDIR] cloned %q into %s", repoRef, taskDir)
	if sendLog != nil {
		_ = sendLog(LogEntry{TaskID: filepath.Base(taskDir), Line: fmt.Sprintf("Repository cloned: %s", repoRef), Level: "system"})
	}

	return nil
}

// restartClient restarts the pi subprocess using the handler's base CWD.
// It is called when ExecuteTask detects that the client is not running,
// e.g. because the subprocess was killed externally or crashed.
// The restarted client is a temporary one — resetClientWithEnv will
// replace it with a task-specific client later in ExecuteTask, before
// any prompt is sent.
//
// Note: this transient client runs WITHOUT a namespace jail (issue #51)
// — the jail for the task is only built after the restart, in
// setupJail. The exposure is small: no prompt is ever sent to this
// client and it has no task context, but it is a pi process with full
// host access for the duration of the restart.
// Retries up to 3 times with exponential backoff on failure.
func (h *PIHandler) restartClient(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Stop the dead client if it's still around
	if h.client != nil && h.client.IsRunning() {
		// Should not happen — we only call restartClient when IsRunning is false.
		// But handle it gracefully just in case.
		if err := h.client.Stop(ctx); err != nil {
			h.log.Printf("[PI] stopping dead client: %v", err)
		}
	}

	// Retry with exponential backoff: 1s, 2s, 4s
	maxRetries := 3
	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		// Create a new client with the base working directory.
		// Preserve the resolved pi executable path so the restart uses the
		// same binary as the initial spawn. See issue #33.
		h.log.Printf("[PI] restarting pi client in base dir: %s (attempt %d/%d)", h.baseCWD, attempt, maxRetries)
		cfg := pi.PiClientConfig{
			CWD:      h.baseCWD,
			Log:      h.log,
			Debug:    h.debug,
			ExecPath: h.piExecPath,
		}
		h.client = pi.NewClient(cfg)
		if err := h.client.Start(ctx); err != nil {
			lastErr = fmt.Errorf("start pi client: %w", err)
			h.log.Printf("[PI] restart attempt %d/%d failed: %v", attempt, maxRetries, err)
			if attempt < maxRetries {
				if err := backoffAndSleep(ctx, attempt, h.log); err != nil {
					return err
				}
			}
			continue
		}
		if !h.client.IsRunning() {
			lastErr = fmt.Errorf("pi client started but not running")
			h.log.Printf("[PI] restart attempt %d/%d failed: client not running", attempt, maxRetries)
			if attempt < maxRetries {
				if err := backoffAndSleep(ctx, attempt, h.log); err != nil {
					return err
				}
			}
			continue
		}
		if h.client.Cmd() != nil && h.client.Cmd().Process != nil {
			h.log.Printf("[PI] pi client restarted (pid %d)", h.client.Cmd().Process.Pid)
		}
		return nil
	}
	return fmt.Errorf("pi client restart failed after %d attempts: %w", maxRetries, lastErr)
}

// resetClient restarts the pi subprocess with a new working directory.
// This is needed per-task so the guest operates inside the cloned repo tree.
func (h *PIHandler) resetClient(ctx context.Context, workDir string, taskID string, sendLog func(LogEntry) error) error {
	return h.resetClientWithEnv(ctx, workDir, taskID, "", "", sendLog, nil)
}

// resetClientWithEnv restarts the pi subprocess with a new working directory
// and optional environment variables. The env vars are applied to the pi
// subprocess so that persona-specific configuration (e.g. token paths)
// is available to the agent.
//
// jailSpecPath, when non-empty, is the spec file of a namespace jail the
// subprocess is spawned into (issue #51); the task directory is mounted
// at /task inside the jail.
//
// extensionPath, when non-empty, is a pi extension file loaded into the
// session via --extension; the task flow uses it to register the
// report_done tool (issue #312).
//
// Retries up to 3 times with exponential backoff on failure.
func (h *PIHandler) resetClientWithEnv(ctx context.Context, workDir string, taskID, jailSpecPath, extensionPath string, sendLog func(LogEntry) error, env map[string]string) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Stop the old client if it's running
	if h.client != nil && h.client.IsRunning() {
		if err := h.client.Stop(ctx); err != nil {
			h.log.Printf("[PI] stopping old client: %v", err)
		} else {
			h.log.Printf("[PI] stopped old client")
		}
	}

	// Retry with exponential backoff: 1s, 2s, 4s
	maxRetries := 3
	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		// Create a new client with the task-specific working directory.
		// Preserve the resolved pi executable path so the spawn uses the
		// same binary as the initial spawn. See issue #33.
		h.log.Printf("[PI] creating new pi client for working dir: %s (attempt %d/%d)", workDir, attempt, maxRetries)
		cfg := pi.PiClientConfig{
			CWD:           workDir,
			Provider:      "",
			Model:         "",
			ThinkingLevel: "",
			Log:           h.log,
			Env:           env,
			ExecPath:      h.piExecPath,
			JailSpecPath:  jailSpecPath,
			ExtensionPath: extensionPath,
			SpawnOutput: func(line string) {
				// Echo spawn-phase output to guest logs for troubleshooting.
				// See issue #19: without this, spawn failures produce silence.
				_ = sendLog(LogEntry{TaskID: taskID, Line: fmt.Sprintf("[spawn] %s", line), Level: "system"})
			},
		}
		h.client = pi.NewClient(cfg)
		if err := h.client.Start(ctx); err != nil {
			lastErr = fmt.Errorf("start pi client in %s: %w", workDir, err)
			h.log.Printf("[PI] spawn attempt %d/%d failed: %v", attempt, maxRetries, err)
			if sendLog != nil {
				_ = sendLog(LogEntry{TaskID: taskID, Line: fmt.Sprintf("Spawn attempt %d/%d failed: %v", attempt, maxRetries, err), Level: "warning"})
			}
			if attempt < maxRetries {
				if err := backoffAndSleep(ctx, attempt, h.log); err != nil {
					return err
				}
			}
			continue
		}
		if !h.client.IsRunning() {
			lastErr = fmt.Errorf("pi client in %s: started but not running", workDir)
			h.log.Printf("[PI] spawn attempt %d/%d failed: client not running", attempt, maxRetries)
			if sendLog != nil {
				_ = sendLog(LogEntry{TaskID: taskID, Line: fmt.Sprintf("Spawn attempt %d/%d failed: client not running", attempt, maxRetries), Level: "warning"})
			}
			if attempt < maxRetries {
				if err := backoffAndSleep(ctx, attempt, h.log); err != nil {
					return err
				}
			}
			continue
		}
		h.log.Printf("[PI] new pi subprocess started in: %s", workDir)
		return nil
	}
	return fmt.Errorf("pi client spawn failed after %d attempts: %w", maxRetries, lastErr)
}

// PodmanTag names the podman capability: the tag a guest advertises to
// say it can run a nested container runtime (rootless podman), and the
// tag a task may carry to ask for one.
//
// It selects the range-mapped jail mode (issue #236), in which the jail
// maps the guest's subuid/subgid range so the command's namespace has
// inner uid 0 mapped. Which jails get that map is a property of the
// guest, not of the task (issue #306) — see jailNeedsRangeMap.
const PodmanTag = "podman"

// jailNeedsRangeMap reports whether the jail for a task gets the
// range-mapped uid map rather than the single-entry drop, which leaves
// inner uid 0 unmapped — a shape a file-ownership guard cannot trust, since
// in such a namespace the checking process could itself have rewritten the
// file whose owner it checks. Two things ask for the range map, and neither
// is a property of the work itself:
//
//   - the capabilities this guest advertises (issue #306). What a jail must
//     be able to run is a fact about the machine, and dispatch puts no tags
//     on a task, so a task dispatched without tags to a podman-capable guest
//     gets the same map as one tagged podman.
//   - the task's own tags, which still decide for a task assigned
//     explicitly to a guest that does not advertise the capability
//     (Orchestrator.AssignTask assigns by id and does not gate on tags).
//
// Tags are matched exactly. A guest that advertises the capability but whose
// account owns no subordinate id range fails such a task at spawn: range mode
// is fail-closed (issue #236), so there is no quiet fallback to the
// single-entry drop, and none to running with no jail at all.
func (h *PIHandler) jailNeedsRangeMap(taskTags []string) bool {
	return slices.Contains(h.tags, PodmanTag) || slices.Contains(taskTags, PodmanTag)
}

// setupJail builds the namespace jail for the task whose working
// directory is taskDir. The jail root is a sibling of the task directory
// (<taskDir>.jail); the task directory itself is bind-mounted read-write
// at the fixed in-jail path /task, and everything else the pi subprocess
// needs (the toolchain, /etc files, the home paths — dirs and dot-files
// per the guest's home_copies config — the pi install) is visible at its
// host absolute path — read-only, or as a per-task copy — so existing
// absolute-path references keep working unmodified inside the jail.
//
// The caller owns the returned jail and must call Cleanup on it
// (ExecuteTask does this via defer). The task's own tags go in as they are:
// setupJail is where the jail's uid map shape gets decided (issue #306), so
// the decision and the log line naming it cannot drift apart.
func (h *PIHandler) setupJail(taskDir, taskID string, taskTags []string, sendLog func(LogEntry) error) (*jail.Jail, error) {
	mapGuestRange := h.jailNeedsRangeMap(taskTags)
	// The pi executable. Fatal — a guest without pi cannot run tasks. The
	// pinned execPath (issue #33) is used verbatim so the jail always
	// contains the exact binary the client spawns; only a handler that
	// could not resolve pi at construction falls back to PATH.
	piPath := h.piExecPath
	if piPath == "" {
		resolved, err := exec.LookPath("pi")
		if err != nil {
			return nil, fmt.Errorf("resolve pi: %w", err)
		}
		piPath = resolved
	}
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("resolve home dir: %w", err)
	}

	j := jail.NewJail(h.log)
	h.log.Printf("[JAIL] setting up jail for task %s", taskID)
	if mapGuestRange {
		h.log.Printf("[JAIL] task %s: range-mapped jail mode (issue #236); guest tags %v, task tags %v", taskID, h.tags, taskTags)
	}
	_ = sendLog(LogEntry{TaskID: taskID, Line: "Setting up namespace jail", Level: "system"})
	if err := j.Setup(taskDir, homeDir, piPath, h.homeCopies, mapGuestRange); err != nil {
		return nil, fmt.Errorf("set up jail: %w", err)
	}
	h.log.Printf("[JAIL] jail ready for task %s at %s", taskID, j.Path())
	return j, nil
}

// backoffAndSleep calculates exponential backoff (1s, 2s, 4s, ...) and sleeps
// for the duration, respecting context cancellation.
// Returns ctx.Err() if the context was cancelled during the sleep.
func backoffAndSleep(ctx context.Context, attempt int, logger *log.Logger) error {
	backoff := time.Duration(1<<(attempt-1)) * time.Second
	logger.Printf("[PI] retrying in %v", backoff)
	select {
	case <-time.After(backoff):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// cleanupTaskDir removes the task directory and all its contents.
// Guests clean up after themselves so stale directories don't accumulate.
// Removal goes through the removeDir seam, which force-removes read-only
// trees (issue #301); the removal error is returned unwrapped, since the
// caller names the path. This method is safe to call even if the directory
// does not exist.
func (h *PIHandler) cleanupTaskDir(taskDir string) error {
	h.log.Printf("[CLEANUP] removing task directory: %s", taskDir)
	if err := h.removeDir(taskDir); err != nil {
		return err
	}
	h.log.Printf("[CLEANUP] task directory removed: %s", taskDir)
	return nil
}

// cleanupArtifacts removes a finished task's jail root and task directory.
// Success is silent by design (journal only). Each failure gets one journal
// line and is escalated to the task log at error level (issue #301): a
// leftover tree that survives once-per-task cleanup fills the guest's disk
// while the server otherwise still sees a healthy guest, so the server must
// see the failure too. A failure to escalate — the guest is between
// connections — is itself journalled, so the trail survives either way.
//
// Jail removal arrives as a closure beside sendLog rather than as a
// *jail.Jail: a Jail built without Setup has an empty plan, so its Cleanup
// can never fail in a unit test, and the jail half of this cleanup — the
// leftovers the issue actually logged — would be untestable.
func (h *PIHandler) cleanupArtifacts(taskID string, removeJail func() error, jailPath string, workDir string, sendLog func(LogEntry) error) {
	report := func(what string, path string, err error) {
		err = fmt.Errorf("failed to remove %s %s: %w", what, path, err)
		h.log.Printf("[CLEANUP] %v", err)
		if sendLog == nil {
			return
		}
		if logErr := sendLog(LogEntry{
			TaskID: taskID,
			Line:   fmt.Sprintf("[CLEANUP] %v — leftover data may be accumulating on this guest's disk", err),
			Level:  "error",
		}); logErr != nil {
			h.log.Printf("[CLEANUP] failed to escalate removal failure: %v", logErr)
		}
	}
	if removeJail != nil {
		if err := removeJail(); err != nil {
			report("jail", jailPath, err)
		}
	}
	if workDir != "" {
		if err := h.cleanupTaskDir(workDir); err != nil {
			report("task directory", workDir, err)
		}
	}
}

// randomHexSuffix returns a random hex string of the given length.
func randomHexSuffix(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// captureExitDiagnostics gathers diagnostic information from the pi client
// at exit time. It captures the exit code, exit error, stderr lines, and
// the last event types received. This data is used for troubleshooting
// failed or abnormal task completions.
func (h *PIHandler) captureExitDiagnostics(settledReceived bool) *ExitDiagnostics {
	diag := &ExitDiagnostics{}
	diag.SettledReceived = settledReceived

	// Capture exit code
	if h.client != nil {
		exitCode := h.client.GetExitCode()
		diag.ExitCode = exitCode

		// Capture exit error
		if exitErr := h.client.GetExitError(); exitErr != nil {
			diag.ExitError = exitErr.Error()
		}

		// Capture stderr lines
		if stderrLines := h.client.GetStderrLines(); len(stderrLines) > 0 {
			diag.StderrLines = stderrLines
		}

		// Capture last event types
		if events := h.client.GetEventHistory(); len(events) > 0 {
			lastN := 10
			if len(events) < lastN {
				lastN = len(events)
			}
			diag.LastEventTypes = make([]string, lastN)
			for i := 0; i < lastN; i++ {
				diag.LastEventTypes[i] = events[len(events)-lastN+i].Type
			}
		}
	}

	return diag
}

// buildPrompt constructs the prompt for pi.
// The user's prompt is passed through verbatim so that template commands
// (e.g. /repo-ideation) start at the top of the message and are expanded
// by pi. Task tags are used for guest routing only and are deliberately
// not injected into the prompt (issue #162).
func (h *PIHandler) buildPrompt(task TaskAssignment) string {
	return task.Prompt
}
