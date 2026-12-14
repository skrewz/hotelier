package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"hotelier/pkg/jail"
	"hotelier/pkg/logutil"
)

// Event represents a pi RPC event streamed to stdout.
type Event struct {
	Type                  string          `json:"type"`
	AssistantMessageEvent json.RawMessage `json:"assistantMessageEvent,omitempty"`
	Message               json.RawMessage `json:"message,omitempty"`
	Messages              json.RawMessage `json:"messages,omitempty"`
	ToolCallId            string          `json:"toolCallId,omitempty"`
	ToolName              string          `json:"toolName,omitempty"`
	IsError               bool            `json:"isError,omitempty"`
	Args                  json.RawMessage `json:"args,omitempty"`
	Result                json.RawMessage `json:"result,omitempty"`
	PartialResult         json.RawMessage `json:"partialResult,omitempty"`
	// Compaction event fields (compaction_start / compaction_end).
	Reason       string `json:"reason,omitempty"`       // "manual", "threshold", "overflow"
	Aborted      bool   `json:"aborted,omitempty"`      // true if compaction was aborted
	ErrorMessage string `json:"errorMessage,omitempty"` // set on failed compaction
}

// maxStderrLines is the maximum number of stderr lines to retain.
const maxStderrLines = 100

// maxEventHistory is the maximum number of events to retain in history.
const maxEventHistory = 50

// PiClient manages a pi RPC subprocess.
type PiClient struct {
	cmd           *exec.Cmd
	stdin         io.WriteCloser
	stdout        io.ReadCloser
	stderr        io.ReadCloser
	mu            sync.Mutex
	log           *log.Logger
	eventCh       chan Event
	doneCh        chan struct{}
	started       bool
	execPath      string // full path to the pi executable ("" = resolve "pi" via PATH)
	cwd           string
	provider      string
	model         string
	thinkingLevel string
	guestDir      string
	debug         bool
	env           map[string]string // extra environment variables for the subprocess
	// jailSpecPath, when set, is the spec file of the namespace jail the
	// pi subprocess is spawned into (issue #51).
	jailSpecPath string
	// extensionPath, when set, is loaded via --extension so the session
	// registers the report_done tool (issue #312).
	extensionPath string
	// spawnOutput is invoked for each line of combined stderr/stdout output
	// during the initial spawn phase (first 10 lines total).
	spawnOutput *func(line string)
	// spawnLineCount tracks how many spawn output lines have been captured.
	spawnLineCount int32
	// waitOnce ensures cmd.Wait() is called exactly once, whether the
	// process exits on its own or is stopped by Stop().
	waitOnce sync.Once
	// waitErr holds the exit error from cmd.Wait().
	waitErr error
	// processState holds the exit state captured from cmd.ProcessState
	// under c.mu once cmd.Wait() returns. cmd.Wait() writes to
	// cmd.ProcessState in the wait goroutine, which is not safe to read
	// concurrently, so all reader methods use this protected copy.
	// See issue #47.
	processState *os.ProcessState
	// processExited is closed once cmd.Wait() has returned and the exit
	// state has been recorded. Stop() waits on it instead of calling
	// cmd.Wait() itself. See issue #47.
	processExited chan struct{}
	// stderrLines captures the last N lines of stderr output for diagnostics.
	stderrLines   []string
	stderrLinesMu sync.Mutex
	// eventHistory captures the last N events for diagnostics.
	eventHistory   []Event
	eventHistoryMu sync.Mutex
}

// PiClientConfig holds configuration for the pi client.
type PiClientConfig struct {
	// CWD is the working directory for pi.
	CWD string
	// Provider is the LLM provider (e.g. "anthropic", "openai").
	Provider string
	// Model is the model ID (e.g. "claude-sonnet-4-20250514").
	Model string
	// ThinkingLevel is the thinking level (off, minimal, low, medium, high, xhigh).
	ThinkingLevel string
	// GuestDir overrides pi's config directory.
	GuestDir string
	// Log is the logger for pi client events.
	Log *log.Logger
	// Debug enables verbose RPC logging to stdout.
	Debug bool
	// Env is a map of extra environment variables to set for the pi subprocess.
	// These are merged with the current process environment.
	Env map[string]string
	// ExecPath is the full path to the pi executable. When set, it is used
	// verbatim instead of resolving "pi" via PATH. This lets the caller pin
	// the exact binary that was resolved at startup so that restarts use the
	// same executable. See issue #33.
	ExecPath string
	// SpawnOutput is called for each line of combined stderr/stdout output
	// during the initial spawn phase (first 10 lines total). After the limit
	// is reached, regular logging takes over. Useful for troubleshooting spawn
	// failures where the subprocess produces output before dying.
	SpawnOutput func(line string)
	// JailSpecPath, when set, is the path of the jail spec file the pi
	// subprocess is spawned into (issue #51). The spec (written by
	// pkg/jail) describes the namespace jail: the guest re-execs itself
	// as the jail child under unshare(1), which performs the mounts,
	// pivots the root and execs pi. The ExecPath must be an absolute path
	// that exists inside the jail (the jail mirrors host absolute paths
	// for everything except the task dir, which is at /task).
	JailSpecPath string
	// ExtensionPath, when set, is a pi extension file loaded into the
	// session via --extension. The guest uses it to register the
	// report_done tool in every session (issue #312). In jail mode it
	// must be the path as seen inside the jail.
	ExtensionPath string
}

// NewClient creates a new pi RPC client.
func NewClient(cfg PiClientConfig) *PiClient {
	if cfg.Log == nil {
		cfg.Log = log.New(os.Stderr, "[pi] ", log.LstdFlags)
	}
	c := &PiClient{
		log:           cfg.Log,
		execPath:      cfg.ExecPath,
		cwd:           cfg.CWD,
		provider:      cfg.Provider,
		model:         cfg.Model,
		thinkingLevel: cfg.ThinkingLevel,
		guestDir:      cfg.GuestDir,
		debug:         cfg.Debug,
		env:           cfg.Env,
		jailSpecPath:  cfg.JailSpecPath,
		extensionPath: cfg.ExtensionPath,
		eventCh:       make(chan Event, 256),
		doneCh:        make(chan struct{}),
		processExited: make(chan struct{}),
	}
	if cfg.SpawnOutput != nil {
		c.spawnOutput = &cfg.SpawnOutput
	}
	return c
}

// buildArgs assembles the pi command-line arguments for the configured
// client.
func (c *PiClient) buildArgs() []string {
	args := []string{"--mode", "rpc", "--no-session"}
	if c.provider != "" {
		args = append(args, "--provider", c.provider)
	}
	if c.model != "" {
		args = append(args, "--model", c.model)
	}
	if c.thinkingLevel != "" {
		args = append(args, "--thinking", c.thinkingLevel)
	}
	if c.guestDir != "" {
		args = append(args, "--session-dir", c.guestDir)
	}
	if c.extensionPath != "" {
		args = append(args, "--extension", c.extensionPath)
	}
	return args
}

// Start launches the pi RPC subprocess.
func (c *PiClient) Start(ctx context.Context) error {
	args := c.buildArgs()

	// Use the pinned executable path when set; otherwise fall back to
	// resolving "pi" via PATH. See issue #33.
	piBin := "pi"
	if c.execPath != "" {
		piBin = c.execPath
	}
	// When jail isolation is active (issue #51), pi must be referenced by
	// an absolute path that exists inside the jail. The pinned execPath is
	// already absolute (it is an exec.LookPath("pi") result, and the jail
	// mirrors it at the same host path); only an unpinned "pi" needs
	// resolving here.
	if c.jailSpecPath != "" {
		// Fail synchronously when the spec is missing, rather than letting
		// the jail child die after the namespaces are created. The spec is
		// also the source of the range-mapping mode (issue #236): the
		// outer flags and the child's drop must agree, and they read it
		// from the same file.
		spec, err := jail.ReadSpec(c.jailSpecPath)
		if err != nil {
			return err
		}
		if !filepath.IsAbs(piBin) {
			resolved, err := exec.LookPath("pi")
			if err != nil {
				return fmt.Errorf("resolve pi for jail: %w", err)
			}
			piBin = resolved
		}
		// The guest re-execs itself as the jail child (see BuildJailCommand
		// and pkg/jail). The child chdirs to the spec's cwd after the
		// pivot, so c.cmd.Dir is not set in jail mode.
		guestBin, err := os.Executable()
		if err != nil {
			return fmt.Errorf("resolve guest binary for jail: %w", err)
		}
		full := BuildJailCommand(guestBin, c.jailSpecPath, piBin, spec.MapGuestRange, args)
		c.cmd = exec.CommandContext(ctx, full[0], full[1:]...)
	} else {
		c.cmd = exec.CommandContext(ctx, piBin, args...)
		c.cmd.Dir = c.cwd
	}

	// Apply extra environment variables (persona env vars)
	if len(c.env) > 0 {
		c.cmd.Env = os.Environ()
		for k, v := range c.env {
			c.cmd.Env = append(c.cmd.Env, fmt.Sprintf("%s=%s", k, v))
		}
		// Log the names of extra env vars being applied (not values, to avoid leaking secrets).
		// See issue #56.
		c.log.Printf("pi env vars: %s", EnvVarNames(c.env))
	}

	stdin, err := c.cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := c.cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("stdout pipe: %w", err)
	}
	stderr, err := c.cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("stderr pipe: %w", err)
	}

	if c.jailSpecPath != "" {
		c.log.Printf("pi command: %s (jail spec: %s)", strings.Join(c.cmd.Args, " "), c.jailSpecPath)
	} else {
		c.log.Printf("pi command: %s (cwd: %s)", strings.Join(c.cmd.Args, " "), c.cwd)
	}

	if err := c.cmd.Start(); err != nil {
		return fmt.Errorf("start pi: %w", err)
	}

	c.stdin = stdin
	c.stdout = stdout
	c.stderr = stderr
	c.started = true

	// Wait for the process to exit so the process state is populated.
	// This runs regardless of whether Stop() is called, ensuring
	// IsRunning() can detect a crashed subprocess.
	// waitProcess ensures Wait() is called exactly once even if Stop()
	// also tries to wait.
	go c.waitProcess()

	// Start reading stdout events
	go c.readEvents()

	// Capture stderr
	go c.readStderr()

	c.log.Printf("pi RPC subprocess started (pid %d)", c.cmd.Process.Pid)
	return nil
}

// Stop terminates the pi RPC subprocess.
func (c *PiClient) Stop(ctx context.Context) error {
	c.mu.Lock()
	if !c.started {
		c.mu.Unlock()
		return nil
	}

	if c.stdin != nil {
		// Send abort to clean up any in-progress work
		_ = c.sendCommandLocked(map[string]interface{}{"type": "abort"})
		_ = c.stdin.Close()
	}
	c.mu.Unlock()

	// Wait for process to exit, with a fallback kill if it doesn't exit gracefully.
	// pi is a persistent RPC server; closing stdin usually causes it to exit,
	// but in some cases (e.g., plan mode, extension dialogs) it may hang.
	// The wait goroutine started by Start() owns cmd.Wait(); processExited
	// is closed once it has returned, so Stop never calls Wait() itself.
	select {
	case <-c.processExited:
		c.mu.Lock()
		c.started = false
		close(c.doneCh)
		c.mu.Unlock()
		if err := c.GetExitError(); err != nil {
			c.log.Printf("pi subprocess exited: %v", err)
		} else {
			c.log.Printf("pi subprocess stopped cleanly")
		}
		return nil
	case <-time.After(5 * time.Second):
		if c.jailSpecPath != "" {
			// Jail mode: the process is the unshare(1) waiter. SIGTERM is
			// forwarded to pi (--forward-signals) for a graceful shutdown;
			// if that fails, SIGKILL triggers --kill-child=SIGKILL, which
			// kills the whole namespace tree — verified to fire even when
			// the waiter itself is SIGKILLed, so nothing is orphaned.
			c.log.Printf("pi subprocess did not exit within 5s, sending SIGTERM to jail")
			if err := c.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				c.log.Printf("jail SIGTERM failed: %v", err)
			}
			select {
			case <-c.processExited:
				c.mu.Lock()
				c.started = false
				close(c.doneCh)
				c.mu.Unlock()
				c.log.Printf("pi subprocess stopped after SIGTERM")
				return nil
			case <-time.After(2 * time.Second):
			}
		}
		// Process didn't exit gracefully — force kill
		c.log.Printf("pi subprocess did not exit within 5s, force killing")
		killErr := c.cmd.Process.Kill()
		if killErr != nil {
			c.log.Printf("pi subprocess kill failed: %v", killErr)
		}
		// Wait for the process to exit after the kill.
		<-c.processExited
		c.log.Printf("pi subprocess force killed")
		c.mu.Lock()
		c.started = false
		close(c.doneCh)
		c.mu.Unlock()
		return fmt.Errorf("pi subprocess killed after timeout")
	}
}

// waitProcess ensures cmd.Wait() is called exactly once and records the
// exit error and process state under c.mu. cmd.Wait() writes to
// c.cmd.ProcessState, which must not be read concurrently, so the state is
// captured here into c.processState for the reader methods. See issue #47.
func (c *PiClient) waitProcess() {
	c.waitOnce.Do(func() {
		waitErr := c.cmd.Wait()
		c.mu.Lock()
		c.waitErr = waitErr
		c.processState = c.cmd.ProcessState
		close(c.processExited)
		c.mu.Unlock()
	})
}

// Prompt sends a user prompt to pi and streams events back.
func (c *PiClient) Prompt(ctx context.Context, message string) error {
	return c.sendCommand(map[string]interface{}{
		"type":    "prompt",
		"message": message,
	})
}

// Abort sends an abort command to pi.
func (c *PiClient) Abort() error {
	return c.sendCommand(map[string]interface{}{"type": "abort"})
}

// Subscribe returns a channel that receives pi events.
func (c *PiClient) Subscribe() <-chan Event {
	return c.eventCh
}

// IsRunning returns whether the pi subprocess is running.
// It checks both the started flag and the actual process state.
// If the process has exited (processState is non-nil), it returns false
// even if started was true — the process may have crashed on its own.
func (c *PiClient) IsRunning() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started || c.cmd == nil {
		return false
	}
	// Process has exited (crashed or otherwise) — mark as not running.
	// processState is set by the wait goroutine when the process exits.
	if c.processState != nil {
		c.started = false
		return false
	}
	return true
}

// GetProcessState returns the process state, or nil if the process hasn't exited yet.
func (c *PiClient) GetProcessState() *os.ProcessState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.processState
}

// Cmd returns the underlying exec.Cmd (for testing/advanced use).
func (c *PiClient) Cmd() *exec.Cmd {
	return c.cmd
}

// CWD returns the working directory configured for the pi subprocess.
func (c *PiClient) CWD() string {
	return c.cwd
}

// GetExitError returns the exit error from the subprocess, if it has exited.
// Returns nil if the process has not exited yet or exited cleanly.
func (c *PiClient) GetExitError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waitErr
}

// GetExitCode returns the exit code of the subprocess, or -1 if the
// process has not exited yet or the exit code is unavailable.
func (c *PiClient) GetExitCode() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cmd == nil || c.processState == nil {
		return -1
	}
	if c.waitErr == nil {
		return 0
	}
	return c.processState.ExitCode()
}

// GetStderrLines returns the captured stderr lines (up to maxStderrLines).
// The lines are returned in chronological order (oldest first).
func (c *PiClient) GetStderrLines() []string {
	c.stderrLinesMu.Lock()
	defer c.stderrLinesMu.Unlock()
	lines := make([]string, len(c.stderrLines))
	copy(lines, c.stderrLines)
	return lines
}

// GetEventHistory returns the captured event history (up to maxEventHistory).
// The events are returned in chronological order (oldest first).
func (c *PiClient) GetEventHistory() []Event {
	c.eventHistoryMu.Lock()
	defer c.eventHistoryMu.Unlock()
	events := make([]Event, len(c.eventHistory))
	copy(events, c.eventHistory)
	return events
}

// addStderrLine appends a line to the stderr ring buffer.
func (c *PiClient) addStderrLine(line string) {
	c.stderrLinesMu.Lock()
	defer c.stderrLinesMu.Unlock()
	c.stderrLines = append(c.stderrLines, line)
	if len(c.stderrLines) > maxStderrLines {
		c.stderrLines = c.stderrLines[len(c.stderrLines)-maxStderrLines:]
	}
}

// addEventToHistory appends an event to the event history ring buffer.
func (c *PiClient) addEventToHistory(event Event) {
	c.eventHistoryMu.Lock()
	defer c.eventHistoryMu.Unlock()
	c.eventHistory = append(c.eventHistory, event)
	if len(c.eventHistory) > maxEventHistory {
		c.eventHistory = c.eventHistory[len(c.eventHistory)-maxEventHistory:]
	}
}

func (c *PiClient) sendCommand(cmd map[string]interface{}) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sendCommandLocked(cmd)
}

func (c *PiClient) sendCommandLocked(cmd map[string]interface{}) error {
	if c.stdin == nil {
		return fmt.Errorf("client not started")
	}

	data, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("marshal command: %w", err)
	}

	// Log raw RPC commands to stdout when debug is enabled.
	if c.debug {
		fmt.Fprintf(os.Stdout, "[RPC] -> %s\n", string(data))
	}

	_, err = c.stdin.Write(append(data, '\n'))
	if err != nil {
		return fmt.Errorf("write command: %w", err)
	}

	return nil
}

func (c *PiClient) readEvents() {
	defer close(c.eventCh)

	// ReadString (unlike bufio.Scanner) has no token size limit, so a single
	// oversized JSON line (e.g. a tool result carrying a large file read) does
	// not abort the event stream. See issue #92.
	reader := bufio.NewReader(c.stdout)
	for {
		line, readErr := reader.ReadString('\n')
		line = strings.TrimSuffix(line, "\n")

		if line != "" {
			// Capture spawn-phase output (first 10 lines combined with stderr)
			if !c.trySpawnOutput(line) {
				// Log raw RPC events to stdout when debug is enabled.
				if c.debug {
					fmt.Fprintf(os.Stdout, "[RPC] <- %s\n", line)
				}

				var event Event
				if err := json.Unmarshal([]byte(line), &event); err != nil {
					// An unparseable line is raw event JSON, so log its size (issue #241).
					c.log.Printf("pi parse error: %v (%s)", err, logutil.Content(line))
				} else {
					// Record event in history for diagnostics
					c.addEventToHistory(event)

					// Skip responses (they have an "id" field and "type": "response")
					if event.Type != "response" {
						// Log tool execution events for troubleshooting
						if event.Type == "tool_execution_start" || event.Type == "tool_execution_end" {
							c.log.Printf("pi tool: %s %s (id: %s)", event.Type, event.ToolName, event.ToolCallId)
						}

						select {
						case c.eventCh <- event:
						case <-c.doneCh:
							return
						}
					}
				}
			}
		}

		if readErr != nil {
			if readErr != io.EOF {
				c.log.Printf("pi stdout read error: %v", readErr)
			}
			return
		}
	}
}

func (c *PiClient) readStderr() {
	// ReadString (unlike bufio.Scanner) has no token size limit. See issue #92.
	reader := bufio.NewReader(c.stderr)
	for {
		line, readErr := reader.ReadString('\n')
		line = strings.TrimSuffix(line, "\n")

		if line != "" {
			// Capture spawn-phase output (first 10 lines combined with stdout)
			if !c.trySpawnOutput(line) {
				// Capture stderr for diagnostics
				c.addStderrLine(line)
				c.log.Printf("pi stderr: %s", line)
			}
		}

		if readErr != nil {
			if readErr != io.EOF {
				c.log.Printf("pi stderr read error: %v", readErr)
			}
			return
		}
	}
}

// trySpawnOutput captures the first 10 lines of combined stderr/stdout output
// during the spawn phase. Returns true if the line was captured (and should
// not be processed further), false if the limit has been reached.
func (c *PiClient) trySpawnOutput(line string) bool {
	if c.spawnOutput == nil {
		return false
	}
	count := atomic.AddInt32(&c.spawnLineCount, 1)
	if count <= 10 {
		(*c.spawnOutput)(line)
		return true
	}
	return false
}

// EnvVarNames returns a sorted, comma-separated list of environment variable
// names (keys) from the given map. It is used for logging which env vars are
// being applied to the pi subprocess without exposing their values.
// See issue #56.
func EnvVarNames(env map[string]string) string {
	names := make([]string, 0, len(env))
	for k := range env {
		names = append(names, k)
	}
	// Sort for deterministic output
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// ExtractTextDelta extracts text content from message_update events.
func ExtractTextDelta(event Event) string {
	if event.AssistantMessageEvent == nil {
		return ""
	}

	var delta struct {
		Type  string `json:"type"`
		Delta string `json:"delta"`
	}
	if err := json.Unmarshal(event.AssistantMessageEvent, &delta); err != nil {
		return ""
	}

	if delta.Type == "text_delta" {
		return delta.Delta
	}

	return ""
}

// IsTextDelta checks if the event is a text delta.
func IsTextDelta(event Event) bool {
	if event.AssistantMessageEvent == nil {
		return false
	}

	var delta struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(event.AssistantMessageEvent, &delta); err != nil {
		return false
	}

	return delta.Type == "text_delta"
}

// IsThinkingDelta checks if the event is a thinking delta.
// Thinking deltas are produced when the model has extended thinking enabled.
func IsThinkingDelta(event Event) bool {
	if event.AssistantMessageEvent == nil {
		return false
	}

	var delta struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(event.AssistantMessageEvent, &delta); err != nil {
		return false
	}

	return delta.Type == "thinking_delta"
}

// ExtractThinkingDelta extracts thinking content from thinking_delta events.
func ExtractThinkingDelta(event Event) string {
	if event.AssistantMessageEvent == nil {
		return ""
	}

	var delta struct {
		Type  string `json:"type"`
		Delta string `json:"delta"`
	}
	if err := json.Unmarshal(event.AssistantMessageEvent, &delta); err != nil {
		return ""
	}

	if delta.Type == "thinking_delta" {
		return delta.Delta
	}

	return ""
}

// IsSettled reports whether the event indicates the pi agent run has fully
// settled — that is, pi will not continue automatically via a retry,
// compaction retry, or queued follow-up message.
//
// Tasks must only be marked complete on this event. `agent_end` fires for
// each low-level run and is emitted with willRetry=true BEFORE an automatic
// retry (e.g. after a 429 rate limit), so it must NOT settle the task —
// settling on it would mark the task complete while pi is about to retry.
// See issue #161 and the pi RPC docs (agent_settled).
//
// The legacy `guest_end` event is still treated as settled for compatibility
// with older pi versions that predate `agent_settled`.
func IsSettled(event Event) bool {
	return event.Type == "agent_settled" || event.Type == "guest_end"
}

// FinalText extracts the final assistant message text from an guest_end event.
// This is the model's complete output after all tool calls and processing.
func FinalText(event Event) string {
	if event.Messages == nil {
		return ""
	}

	var messages []struct {
		Role    string `json:"role"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(event.Messages, &messages); err != nil {
		return ""
	}

	// Find the last assistant message
	var lastAssistant string
	for _, msg := range messages {
		if msg.Role == "assistant" {
			for _, c := range msg.Content {
				if c.Type == "text" {
					lastAssistant += c.Text
				}
			}
		}
	}
	return lastAssistant
}

// IsCompaction checks if the event is a context compaction event.
// pi emits compaction_start when it begins summarising the conversation
// history and compaction_end when the summary is complete (or the
// compaction failed/was aborted). See pi's rpc.md (Compaction events).
func IsCompaction(event Event) bool {
	return event.Type == "compaction_start" || event.Type == "compaction_end"
}

// CompactionType returns "start" or "end" for compaction events.
func CompactionType(event Event) string {
	if event.Type == "compaction_start" {
		return "start"
	}
	return "end"
}

// CompactionReason returns the trigger reason for a compaction event:
// "manual", "threshold" (context near the limit) or "overflow" (the request
// exceeded the model's context window).
func CompactionReason(event Event) string {
	return event.Reason
}

// CompactionSummary extracts the generated summary from a compaction_end
// result. Returns "" when the compaction produced no result (e.g. it was
// aborted or failed).
func CompactionSummary(event Event) string {
	if event.Result == nil {
		return ""
	}
	var result struct {
		Summary string `json:"summary"`
	}
	if err := json.Unmarshal(event.Result, &result); err != nil {
		return ""
	}
	return result.Summary
}

// CompactionTokens extracts the token counts from a compaction_end result:
// tokensBefore is the context size before compaction, estimatedTokensAfter
// is the estimated size after. Both are 0 when there is no result.
func CompactionTokens(event Event) (tokensBefore, estimatedTokensAfter int) {
	if event.Result == nil {
		return 0, 0
	}
	var result struct {
		TokensBefore         int `json:"tokensBefore"`
		EstimatedTokensAfter int `json:"estimatedTokensAfter"`
	}
	if err := json.Unmarshal(event.Result, &result); err != nil {
		return 0, 0
	}
	return result.TokensBefore, result.EstimatedTokensAfter
}

// CompactionErrorMessage returns the error message from a failed
// compaction_end event, or "" when the compaction succeeded.
func CompactionErrorMessage(event Event) string {
	return event.ErrorMessage
}

// IsToolExecution checks if the event is a tool execution event.
func IsToolExecution(event Event) bool {
	return event.Type == "tool_execution_start" ||
		event.Type == "tool_execution_update" ||
		event.Type == "tool_execution_end"
}

// ToolName extracts the tool name from tool execution events.
func ToolName(event Event) string {
	return event.ToolName
}

// ToolCallId extracts the tool call ID from tool execution events.
func ToolCallId(event Event) string {
	return event.ToolCallId
}

// ToolArgs extracts the arguments from a tool start/update event.
func ToolArgs(event Event) string {
	if event.Args == nil {
		return ""
	}
	var args struct {
		Command string `json:"command"`
		Content string `json:"content"`
		Path    string `json:"path"`
	}
	if err := json.Unmarshal(event.Args, &args); err != nil {
		return string(event.Args)
	}
	// Return the most relevant field
	if args.Command != "" {
		return args.Command
	}
	if args.Content != "" {
		return args.Content
	}
	if args.Path != "" {
		return "path: " + args.Path
	}
	return string(event.Args)
}

// ToolPartialResult extracts the partial result text from a tool update event.
func ToolPartialResult(event Event) string {
	if event.PartialResult == nil {
		return ""
	}
	var result struct {
		Content []struct {
			Type  string `json:"type"`
			Text  string `json:"text"`
			Image struct {
				Type string `json:"type"`
				Data string `json:"data"`
			} `json:"image"`
		} `json:"content"`
	}
	if err := json.Unmarshal(event.PartialResult, &result); err != nil {
		return ""
	}
	var text string
	for _, c := range result.Content {
		if c.Type == "text" {
			text += c.Text
		}
	}
	return text
}

// ToolResult extracts the final result text from a tool end event.
func ToolResult(event Event) string {
	if event.Result == nil {
		return ""
	}
	var result struct {
		Content []struct {
			Type  string `json:"type"`
			Text  string `json:"text"`
			Image struct {
				Type string `json:"type"`
				Data string `json:"data"`
			} `json:"image"`
		} `json:"content"`
	}
	if err := json.Unmarshal(event.Result, &result); err != nil {
		return ""
	}
	var text string
	for _, c := range result.Content {
		if c.Type == "text" {
			text += c.Text
		}
	}
	return text
}
