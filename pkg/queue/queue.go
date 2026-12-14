package queue

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// TaskStatus represents the status of a task.
type TaskStatus int

const (
	TaskStatusPending TaskStatus = iota
	TaskStatusAssigned
	TaskStatusRunning
	TaskStatusCompleted
	TaskStatusFailed
	TaskStatusCancelled
	// TaskStatusIncomplete marks a run that settled without calling
	// report_done (issue #312). It is terminal.
	TaskStatusIncomplete
)

// IsTerminal reports whether the status is one no transition leaves:
// COMPLETED, FAILED, CANCELLED or INCOMPLETE. It is the single definition
// every package reads "is this task finished?" from.
func (s TaskStatus) IsTerminal() bool {
	switch s {
	case TaskStatusCompleted, TaskStatusFailed, TaskStatusCancelled, TaskStatusIncomplete:
		return true
	}
	return false
}

func (s TaskStatus) String() string {
	switch s {
	case TaskStatusPending:
		return "PENDING"
	case TaskStatusAssigned:
		return "ASSIGNED"
	case TaskStatusRunning:
		return "RUNNING"
	case TaskStatusCompleted:
		return "COMPLETED"
	case TaskStatusFailed:
		return "FAILED"
	case TaskStatusCancelled:
		return "CANCELLED"
	case TaskStatusIncomplete:
		return "INCOMPLETE"
	default:
		return "UNKNOWN"
	}
}

// MarshalJSON implements json.Marshaler for TaskStatus.
// It serializes the status as a string (e.g. "PENDING") rather than an int,
// so the frontend can use it directly without type coercion.
func (s TaskStatus) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

// UnmarshalJSON implements json.Unmarshaler for TaskStatus.
func (s *TaskStatus) UnmarshalJSON(data []byte) error {
	var str string
	if err := json.Unmarshal(data, &str); err != nil {
		return err
	}
	switch str {
	case "PENDING":
		*s = TaskStatusPending
	case "ASSIGNED":
		*s = TaskStatusAssigned
	case "RUNNING":
		*s = TaskStatusRunning
	case "COMPLETED":
		*s = TaskStatusCompleted
	case "FAILED":
		*s = TaskStatusFailed
	case "CANCELLED":
		*s = TaskStatusCancelled
	case "INCOMPLETE":
		*s = TaskStatusIncomplete
	default:
		*s = 0 // unknown status, store as zero value
	}
	return nil
}

// Priority levels — derived from Futurama "The Problem with Popplers".
// Higher priority tasks are served first from the pending queue.
//
// API values are plain English strings. The UI maps these to emoji:
//   - firefighter → 🧑‍🚒
//   - teacher → 🧑‍🏫
//   - orangutan → 🦧
//
// Reference: https://futurama.fandom.com/wiki/The_Problem_with_Popplers/Transcript
const (
	// PriorityFirefighter is the highest priority level. Display: 🧑‍🚒
	PriorityFirefighter = "firefighter"

	// PriorityTeacher is the medium priority level. Display: 🧑‍🏫
	PriorityTeacher = "teacher"

	// PriorityOrangutan is the lowest (default) priority level. Display: 🦧
	PriorityOrangutan = "orangutan"
)

// validPriorities lists all accepted priority values in descending order
// (highest priority first).
var validPriorities = []string{PriorityFirefighter, PriorityTeacher, PriorityOrangutan}

// priorityValue returns a numeric sort key for a priority string.
// Lower values = higher priority (sorted ascending).
func priorityValue(priority string) int {
	for i, p := range validPriorities {
		if p == priority {
			return i
		}
	}
	// Unknown priorities sort after all known ones (lowest priority).
	return len(validPriorities)
}

// ValidatePriority returns true if the given priority string is one of the
// recognised levels.
func ValidatePriority(priority string) bool {
	for _, p := range validPriorities {
		if p == priority {
			return true
		}
	}
	return false
}

// Task represents a unit of work to be executed by a guest.
type Task struct {
	ID         string     `json:"id"`
	Prompt     string     `json:"prompt"`
	Tags       []string   `json:"tags"`
	RepoRef    string     `json:"repo_ref,omitempty"` // git repository URL to clone (optional)
	Persona    string     `json:"persona,omitempty"`  // persona name to apply (optional)
	Title      string     `json:"title,omitempty"`    // human-readable title for the task (optional)
	URL        string     `json:"url,omitempty"`      // reference URL for the task, e.g. a pull request (optional)
	Priority   string     `json:"priority,omitempty"` // priority level: firefighter, teacher, or orangutan (default)
	Status     TaskStatus `json:"status"`
	CreatedAt  time.Time  `json:"created_at"`
	AssignedTo string     `json:"assigned_to,omitempty"`
	AssignedAt time.Time  `json:"assigned_at,omitempty"` // when the task was assigned (for liveness probes)
	Timeout    int        `json:"timeout,omitempty"`     // seconds, 0 = unlimited
	Result     string     `json:"result,omitempty"`
	Error      string     `json:"error,omitempty"`
	DedupKey   string     `json:"dedup_key,omitempty"` // optional dedup key: submissions matching a PENDING task's key are squelched
	// HeldReason states why a PENDING task was last refused an assignment
	// because of the concurrency cap (issue #249), so an operator can tell a
	// queue the schedule is holding back from a pool with no matching guest.
	// It is in-memory only — it describes the decision just made, not the
	// task — and is cleared whenever the task is assigned, added or restored.
	HeldReason string `json:"held_reason,omitempty"`
	// PendingSince is when the task last entered the pending queue: set with
	// CreatedAt on submission, back-filled from it on restore, and re-stamped
	// whenever the task re-enters PENDING. The queue-wait histogram (issue
	// #262) measures from here, so a task that ran before being requeued is
	// not credited with its own run time.
	PendingSince time.Time `json:"pending_since,omitempty"`
}

// TaskQueue manages pending and active tasks.
type TaskQueue struct {
	tasks   map[string]*Task
	ordered []*Task // maintains insertion order
	mu      sync.RWMutex
	logf    func(format string, args ...interface{})
	// prefFilter is the operator-set task preference filter (issue #281):
	// while set, pending tasks whose text carries this substring drain
	// before the rest, and once no pending task matches it the queue falls
	// back to normal semantics. It is in-memory only — a runtime operator
	// toggle like HeldReason, not part of any task, and is not persisted.
	prefFilter string
}

// NewTaskQueue creates a new task queue.
func NewTaskQueue(logf func(format string, args ...interface{})) *TaskQueue {
	return &TaskQueue{
		tasks:   make(map[string]*Task),
		ordered: make([]*Task, 0),
		logf:    logf,
	}
}

// Add adds a new task to the queue.
func (q *TaskQueue) Add(task *Task) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.addLocked(task)
}

// AddOrDedup adds a new task to the queue, with deduplication on the task's
// DedupKey. If the task has a non-empty DedupKey and a PENDING task with the
// same key already exists, the new task is not added; the existing pending
// task is returned with deduplicated=true. Only PENDING tasks are compared —
// ASSIGNED, RUNNING, and terminal states do not block a new submission. An
// empty DedupKey disables deduplication entirely.
//
// The check and the add happen under a single lock, so concurrent
// submissions with the same key cannot both be added.
func (q *TaskQueue) AddOrDedup(task *Task) (existing *Task, deduplicated bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if task.DedupKey != "" {
		for _, t := range q.ordered {
			if t.Status == TaskStatusPending && t.DedupKey == task.DedupKey {
				q.logf("task %s squelched: dedup_key %q matches pending task %s", task.ID, task.DedupKey, t.ID)
				return t, true, nil
			}
		}
	}

	if err := q.addLocked(task); err != nil {
		return nil, false, err
	}
	return task, false, nil
}

// addLocked adds a task to the queue. The caller must hold q.mu.
func (q *TaskQueue) addLocked(task *Task) error {
	if _, exists := q.tasks[task.ID]; exists {
		return fmt.Errorf("task %s already exists", task.ID)
	}

	task.Status = TaskStatusPending
	task.CreatedAt = time.Now()
	task.PendingSince = task.CreatedAt
	// A submission carries no hold: the reason belongs to the queue's next
	// assignment decision, and a client-supplied held_reason must not survive
	// into a task that is about to be assigned (issue #249).
	task.HeldReason = ""
	// Default priority to orangutan if not set or invalid
	if task.Priority == "" || !ValidatePriority(task.Priority) {
		task.Priority = PriorityOrangutan
	}
	q.tasks[task.ID] = task
	q.ordered = append(q.ordered, task)
	q.logf("task added: %s (status: %s, tags: %v, priority: %s)", task.ID, task.Status, task.Tags, task.Priority)
	return nil
}

// Restore adds a task that was previously persisted (issue #190),
// preserving its original CreatedAt and attributes. Every restored task
// enters the queue as PENDING with its assignment cleared: guests do not
// survive a server restart, so ASSIGNED and RUNNING tasks re-enter the
// queue as they were and are (re-)assigned afresh.
func (q *TaskQueue) Restore(task *Task) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, exists := q.tasks[task.ID]; exists {
		return fmt.Errorf("task %s already exists", task.ID)
	}

	task.Status = TaskStatusPending
	task.AssignedTo = ""
	task.AssignedAt = time.Time{}
	// The hold that was true when the process stopped is not necessarily true
	// after the restart: the cap follows the schedule (issue #249).
	task.HeldReason = ""
	if task.CreatedAt.IsZero() {
		task.CreatedAt = time.Now()
	}
	// A task persisted before it re-entered the queue has never been requeued,
	// so its pending window starts where its life does.
	if task.PendingSince.IsZero() {
		task.PendingSince = task.CreatedAt
	}
	if task.Priority == "" || !ValidatePriority(task.Priority) {
		task.Priority = PriorityOrangutan
	}
	q.tasks[task.ID] = task
	q.ordered = append(q.ordered, task)
	q.logf("task restored: %s (status: %s, tags: %v, priority: %s)", task.ID, task.Status, task.Tags, task.Priority)
	return nil
}

// Get returns a task by ID.
func (q *TaskQueue) Get(taskID string) (*Task, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	task, exists := q.tasks[taskID]
	return task, exists
}

// UpdateStatus updates the status of a task.
func (q *TaskQueue) UpdateStatus(taskID string, status TaskStatus) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	if !q.validTransition(task.Status, status) {
		return fmt.Errorf("invalid status transition: %s -> %s", task.Status, status)
	}

	task.Status = status
	if status == TaskStatusPending {
		task.AssignedTo = ""
	}
	q.logf("task %s status changed: %s -> %s", taskID, task.Status, status)
	return nil
}

// Assign assigns a task to a guest.
func (q *TaskQueue) Assign(taskID, guestID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	if task.Status != TaskStatusPending {
		return fmt.Errorf("task %s is not pending (status: %s)", taskID, task.Status)
	}

	task.Status = TaskStatusAssigned
	task.AssignedTo = guestID
	task.AssignedAt = time.Now()
	q.logf("task %s assigned to guest %s", taskID, guestID)
	return nil
}

// Start marks a task as running.
func (q *TaskQueue) Start(taskID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	if task.Status != TaskStatusAssigned {
		return fmt.Errorf("task %s is not assigned (status: %s)", taskID, task.Status)
	}

	task.Status = TaskStatusRunning
	q.logf("task %s started", taskID)
	return nil
}

// Complete marks a task as completed.
func (q *TaskQueue) Complete(taskID, result string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	if task.Status != TaskStatusRunning && task.Status != TaskStatusAssigned {
		return fmt.Errorf("task %s is not running (status: %s)", taskID, task.Status)
	}

	task.Status = TaskStatusCompleted
	task.Result = result
	q.logf("task %s completed", taskID)
	return nil
}

// Fail marks a task as failed.
func (q *TaskQueue) Fail(taskID, errMsg string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	if task.Status != TaskStatusRunning && task.Status != TaskStatusAssigned {
		return fmt.Errorf("task %s is not running or assigned (status: %s)", taskID, task.Status)
	}

	task.Status = TaskStatusFailed
	task.Error = errMsg
	q.logf("task %s failed: %s", taskID, errMsg)
	return nil
}

// Cancel marks a task as cancelled.
func (q *TaskQueue) Cancel(taskID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	if task.Status != TaskStatusPending && task.Status != TaskStatusAssigned {
		return fmt.Errorf("task %s is not pending or assigned (status: %s)", taskID, task.Status)
	}

	task.Status = TaskStatusCancelled
	q.logf("task %s cancelled", taskID)
	return nil
}

// SetResult sets the result of a completed task.
func (q *TaskQueue) SetResult(taskID, result string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	task.Result = result
	return nil
}

// SetPriority changes the priority of a task after submission (issue #266).
// The new value must be one of the known priorities. Pending ordering is
// recomputed on read (sortPending), so no reshuffle is needed here.
func (q *TaskQueue) SetPriority(taskID, priority string) error {
	if !ValidatePriority(priority) {
		return fmt.Errorf("invalid priority %q (must be firefighter, teacher, or orangutan)", priority)
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	task.Priority = priority
	q.logf("task %s priority changed: %s", taskID, priority)
	return nil
}

// CountInFlight returns the number of tasks in flight: ASSIGNED or RUNNING.
// Count-only on purpose: callers that need the number must not pay for the
// slice and the priority sort GetPendingTasks performs (issue #260).
func (q *TaskQueue) CountInFlight() int {
	q.mu.RLock()
	defer q.mu.RUnlock()

	n := 0
	for _, task := range q.ordered {
		if task.Status == TaskStatusAssigned || task.Status == TaskStatusRunning {
			n++
		}
	}
	return n
}

// CountHeldPending returns the number of PENDING tasks carrying a hold
// reason. Count-only, like CountInFlight. Note that a read through the queue
// lock alone does not synchronise with the orchestrator's writes to
// HeldReason: callers that must observe a consistent hold state read this
// under the orchestrator lock (see orchestrator.HeldPendingCount).
func (q *TaskQueue) CountHeldPending() int {
	q.mu.RLock()
	defer q.mu.RUnlock()

	held := 0
	for _, task := range q.ordered {
		if task.Status == TaskStatusPending && task.HeldReason != "" {
			held++
		}
	}
	return held
}

// GetPendingTasks returns all pending tasks by the queue's drain key:
// preference-filter matches first, then priority (highest first), then
// creation time (FIFO within same priority).
func (q *TaskQueue) GetPendingTasks() []*Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var result []*Task
	for _, task := range q.ordered {
		if task.Status == TaskStatusPending {
			result = append(result, task)
		}
	}
	return q.sortPending(result)
}

// GetTasksByStatus returns all tasks with the given status.
func (q *TaskQueue) GetTasksByStatus(status TaskStatus) []*Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var result []*Task
	for _, task := range q.ordered {
		if task.Status == status {
			result = append(result, task)
		}
	}
	return result
}

// GetAllTasks returns all tasks.
func (q *TaskQueue) GetAllTasks() []*Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	result := make([]*Task, 0, len(q.tasks))
	for _, task := range q.ordered {
		result = append(result, task)
	}
	return result
}

// processingRank orders statuses by when the queue touches them: RUNNING
// tasks are executing now, ASSIGNED tasks are claimed and about to run,
// PENDING tasks wait their turn, and settled tasks are done with.
func processingRank(status TaskStatus) int {
	switch status {
	case TaskStatusRunning:
		return 0
	case TaskStatusAssigned:
		return 1
	case TaskStatusPending:
		return 2
	default:
		return 3
	}
}

// GetAllTasksOrdered returns every task in the order the queue will get
// processed (issue #268): RUNNING first, then ASSIGNED (claimed, about to
// start), then PENDING in the same order NextPendingTask would drain them
// (preference-filter matches first, then priority, then FIFO within a
// priority), and finally settled tasks oldest first. Priority changes take
// effect on the next read, so a re-prioritised task leaves its old slot
// without any reshuffle.
func (q *TaskQueue) GetAllTasksOrdered() []*Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	result := make([]*Task, 0, len(q.ordered))
	result = append(result, q.ordered...)
	matches := q.preferenceMatches(result)
	sort.SliceStable(result, func(i, j int) bool {
		ri, rj := processingRank(result[i].Status), processingRank(result[j].Status)
		if ri != rj {
			return ri < rj
		}
		if ri == processingRank(TaskStatusPending) {
			// Within the pending band the queue drains by the same key
			// NextPendingTask uses.
			return lessPending(matches, result[i], result[j])
		}
		return result[i].CreatedAt.Before(result[j].CreatedAt)
	})
	return result
}

// GetAssignedGuest returns the guest ID assigned to a task.
func (q *TaskQueue) GetAssignedGuest(taskID string) (string, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return "", false
	}
	return task.AssignedTo, true
}

// GetGuestTasks returns all tasks assigned to a guest.
func (q *TaskQueue) GetGuestTasks(guestID string) []*Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var result []*Task
	for _, task := range q.tasks {
		if task.AssignedTo == guestID {
			result = append(result, task)
		}
	}
	return result
}

// Count returns the total number of tasks.
func (q *TaskQueue) Count() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.tasks)
}

// CountByStatus returns the number of tasks in a given status.
func (q *TaskQueue) CountByStatus(status TaskStatus) int {
	q.mu.RLock()
	defer q.mu.RUnlock()

	count := 0
	for _, task := range q.tasks {
		if task.Status == status {
			count++
		}
	}
	return count
}

// Remove removes a task from the queue.
func (q *TaskQueue) Remove(taskID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, exists := q.tasks[taskID]; !exists {
		return fmt.Errorf("task %s not found", taskID)
	}

	delete(q.tasks, taskID)

	// Remove from ordered list
	for i, task := range q.ordered {
		if task.ID == taskID {
			q.ordered = append(q.ordered[:i], q.ordered[i+1:]...)
			break
		}
	}

	q.logf("task removed: %s", taskID)
	return nil
}

// validTransition checks if a status transition is valid.
func (q *TaskQueue) validTransition(from, to TaskStatus) bool {
	validTransitions := map[TaskStatus][]TaskStatus{
		TaskStatusPending:    {TaskStatusAssigned, TaskStatusCancelled},
		TaskStatusAssigned:   {TaskStatusRunning, TaskStatusCancelled, TaskStatusPending, TaskStatusIncomplete},
		TaskStatusRunning:    {TaskStatusCompleted, TaskStatusFailed, TaskStatusCancelled, TaskStatusPending, TaskStatusIncomplete},
		TaskStatusCompleted:  {},
		TaskStatusFailed:     {},
		TaskStatusCancelled:  {},
		TaskStatusIncomplete: {},
	}

	allowed, ok := validTransitions[from]
	if !ok {
		return false
	}

	for _, s := range allowed {
		if s == to {
			return true
		}
	}
	return false
}

// lessPending is the queue's single definition of pending drain order:
// tasks matching the preference filter first (issue #281), then priority
// (lower priorityValue = higher priority), then FIFO by creation time.
// matches is the table built by preferenceMatches for the tasks being
// ordered, so a task's text is weighed against the filter once per read
// rather than once per comparison. sortPending and GetAllTasksOrdered share
// this comparator so the displayed order cannot drift from what
// NextPendingTask drains (issue #268). Tasks absent from the table — any
// task at all when no filter is set, and every task when none matches —
// order by priority and FIFO alone: the filter is a preference, never a
// suppression.
func lessPending(matches map[*Task]bool, a, b *Task) bool {
	if am, bm := matches[a], matches[b]; am != bm {
		return am // matches drain first, in ordinary order among themselves
	}
	vi, vj := priorityValue(a.Priority), priorityValue(b.Priority)
	if vi != vj {
		return vi < vj // lower value = higher priority
	}
	return a.CreatedAt.Before(b.CreatedAt)
}

// SetPreferenceFilter sets the task preference filter (issue #281). The
// value is trimmed; an empty filter clears it and restores plain queue
// ordering. Matching is a case-insensitive substring test, so no pattern
// syntax is interpreted here.
func (q *TaskQueue) SetPreferenceFilter(filter string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.prefFilter = strings.TrimSpace(filter)
	if q.prefFilter == "" {
		q.logf("task preference filter cleared")
	} else {
		q.logf("task preference filter set to %q", q.prefFilter)
	}
}

// PreferenceFilter returns the current preference filter as set, or the
// empty string when none is active.
func (q *TaskQueue) PreferenceFilter() string {
	q.mu.RLock()
	defer q.mu.RUnlock()

	return q.prefFilter
}

// preferenceMatches decides the preference filter once per pending task in
// a single O(N) pass, so a sort costs one weighing per task rather than one
// per comparison. Tasks that are not pending are left out of the table:
// only the pending band consults it, and their text is never scanned.
// The needle is lowercased once here rather than per call. The caller must
// hold at least q.mu.RLock.
func (q *TaskQueue) preferenceMatches(tasks []*Task) map[*Task]bool {
	if q.prefFilter == "" {
		return nil
	}
	needle := strings.ToLower(q.prefFilter)
	matches := make(map[*Task]bool, len(tasks))
	for _, task := range tasks {
		if task.Status == TaskStatusPending {
			matches[task] = matchesPreference(task, needle)
		}
	}
	return matches
}

// matchesPreference reports whether any one of the task's fields carries
// the lowercased filter needle. The fields weighed are those an operator
// would type a fragment of: repository, title, prompt, persona and tags.
// Each is tested on its own, so the rule is the documented one — a
// substring of *each* field — and no needle straddling a field boundary
// can match the drain without matching the client-side list filter (which
// weighs the same fields per-field, in web/static/index.html).
func matchesPreference(task *Task, needle string) bool {
	for _, field := range []string{
		task.RepoRef, task.Title, task.Prompt, task.Persona, strings.Join(task.Tags, " "),
	} {
		if strings.Contains(strings.ToLower(field), needle) {
			return true
		}
	}
	return false
}

// sortPending sorts pending tasks by the queue's drain key: preference
// filter matches first, then priority (highest first), then creation time
// (FIFO within same priority). The caller must hold at least q.mu.RLock.
func (q *TaskQueue) sortPending(tasks []*Task) []*Task {
	matches := q.preferenceMatches(tasks)
	sort.SliceStable(tasks, func(i, j int) bool {
		return lessPending(matches, tasks[i], tasks[j])
	})
	return tasks
}

// NextPendingTask returns the next pending task by the queue's drain key:
// preference-filter matches first, then priority (highest first), then
// creation time (FIFO within same priority).
func (q *TaskQueue) NextPendingTask() *Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var pending []*Task
	for _, task := range q.ordered {
		if task.Status == TaskStatusPending {
			pending = append(pending, task)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	q.sortPending(pending)
	return pending[0]
}

// NextPendingTaskForTags returns the next pending task that matches the
// required tags, ordered by the queue's drain key: preference-filter
// matches first, then priority (highest first), then creation time (FIFO
// within same priority).
func (q *TaskQueue) NextPendingTaskForTags(requiredTags []string) *Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var pending []*Task
	for _, task := range q.ordered {
		if task.Status != TaskStatusPending {
			continue
		}
		if !q.matchesTags(task.Tags, requiredTags) {
			continue
		}
		pending = append(pending, task)
	}
	if len(pending) == 0 {
		return nil
	}
	q.sortPending(pending)
	return pending[0]
}

// matchesTags checks if the task tags match all required tags.
// A task with no tags matches any required tags (no requirements).
func (q *TaskQueue) matchesTags(taskTags, requiredTags []string) bool {
	if len(taskTags) == 0 {
		return true
	}

	tagSet := make(map[string]struct{}, len(taskTags))
	for _, tag := range taskTags {
		tagSet[tag] = struct{}{}
	}

	for _, req := range requiredTags {
		if _, ok := tagSet[req]; !ok {
			return false
		}
	}
	return true
}
