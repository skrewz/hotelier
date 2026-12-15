# Hotelier — Ephemeral YOLO Guest Queue

> Autonomous AI development infrastructure with ephemeral guest queuing via JSON-RPC.



## Overview

Hotelier is a distributed task orchestration system that manages ephemeral
autonomous AI guests ("machines") for development work. Guests register
themselves with the system, declare their capabilities, receive tasks, execute
them against target repositories, stream logs back to the host, and submit
final results.


## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        CHECK-IN HOST                            │
│                                                                 │
│  ┌───────────────┐    ┌──────────────────┐    ┌──────────────┐  │
│  │    JSON-RPC   │    │   Task Queue     │    │     UI       │  │
│  │   Endpoints   │◄──►│   & Scheduling   │◄──►│   (Web)      │  │
│  └───────┬───────┘    └──────────────────┘    └──────────────┘  │
│          │                                                      │
│          │  log streams, results                                │
│          ▼                                                      │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │                     Guest Registry                       │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
               │                │                │
               │                │                │
          ┌────┴──────┐    ┌────┴──────┐    ┌────┴──────┐
          │ Machine 1 │    │ Machine 2 │    │ Machine N │
          │  (Guest)  │    │  (Guest)  │    │  (Guest)  │
          └───────────┘    └───────────┘    └───────────┘
```


## Components

### 1. Check-In Host (Server)

The central orchestrator. All guests and clients communicate with it.

#### Responsibilities

- **Guest Registration**: Accept guest check-ins, store capabilities/tags,
  track liveness.
- **Task Scheduling**: Match incoming tasks to available guests based on tags.
- **Task Dispatch**: Push tasks to guests via JSON-RPC.
- **Log Ingestion**: Receive streaming logs from executing guests.
- **Result Collection**: Accept final task results from guests.
- **UI Hosting**: Serve a web interface for human operators to monitor and
  manage the system.

#### Sub-Components

| Sub-Component     | Description                                                  |
|-------------------|--------------------------------------------------------------|
| **JSON-RPC API**  | Bidirectional JSON-RPC endpoints for guest communication.   |
| **Task Queue**    | In-memory (or persistent) queue holding pending tasks.       |
| **Guest Registry**| Tracks connected guests, their tags, capabilities, status.  |
| **Web UI**        | Dashboard for humans to submit tasks, view guest status,    |
|                   | watch live logs, and review results.                         |

---

### 2. Guest Client Library

A library/sdk that guests use to connect to the Check-In Host. Any machine that
wants to participate in the queue runs this library.

#### Responsibilities

- **Register / Check In**: Connect to the host and announce available
  capabilities (tags).
- **Poll / Subscribe**: Listen for incoming tasks via JSON-RPC.
- **Execute Task**: Perform the work described in the task prompt against the
  target repositories.
- **Stream Logs**: Push execution logs back to the host in real time.
- **Submit Result**: Send the final output / patch / report back to the host
  upon completion (success or failure).
- **Heartbeat**: Periodically signal liveness to the host.

---

### 3. Guests ("Machines")

The actual autonomous AI guests — the worker processes that do the development work.

- Run the **Guest Client Library**.
- Each guest has a set of **tags** describing what it can do.
- Ephemeral by design: guests check in when available, take a task, complete
  it, and become idle (or disconnect).

---

## Tags & Capabilities

When a guest checks in, it declares one or more tags. The scheduler uses these
to route tasks.

| Tag               | Description                                              |
|-------------------|----------------------------------------------------------|
| `business-default`| Standard business-application development (default tag). |
| `android`         | Guest is equipped for Android development tasks.         |
| `podman`          | Guest runs nested container runtimes, so **every** task's jail there runs in range-mapped mode (issue #306; host-side prerequisites apply — see the README jail section). A task carrying it gets the same map. |
| *(custom)*        | Any additional capability tag the guest supports.        |

Tags are flexible — new ones can be added as guests gain new capabilities.

---

## Task Schema

A task pushed to a guest contains at minimum:

| Field       | Type     | Description                                       |
|-------------|----------|---------------------------------------------------|
| `id`        | `string` | Unique task identifier.                           |
| `repos`     | `string[]` | List of repository URLs/paths the guest should work with. |
| `prompt`    | `string` | Natural-language instructions for the guest.      |
| `tags`      | `string[]` | Required tag(s) the assigned guest must have.     |
| `status`    | `string` | `pending` → `assigned` → `running` → `completed` / `failed` / `incomplete` |
| `created_at`| `timestamp` | When the task was created.                      |
| `assigned_to`| `string` | ID of the guest assigned (after assignment).      |

*Additional fields may be added as the system evolves.*

---

## Guest Workflow

```
Guest starts
    │
    ▼
┌──────────────┐     ┌───────────────┐     ┌──────────────┐
│  Check In    │────►│  Register     │────►│  Declare     │
│  (connect)   │     │  capabilities │     │  tags        │
└──────────────┘     └───────────────┘     └──────────────┘
                                              │
                                              ▼
                                       ┌──────────────┐
                                       │  Wait for    │
                                       │  task        │
                                       └──────┬───────┘
                                              │
                    ┌─────────────────────────┘
                    ▼
            ┌──────────────┐
            │ Receive Task │
            │ (repos +     │
            │  prompt +    │
            │  tags)       │
            └──────┬───────┘
                   │
                   ▼
            ┌──────────────┐     ┌───────────────┐
            │  Execute     │────►│  Stream Logs  │
            │  Work        │     │  to Host      │
            └──────┬───────┘     └───────────────┘
                   │
          ┌────────┴────────┐
          │                 │
          ▼                 ▼
   ┌──────────────┐  ┌──────────────┐
   │  Success     │  │  Failure     │
   └──────┬───────┘  └──────┬───────┘
          │                 │
          ▼                 ▼
   ┌──────────────────────────────┐
   │  Submit Final Result to Host │
   └──────────────────────────────┘
          │
          ▼
   ┌──────────────┐
   │  Idle /      │
   │  Disconnect  │
   └──────────────┘
```

---

## JSON-RPC Interface

The Check-In Host exposes JSON-RPC methods for guest communication.

### Guest → Host Methods

| Method              | Direction   | Description                              |
|---------------------|-------------|------------------------------------------|
| `guest.register`    | Guest→Host  | Check in with tags, name, host, resumed. |
| `guest.unregister`  | Guest→Host  | Disconnect / deregister.                 |
| `guest.heartbeat`   | Guest→Host  | Liveness ping.                           |
| `guest.log`         | Guest→Host  | Push a log entry (chunk).                |
| `guest.result`      | Guest→Host  | Submit final task result (owner only).   |
| `guest.cancelled`   | Guest→Host  | Report what a `task.cancel` acted on.    |

`resumed` (issue #253) tells the host whether the process registering has
done so before. With a configured guest `id` an id the registry already holds
can be a brand-new process, and only the process knows that: a reconnect is
reconciled against the task queue, a fresh registration has its stale task
reference dropped.

`task.cancel` carries `task_id`, a human `reason`, and an `intent`: `cancel`
(the default) ends the task, `revoke` only takes the claim back because the
host is re-queuing the task (issue #252). The guest's `guest.cancelled`
confirmation names the task it acted on, echoes that intent, and reports the
`action` it took — see Claim Revocation below.

### Host → Guest Methods

| Method              | Direction   | Description                              |
|---------------------|-------------|------------------------------------------|
| `task.assign`       | Host→Guest  | Push a task to the guest.                |
| `task.cancel`       | Host→Guest  | Cancel a task, or revoke its claim.      |

### Host → Client (UI) Methods

| Method              | Direction   | Description                              |
|---------------------|-------------|------------------------------------------|
| `task.submit`       | Client→Host | Human operator submits a new task.       |
| `task.list`         | Client→Host | Query pending / active / completed tasks.|
| `guest.list`        | Client→Host | Query registered guests.                 |
| `task.logs`         | Client→Host | Subscribe to live logs for a task.       |

---

## Communication Flow Diagram

```
 Human Operator              Check-In Host                Guest Machine
 ──────────────             ──────────────               ─────────────
      │                          │                          │
      │  task.submit             │                          │
      ├─────────────────────────►│                          │
      │                          │                          │
      │                          │  task.assign             │
      │                          ├─────────────────────────►│
      │                          │                          │
      │                          │  guest.log (stream)      │
      │                          │◄─────────────────────────┤
      │  task.logs (subscribe)   │                          │
      ├─────────────────────────►│                          │
      │◄─────────────────────────┤                          │
      │  log chunks              │                          │
      │                          │                          │
      │                          │  guest.result            │
      │                          │◄─────────────────────────┤
      │                          │                          │
      │  task status updated     │                          │
      │◄─────────────────────────┤                          │
```

---

## State Model

### Guest State

```
DISCONNECTED → REGISTERED → IDLE → RUNNING → IDLE → (DISCONNECTED)
```

- **DISCONNECTED**: Not connected to the host.
- **REGISTERED**: Connected, heartbeating, but no active task.
- **IDLE**: Registered, and free — available to accept a task.
- **RUNNING**: Currently executing a task.

A guest may also **hold a claim it has not started**: the host has assigned
a task (task `ASSIGNED`) and the guest holds it without having begun
execution — for example while the guest-side dispatcher waits for its
current task to finish before starting the next. The host accounts for
this: availability is a fact about the guest, evaluated by a single
predicate (`registry.AvailableForAssignment`) that every assignment path
consults. A guest is available only when it holds no claim **and** its
heartbeat reports no task as executing. `IDLE` means what the machine
above says it means — registered, and free — and is never set as a side
effect of clearing a task reference; only paths where the guest is
verifiably finished (result received, decline, explicit re-queue,
reconcile on reconnect) release a guest to `IDLE`.

The guest's heartbeat is a **liveness signal, not an assignment**. It
names the task the guest reports as executing; that report is recorded
(`heartbeat_task_id` on `/api/guests`) and never overwrites the server's
assignment record. It is recorded against the guest whose connection
carried it, never against whichever name the message typed: the
connection is the only identity the reporter does not choose, and the
same holds for the report a guest sends when its task ends. The name still
travels in those payloads — a guest binary and its host are upgraded
separately, and a host that predates this change reads it — but nothing here
takes identity from it. A report differing from the assignment is a mismatch
to surface — logged and
flagged via `heartbeat_task_mismatch`, and answered by taking the claim
back from whoever made it, whenever the host can place them (see Claim
Revocation below) — and is never resolved by silently deleting
an assignment. Similarly, the stuck-task sweep treats a guest still pointing
at a terminal or reassigned task as a failed assertion: it logs and
leaves the state alone, because mutating it was the re-queue loop of
issue #251.

### Task State

```
PENDING → ASSIGNED → RUNNING → COMPLETED
                         ├── FAILED
                         └── INCOMPLETE (only with max_task_nudges: 0)

RUNNING ──settles without report_done──▶ nudge ──▶ RUNNING
```

A run settles in `COMPLETED` only when the agent declared itself finished
through the `report_done` extension tool the guest registers in every
session (via `pi --extension`). A subprocess that exits non-zero or
without settling is `FAILED`.

A run that settles cleanly without ever calling `report_done` — the
signature of a provider stream truncated at a valid stop, where the agent
believed it finished but never said so (issue #312) — is not the end of the
story. The session is still alive in RPC mode, so the guest writes a nudge
prompt into it, starting a new run over the same conversation history, and
does so up to `max_task_nudges` times (five by default, issue #313). Such a
settle therefore normally ends in `COMPLETED` after a nudge, and in
`FAILED` once the ceiling is spent or a nudge cannot be delivered at all.
`INCOMPLETE` is the terminal form of that settle, reachable only with
`max_task_nudges: 0`, where the guest sends no nudge at all.

### Claim Revocation

A task that moves from `ASSIGNED`/`RUNNING` back to `PENDING` has to take its
claim with it. Every such transition — the stuck-task probe, a lost
connection, an assignment that failed to be delivered — sends `task.cancel`
to the holder first, carrying the task ID, a reason and `intent: "revoke"`.
The notification is a no-op on a guest that does not hold the task, so it is
safe to send on every path and safe to retry.

The guest resolves a cancel against the task **it names**, never against
whatever happens to be running: the named task running is aborted
(`cancelled_while_running`), a claim held but not started is dropped and will
never run there (`cancelled_before_start`), and a task the guest does not hold
changes nothing (`not_held`). Its `guest.cancelled` confirmation names the
task it acted on and echoes the intent, so a revocation never cancels a task
that is already back in the queue, and a confirmation from a guest that holds
nothing never ends another guest's task.

The intent is resolved host-side even when the guest cannot echo it: a guest
that predates the field sends neither `action` nor `intent`, so the host
remembers the intent of the last `task.cancel` it sent for a task and
resolves an intent-less confirmation against that record rather than
defaulting it to a cancel. Three revocation reasons exist — `re-queued`,
`connection lost` and `claim mismatch`. The first two go to the holder at
the moment the task leaves its hands, which is why a `reassigned` reason
would have no path able to send it: a revocation is never still in flight
when the task lands elsewhere. The third answers a guest that asserts it is
working on a task the host has assigned elsewhere, already closed, or has no
record of at all — the orphan a dropped socket leaves behind, which keeps
running side effects until it is told otherwise (issue #304). It goes to
whoever made the assertion rather than to whoever the assertion names, and
leaves the assignment exactly where it was: taking a claim back is not a way
to move one. A claim the host cannot place at all — a socket that never
registered, or an orphan whose re-registration moved the mapping on — is
refused without a revoke, because a revoke has to name a claimant: the refusal
is what the log carries for those.

Both surfaces that hear such an assertion ask once and then wait for the
confirmation, because a task that contradicts an assignment contradicts every
later heartbeat for it too. Any `task.cancel` outstanding for the task holds
the ask off, a user's cancel included — that one asks more, and its record is
what the holder's confirmation resolves against. An ask nobody confirms is
repeated after a while rather than held forever: a claimant that cannot
confirm is the very guest this revocation exists to reach — a stalled
executor, or one whose confirmation was lost on a socket already dying
(issue #304). The window is comfortably longer than a heartbeat interval, so
a claimant that is answering is never asked twice. The outstanding record is
per-task while the ask names one claimant: a second claimant's first
contradicting claim may wait out at most that window before it too is told
to stop.

The guest's reply stays the authority on whether it stopped; the host's
acknowledgement is the authority on whether the work is still its own. A
revocation of a task that is already running is therefore reported as
`cancelled_while_running`, but the aborted guest sends no `guest.result` for
it: the abort is not a task failure, and a result would let the guest the
host just took the claim from decide the fate of a task another guest may
already be running. A refused `task.acknowledge` is a decision, not a
transport hiccup: the guest logs that the claim was not honoured and drops
it rather than running work the host has closed. The transport case is the
retry and reconnect work's.

The outcomes are counted and served on `/api/guests` as `stats`
(`cancelled_while_running`, `cancelled_before_start`, `ack_refusals`). The two
action counters cover every `task.cancel` the guest confirms — revocations and
host-requested cancels together, since the guest answers the same way either
way — so `ack_refusals` is the number that signals a recurrence of #252: a guest
running work the host has already closed.

---

## Extensibility

- **New Tags**: Guests can declare arbitrary capability tags at check-in.
- **New Task Fields**: The task schema is open for extension.
- **New Guest Types**: Any machine running the client library can join the pool.
- **Persistent Storage**: The host's in-memory state can be backed by a database for durability.
