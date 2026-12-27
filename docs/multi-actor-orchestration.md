# Multi-Actor Sessions & Multi-Actor Orchestration

This document describes the multi-actor execution model introduced by
`0013_multi_actor.sql` and the control-plane HTTP APIs that expose it.

## 1. Architecture: 1 Session <-> N Actors + Standalone Actors

A **Session** remains the long-lived conversation / API surface (messages,
events, turns). An **Actor** is the durable execution identity that owns worker
assignment, runtime configuration, `/agent-home` checkpoints, and a lifecycle
state machine.

```text
                         +-----------------------+
                         |       Session         |
                         |  (chat / standalone)  |
                         +-----------+-----------+
                                     |
              +----------------------+----------------------+
              |                      |                      |
        +-----v-----+          +-----v-----+          +-----v-----+
        |  Primary  |          |  Worker   |          |  Forked   |
        |  Actor    |          |  Actor    |          |  Actor    |
        | primary   |          | worker /  |          | fork      |
        | is_primary|          | role=...  |          | parent=.. |
        +-----------+          +-----------+          +-----------+

        +----------------------------+
        |      Standalone Actor      |
        |  session_id = NULL / ""    |
        |  created for direct use or |
        |  orchestration tasks       |
        +----------------------------+
```

### Sessions are backwards compatible

- `POST /v1/sessions` creates the initial **primary** actor with
  `name="primary"`, `role="primary"`, `is_primary=true`.
- `GET /v1/sessions/{id}` still returns `"actor"` (the primary actor), and now
  also returns `"actors"` (all actors attached to the session, primary first).
- A session may own one primary actor plus zero or more additional worker or
  forked actors. A session's primary actor cannot be deleted.
- **Standalone actors** have an empty `session_id`. They can be created, forked,
  listed, inspected, suspended, deleted, and driven with turns without belonging
  to a chat session. When a standalone actor runs a turn (directly or through an
  orchestration), the control plane creates a backing session with
  `kind="standalone"` and `title="actor:<actor_id>"` so turn/message/event
  storage remains uniform.

### Per-actor execution and concurrency

Turns carry both:

- `actor_id` — the submitting user / principal (existing field), and
- `execution_actor_id` — the target execution actor.

The per-session single-active-turn guard was replaced by a **per-actor guard**
(`ActiveTurnForActor`):

- Two different actors in the **same session** can run turns simultaneously.
- The same actor can only run one active turn (`queued` or `running`) at a time.
  A conflicting request returns `409 Conflict`.
- For legacy sessions/turns without actor rows, the fallback path still uses
  the session-wide `ActiveTurn` check.
- `POST /v1/sessions/{id}/turns` resolves the target actor from the optional
  `actor_id` in the body. If omitted, it uses the session's primary actor.
- `POST /v1/sessions/{id}/interrupt` accepts an optional JSON body and/or query
  parameters `actor_id` and `turn_id`. With no selector it targets the primary
  actor first and falls back to the legacy session-wide active turn, preserving
  old client behavior.

## 2. Workspace Strategy

Workspaces are tenant-scoped persistent directories shared across sessions.
Because multiple actors may execute concurrently, callers choose a workspace
strategy per actor / task:

1. **Isolated fork workspace (recommended for parallel writes)**
   - A new actor or orchestration task can requests
     `fork_workspace: true` (or an actor fork defaults to forking when the
     source actor has a workspace).
   - The control plane copies the source workspace manifest (excluding the
     `.workspace` projection tree) into a new `ws_...` workspace row. Actors then
     write independently with no cross-actor interference.
   - For direct `POST /v1/actors`, source selection order is:
     `source_workspace_id` -> `workspace_id` -> parent actor's workspace ->
     session's workspace.
   - For `POST /v1/actors/{id}/fork`, the source actor's workspace is forked by
     default (`fork_workspace` omitted or `true`); passing `fork_workspace:false`
     or an explicit `workspace_id` shares/selects another workspace.

2. **Explicit shared workspace**
   - Pass `workspace_id` to attach actors to the same workspace.
   - Shared workspace writes are serialized by the existing workspace lease and
     fencing token (`workspace_leases` / `AcquireWorkspaceLease` /
     `ValidateWorkspaceWrite`): a single writer lease with a monotonic fencing
     token prevents two sandbox Pods from dehydrating over each other.
   - Concurrent actors in the same session can still run turns, but writes to a
     shared workspace are serialized by the single-writer lease.

3. **Inherited workspace**
   - A session-attached actor with no `workspace_id` inherits the session's
     workspace.
   - A standalone actor with no workspace gets the caller's default workspace
     (`EnsureDefaultWorkspace`).

4. **No blob store / lightweight environments**
   - When no workspace blob store is configured, forking creates a new workspace
     row in the store as a fallback. A missing source workspace fails clearly
     (`404`/`400`).

## 3. Events, Audit, and Access Control

Actor and orchestration lifecycle events are written to the session event
stream (and published on the broker) when the resource is session-scoped:

| Event | When |
|---|---|
| `actor.created` | Session-attached actor created via `/v1/actors` or orchestration |
| `actor.forked` | Session-attached actor forked via `/v1/actors/{id}/fork` or orchestration |
| `actor.deleted` | Session-attached actor deleted |
| `orchestration.started` | Session-scoped orchestration created |
| `orchestration.completed` | Orchestration reaches a terminal non-canceled state during refresh |
| `orchestration.canceled` | Orchestration canceled |
| `turn.queued` | Turn submitted (now includes `execution_actor_id`) |
| `turn.canceled` | Turn interrupted / orchestration canceled |

Audit actions: `actor.create`, `actor.update`, `actor.fork`, `actor.delete`,
`actor.suspend`, `orchestration.create`, `orchestration.cancel` (plus existing
`turn.submit`, `turn.interrupt`, `session.*`).

Access control summary:

- Listing actors / sessions/orchestrations / reading turns requires tenant auth
  (and session read access when session-scoped).
- Creating actors, forking actors, submitting turns, and creating orchestrations
  require a writable tenant role (`canWrite`, i.e. not `viewer`), plus session
  write access when session-scoped.
- Updating or deleting an actor requires tenant owner/admin, or session manage
  access (session owner) when attached to a session.
- Suspending an actor uses the same manage rule as update/delete.

## 4. REST API Reference

All endpoints are under `/v1` and require the standard API key auth middleware.
Errors are JSON `{"error":"..."}`. IDs use `act_`, `sess_`, `turn_`, `orch_`,
`otask_`, `ws_` prefixes.

### 4.1 Actors

#### Create actor — `POST /v1/actors`

Creates a standalone actor (`session_id` omitted/empty) or a session-attached
actor. Requires write role; attached sessions require session write access and
must not be archived. `agent_id` defaults to the session's `agent_id` when
attached. `role` defaults to `"worker"`; `is_primary` is always `false`.

```json
POST /v1/actors
{
  "session_id": "sess_0123456789abcdef",
  "agent_id": "agent_1",
  "name": "researcher",
  "role": "worker",
  "workspace_id": "ws_0123456789abcdef",
  "fork_workspace": true,
  "source_workspace_id": "ws_0123456789abcdef",
  "parent_actor_id": "act_aaaaaaaaaaaaaaaa",
  "runtime_class": "gvisor",
  "fidelity": "rootfs",
  "sandbox_config": {"cpu_limit": "2", "memory_limit_mb": 2048},
  "metadata": {"team": "research"}
}
```

`201 Created`:

```json
{
  "actor": {
    "actor_id": "act_bbbbbbbbbbbbbbbb",
    "tenant_id": "tenant_t",
    "session_id": "sess_0123456789abcdef",
    "agent_id": "agent_1",
    "workspace_id": "ws_cccccccccccccccc",
    "name": "researcher",
    "role": "worker",
    "is_primary": false,
    "parent_actor_id": "act_aaaaaaaaaaaaaaaa",
    "status": "suspended",
    "fidelity": "rootfs",
    "runtime_class": "gvisor",
    "runtime_config": {"cpu_limit": "2", "memory_limit_mb": 2048},
    "metadata": {"team": "research"},
    "created_at": "2026-12-19T12:00:00Z",
    "updated_at": "2026-12-19T12:00:00Z"
  },
  "workspace": {
    "workspace_id": "ws_cccccccccccccccc",
    "name": "research fork",
    "slug": "ws-cccccccc",
    "status": "active"
  }
}
```

`workspace` is the newly created fork workspace (or `null` when no new
workspace was created). Standalone creation with no `workspace_id` returns
`"workspace": null`.

#### List actors — `GET /v1/actors`

Query parameters: `session_id`, `standalone=true`, `status`, `role`, `limit`
(default `100`, max `500`).

```json
GET /v1/actors?session_id=sess_0123456789abcdef&role=worker&limit=50
```

```json
{
  "actors": [
    {
      "actor_id": "act_bbbbbbbbbbbbbbbb",
      "session_id": "sess_0123456789abcdef",
      "role": "worker",
      "name": "researcher",
      "status": "suspended",
      "runtime_class": "gvisor",
      "fidelity": "rootfs"
    }
  ]
}
```

#### Get actor — `GET /v1/actors/{id}`

Returns the actor plus the active worker (or `null`) and recent actor
snapshots. Requires session read access when the actor is attached to a session.

```json
{
  "actor": {
    "actor_id": "act_bbbbbbbbbbbbbbbb",
    "session_id": "sess_0123456789abcdef",
    "role": "worker",
    "status": "running",
    "worker_id": "wrk_0123456789abcdef",
    "idle_since": "2026-12-19T12:01:00Z"
  },
  "worker": {
    "id": "wrk_0123456789abcdef",
    "pool": "claude-sandbox-pool-gvisor",
    "status": "active",
    "actor_id": "act_bbbbbbbbbbbbbbbb"
  },
  "snapshots": []
}
```

#### Update actor — `PATCH /v1/actors/{id}`

Tenant owner/admin, or session owner when attached. Supports runtime/fidelity
updates (`runtime_class`, `fidelity`, `runtime_config`), metadata updates
(`name`, `role`, `metadata`), and shares the exact implementation with
`PATCH /v1/sessions/{id}/actor`. Guards using the actor's own active turn
(`ActiveTurnForActor`), so an idle secondary actor can be updated while another
actor in the same session is running. A warm idle actor is suspended before a
runtime change; changing runtime class/fidelity/config (or downgrading memory)
invalidates the superseded snapshot.

```json
PATCH /v1/actors/act_bbbbbbbbbbbbbbbb
{
  "runtime_class": "kata-qemu",
  "fidelity": "rootfs",
  "name": "researcher-2",
  "role": "reviewer",
  "metadata": {"team": "review"}
}
```

`200 OK`:

```json
{
  "actor": {
    "actor_id": "act_bbbbbbbbbbbbbbbb",
    "runtime_class": "kata-qemu",
    "fidelity": "rootfs",
    "name": "researcher-2",
    "role": "reviewer",
    "status": "suspended"
  },
  "invalidated_snapshot_id": "asnap_0123456789abcdef"
}
```

#### Delete actor — `DELETE /v1/actors/{id}`

Tenant owner/admin, or session owner when attached. Rejects:

- session primary actor (`is_primary && session_id != ""`) -> `409`
  `"cannot delete session primary actor"`;
- active turn for the actor -> `409`;
- transient `resuming`/`suspending`, or `running` with no `idle_since` -> `409`.

A warm idle actor (`running` + `idle_since` + `worker_id`) is suspended first
(`SuspendWarmIdleActor(..., false)` or store release+suspend fallback).

```json
{ "deleted": true, "actor_id": "act_bbbbbbbbbbbbbbbb" }
```

#### Fork actor — `POST /v1/actors/{id}/fork`

Requires write role, read access to the source actor's session (if any), and
write access to the target session (if any). Rejects when the source actor has an
active turn (`409`). Target session selection: `standalone:true` -> sessionless;
`session_id` -> that session; otherwise keeps the source actor's session.
Workspace defaults to forking the source workspace; `fork_workspace:false`
shares it, and an explicit `workspace_id` overrides. Copies
`checkpoint_snapshot_id`, `checkpoint_version`, `native_id`, `native_harness`,
and `runtime_config`; `last_snapshot_id` is copied only when `runtime_class` is
unchanged. Defaults: `role="fork"`, `name="<source>-fork"`, `parent_actor_id`
set to the source actor.

```json
POST /v1/actors/act_bbbbbbbbbbbbbbbb/fork
{
  "standalone": false,
  "session_id": "sess_0123456789abcdef",
  "name": "researcher-branch",
  "role": "fork",
  "fork_workspace": true,
  "runtime_class": "gvisor",
  "fidelity": "rootfs",
  "metadata": {"purpose": "what-if"}
}
```

`201 Created`:

```json
{
  "actor": {
    "actor_id": "act_dddddddddddddddd",
    "session_id": "sess_0123456789abcdef",
    "parent_actor_id": "act_bbbbbbbbbbbbbbbb",
    "name": "researcher-branch",
    "role": "fork",
    "is_primary": false,
    "status": "suspended",
    "checkpoint_version": 3,
    "runtime_class": "gvisor",
    "fidelity": "rootfs"
  },
  "workspace": {"workspace_id": "ws_eeeeeeeeeeeeeeee", "name": "researcher-branch", "slug": "ws-eeeeeeee"}
}
```

#### Suspend actor — `POST /v1/actors/{id}/suspend`

Explicitly suspends a warm idle actor. If already `suspended`, returns `200`
idempotently. Rejects active turns, transient states, or non-idle running actors
(`409`). Calls `SuspendWarmIdleActor(..., fidelity == "memory")`, with a
store-only release+suspend fallback.

```json
{ "actor": { "actor_id": "act_bbbbbbbbbbbbbbbb", "status": "suspended" } }
```

#### Submit turn to an actor — `POST /v1/actors/{id}/turns`

Works for both session-attached and standalone actors. Requires write role and
session write access when the actor is attached to a session. Rejects when the
actor already has an active turn (`409`). For standalone actors, a backing
`kind="standalone"` session is created and returned in `session_id`.

```json
POST /v1/actors/act_bbbbbbbbbbbbbbbb/turns
{
  "client_msg_id": "cm_1",
  "message": {
    "role": "user",
    "parts": [{"type": "text", "text": "Summarize the repository."}]
  }
}
```

`202 Accepted`:

```json
{
  "turn_id": "turn_0123456789abcdef",
  "actor_id": "act_bbbbbbbbbbbbbbbb",
  "session_id": "sess_0123456789abcdef",
  "status": "queued",
  "seq": 7
}
```

#### Get turn — `GET /v1/turns/{id}`

For standalone/orchestration polling. Returns the turn, its messages, and
top-level convenience fields.

```json
{
  "turn": {
    "turn_id": "turn_0123456789abcdef",
    "session_id": "sess_0123456789abcdef",
    "execution_actor_id": "act_bbbbbbbbbbbbbbbb",
    "status": "done",
    "finished_at": "2026-12-19T12:00:05Z"
  },
  "messages": [
    {
      "message_id": "msg_0123456789abcdef",
      "session_id": "sess_0123456789abcdef",
      "turn_id": "turn_0123456789abcdef",
      "execution_actor_id": "act_bbbbbbbbbbbbbbbb",
      "role": "assistant",
      "parts": [{"type": "text", "text": "Done."}]
    }
  ],
  "turn_id": "turn_0123456789abcdef",
  "status": "done",
  "session_id": "sess_0123456789abcdef",
  "execution_actor_id": "act_bbbbbbbbbbbbbbbb"
}
```

### 4.2 Session-Scoped Actors and Turns

#### List session actors — `GET /v1/sessions/{id}/actors`

Requires session read access.

```json
{ "actors": [ { "actor_id": "act_...", "is_primary": true, "role": "primary" } ] }
```

#### Create session actor — `POST /v1/sessions/{id}/actors`

Requires session write access and a non-archived session. Same request/response
body as `POST /v1/actors`; `session_id` is taken from the path and `agent_id`
defaults to the session's agent.

#### Submit turn to session actor — `POST /v1/sessions/{id}/turns`

Same as before, with an optional `actor_id` selecting the target execution actor.
If omitted, the session's primary actor is used (legacy test sessions without
actor rows still work). Only the selected actor's active turns block the
request; two different actors in the same session may run concurrently.

```json
POST /v1/sessions/sess_0123456789abcdef/turns
{
  "client_msg_id": "cm_2",
  "actor_id": "act_bbbbbbbbbbbbbbbb",
  "message": {"role": "user", "parts": [{"type": "text", "text": "Run tests."}]}
}
```

`202 Accepted`:

```json
{
  "turn_id": "turn_fedcba9876543210",
  "status": "queued",
  "seq": 8,
  "actor_id": "act_bbbbbbbbbbbbbbbb"
}
```

The `turn.queued` event JSON keeps `"turn_id"` and `"actor_id": <user_id>` and
adds `"execution_actor_id": <target actor id>`.

#### Interrupt — `POST /v1/sessions/{id}/interrupt`

Accepts optional JSON body and/or query params:

```json
POST /v1/sessions/sess_0123456789abcdef/interrupt?actor_id=act_bbbbbbbbbbbbbbbb
{ "turn_id": "turn_fedcba9876543210", "actor_id": "act_bbbbbbbbbbbbbbbb" }
```

Resolution order: explicit `turn_id` (must belong to the session and be
`queued`/`running`, else `409`), else `actor_id` (must belong to the session;
interrupts that actor's active turn), else primary actor's active turn with
fallback to the legacy session-wide active turn. Empty body is valid.

```json
{ "turn_id": "turn_fedcba9876543210", "status": "canceled", "seq": 9 }
```

### 4.3 Multi-Actor Orchestrations

An orchestration fans out one turn to 1–20 actors, either reusing existing
actors, forking source actors, or creating new actors. Pre-validation happens
before any actor/turn is created:

- `1 <= len(tasks) <= 20`
- each task must have `message.parts` or non-empty `prompt` (converted to one
  text part);
- no two tasks may reference the same existing `actor_id`;
- existing actors must exist, respect session scoping (session-attached actors
  must belong to the orchestration session or be standalone), and have no active
  turn (`409`).

#### Create orchestration — `POST /v1/orchestrations` / `POST /v1/sessions/{id}/orchestrations`

The session route forces `req.session_id = {id}` and requires session write
access. The standalone route accepts optional `session_id` in the body (write
access checked when set). Requires write role.

Task target resolution:

- `actor_id`: reuse existing actor.
- `source_actor_id`: fork from that actor (honoring `fork_workspace`,
  `workspace_id`, `name`, `role`, `runtime_class`, `fidelity`; attached to the
  orchestration session when set, otherwise standalone).
- neither: create a new actor (agent defaults to session's `agent_id`; honors
  `agent_id`, `fork_workspace`, `workspace_id`, `name`, `role`,
  `runtime_class`, `fidelity`; `parent_actor_id` set from the request).

Turn session resolution: target actor's session -> orchestration session ->
new `kind="standalone"` backing session per standalone run.

```json
POST /v1/sessions/sess_0123456789abcdef/orchestrations
{
  "title": "Parallel research",
  "parent_actor_id": "act_primary00000000",
  "tasks": [
    {
      "name": "repo-scan",
      "role": "researcher",
      "agent_id": "agent_1",
      "fork_workspace": true,
      "runtime_class": "gvisor",
      "fidelity": "rootfs",
      "prompt": "List risky files and summarize findings."
    },
    {
      "name": "fork-review",
      "role": "reviewer",
      "source_actor_id": "act_bbbbbbbbbbbbbbbb",
      "fork_workspace": true,
      "message": {
        "parts": [{"type": "text", "text": "Review the scanner output."}]
      }
    },
    {
      "name": "existing-worker",
      "actor_id": "act_worker000000000",
      "prompt": "Run the test suite."
    }
  ],
  "wait": false,
  "timeout_seconds": 30
}
```

Without `wait` returns `202 Accepted` with the orchestration and queued tasks:

```json
{
  "orchestration": {
    "orchestration_id": "orch_0123456789abcdef",
    "tenant_id": "tenant_t",
    "session_id": "sess_0123456789abcdef",
    "parent_actor_id": "act_primary00000000",
    "created_by": "user_t",
    "status": "running",
    "title": "Parallel research",
    "tasks": [
      {
        "task_id": "otask_aaaaaaaaaaaaaaaa",
        "orchestration_id": "orch_0123456789abcdef",
        "name": "repo-scan",
        "role": "researcher",
        "actor_id": "act_new000000000000",
        "session_id": "sess_0123456789abcdef",
        "workspace_id": "ws_forked0000000000",
        "turn_id": "turn_aaaaaaaaaaaaaaaa",
        "status": "queued"
      }
    ],
    "created_at": "2026-12-19T12:00:00Z",
    "updated_at": "2026-12-19T12:00:00Z"
  }
}
```

With `"wait": true`, the handler polls every 25ms until all tasks reach a
terminal state or the timeout expires (`timeout_seconds` defaults to 30s,
clamped to 1..120s; respects request cancellation). It returns `200 OK` when the
orchestration is terminal (`completed`, `partial_failed`, `failed`, `canceled`),
otherwise `202 Accepted` with the latest snapshot.

#### List orchestrations — `GET /v1/orchestrations`

Query parameters: `session_id` (requires session read access when supplied),
`limit` (default 100, max 500).

```json
{ "orchestrations": [ { "orchestration_id": "orch_...", "status": "completed", "tasks": [] } ] }
```

#### Get orchestration — `GET /v1/orchestrations/{id}`

Refreshes every task's live status/output from its turn (`GetTurn`) and
messages (`ListMessagesByTurn`, concatenating assistant text parts). Newly
terminal task updates are persisted; the aggregate status is computed and
persisted:

| Task statuses | Aggregate orchestration status |
|---|---|
| any `queued`/`running` | `running` |
| all `done` | `completed` |
| all `failed` | `failed` |
| otherwise some `done` + some `failed` | `partial_failed` |
| any `canceled` (with no pending) | `canceled` |

```json
{
  "orchestration": {
    "orchestration_id": "orch_0123456789abcdef",
    "session_id": "sess_0123456789abcdef",
    "status": "partial_failed",
    "tasks": [
      {
        "task_id": "otask_aaaaaaaaaaaaaaaa",
        "actor_id": "act_new000000000000",
        "turn_id": "turn_aaaaaaaaaaaaaaaa",
        "status": "done",
        "output": "Found 2 risky files.",
        "finished_at": "2026-12-19T12:00:04Z"
      },
      {
        "task_id": "otask_bbbbbbbbbbbbbbbb",
        "actor_id": "act_bbbbbbbbbbbbbbbb",
        "turn_id": "turn_bbbbbbbbbbbbbbbb",
        "status": "failed",
        "error": "turn failed",
        "finished_at": "2026-12-19T12:00:05Z"
      }
    ],
    "finished_at": "2026-12-19T12:00:05Z"
  }
}
```

#### Cancel orchestration — `POST /v1/orchestrations/{id}/cancel`

Requires write role and write access to the orchestration/task sessions. Cancels
all non-terminal (`queued`/`running`) turns: calls `UpdateTurnStatus(...,
canceled)`, appends `turn.canceled`, invokes `Dispatcher.Interrupt`, updates the
task, marks the orchestration `canceled`, emits `orchestration.canceled` when
session-scoped, and audits `orchestration.cancel`.

```json
{
  "orchestration": {
    "orchestration_id": "orch_0123456789abcdef",
    "status": "canceled",
    "finished_at": "2026-12-19T12:01:00Z",
    "tasks": [
      { "task_id": "otask_...", "status": "canceled", "finished_at": "2026-12-19T12:01:00Z" }
    ]
  }
}
```

### 4.4 Auto turns: explicit commands + planner-based routing

`POST /v1/sessions/{id}/auto-turns` is the Web UI entry point. Request body is
the same message shape as turn submission:

```json
{
  "client_msg_id": "cm_1",
  "message": {"role": "user", "parts": [{"type": "text", "text": "..."}]}
}
```

The control plane resolves execution in this order:

1. **Explicit command** (`/parallel` or `/orchestrate`, case-insensitive):
   deterministic orchestration with no planner call. Remaining text is split
   into tasks by non-empty lines, or by `;` / `；` / `|` when it is a single
   line. At least 2 and at most 20 tasks are accepted; each task forks its own
   workspace by default.
2. **Planner** (when `-auto-orchestrate` is enabled and an upstream LLM
   credential is configured): the message is sent to an Anthropic-compatible
   `/v1/messages` planner (`-auto-orchestrate-model`, default `-model`) that
   returns strict JSON deciding `orchestrate` true/false and, if true, 2–20
   tasks with `name`, `role`, `prompt`, `fork_workspace`. Planner errors,
   timeouts (`-auto-orchestrate-timeout`, default 20s), or unusable plans
   gracefully fall back to a single turn.
3. Otherwise, the message is submitted as a normal turn to the session's
   primary actor.

Responses are `202 Accepted` with either:

```json
{"mode":"single","reason":"...","turn_id":"turn_...","actor_id":"act_...","status":"queued","seq":7}
```

or:

```json
{
  "mode": "orchestration",
  "reason": "...",
  "orchestration": {
    "orchestration_id": "orch_...",
    "title": "...",
    "status": "running",
    "tasks": [{"task_id":"otask_...","name":"scanner","role":"researcher","actor_id":"act_...","turn_id":"turn_...","status":"queued"}]
  }
}
```

Orchestration creation follows the same per-actor concurrency, workspace and
auth rules as `POST /v1/sessions/{id}/orchestrations`; auto-created actors set
`parent_actor_id` to the session's primary actor and metadata records
`source=auto_planner|explicit_command`. The Web UI polls
`GET /v1/orchestrations/{id}` to render each actor's state and output, and
`POST /v1/orchestrations/{id}/cancel` backs the stop button. Reloading the
session shows all task messages with actor labels.

## 5. Storage and Deployment Notes

- Migration `gateway/store/migrations/0013_multi_actor.sql` drops the
  one-actor-per-session uniqueness, allows `session_id = NULL` for standalone
  actors, adds actor identity/hierarchy/checkpoint/metadata columns, adds
  `kind` to sessions, adds `execution_actor_id`/`parent_turn_id`/
  `orchestration_id` to turns, tags messages with `execution_actor_id`, and
  creates `actor_orchestrations` / `actor_orchestration_tasks`.
- The fnOS asset builder copies `0013_multi_actor.sql` into the deployment
  manifests, and `deploy-platform.sh` includes it in `ccs-postgres-init` and
  verifies it in `schema_migrations` alongside `0012`.
- Primary actor protection is enforced both in the API and by the partial unique
  index `actors_session_primary_uniq` on `(session_id) WHERE is_primary`.
