<a name="deterministic-tasks--deduplication"></a>

# Canonical Task Identity and Active Deduplication

Reproq stores versioned canonical JSON and hashes its exact UTF-8 bytes. This gives equal specifications equal hashes and lets the backend coalesce eligible active runs.

## What is Spec Hashing?

When you enqueue a task, Reproq generates a SHA256 hash of the "specification":
- Task name (e.g., `myapp.tasks.send_email`)
- Arguments (`args`)
- Keyword arguments (`kwargs`)
- Backend alias and whether the task takes a context
- Queue name
- Priority
- Lock key (if provided)
- Concurrency key/limit (if provided)
- Run-after timestamp
- Execution settings (timeout, max attempts)
- Optional code and lockfile provenance identifiers

This hash is stored in the `spec_hash` column.

## Automatic Deduplication

Active deduplication is enabled by default. Set `DEDUP_ACTIVE` in your backend options to make the policy explicit.

```python
TASKS = {
    "default": {
        "BACKEND": "reproq_django.backend.ReproqBackend",
        "OPTIONS": {
            "DEDUP_ACTIVE": True,
        }
    }
}
```

With `DEDUP_ACTIVE` enabled, enqueue can return an existing nonperiodic run in the routed queue database. The row must have the same specification hash, opt into deduplication and be in the stored `READY` or `RUNNING` state. A run that finishes before the next enqueue no longer qualifies. A deferred run can still qualify while its stored status is `READY`. Workflow members opt out.

Example:
```python
result_1 = send_welcome_email.enqueue(123)
result_2 = send_welcome_email.enqueue(123)

# The second result can reuse the first ID while that run remains active.
```

### Benefits
- **Duplicate enqueue protection**: Coalesces matching eligible submissions while an active run exists.
- **Resource Efficiency**: Saves database space and worker cycles.
- **Simplified Logic**: You don't need to manually check if a job is already running before enqueuing it.

## Forcing a Run

Use a distinct operation identifier when the application intends to perform a new operation. To allow duplicate active specs on a dedicated backend, disable its deduplication setting.

Example with a deploy identifier:
```python
import uuid

deploy_id = str(uuid.uuid4())
notify_deploy_success.enqueue(deploy_id=deploy_id)
```

Generate that identifier once per intended operation and retain it across retries. An active spec hash covers queue admission. A task can run again after lease expiry or replay, and an already accepted external effect can occur again. Record the operation ID under a unique constraint in the same transaction as the local database effect. For external effects, use provider idempotency or reconcile uncertain acceptance. [Worker execution and effect state](https://github.com/adpena/reproq-worker/blob/main/ARCHITECTURE.md#execution-and-effect-state)

Scheduling and concurrency options also participate in the spec hash. Use
Django's task options and ReproQ's concurrency decorator:
```python
from datetime import timedelta
from django.tasks import task
from django.utils import timezone
from reproq_django.concurrency import limits_concurrency

send_welcome_email.using(
    run_after=timezone.now() + timedelta(minutes=5),
).enqueue(123)

@limits_concurrency(lambda user_id: f"user:{user_id}", to=2)
@task
def refresh_user(user_id):
    return update_user(user_id)

refresh_user.enqueue(123)
```

## Protecting Tasks With Side Effects

Set `OPTIONS["ALLOW_REPLAY"] = False` on a backend for tasks that
must never be copied into a new run through the replay command. This setting
persists on new rows and applies to direct, async, bulk, and workflow enqueue.
An active matching row must already carry the restriction for enqueue to
reuse it. Registering a periodic task on this backend is refused, since the
database-owned periodic enqueuer does not apply this setting.
Disable or reconcile earlier schedules for that backend before relying on
the restriction. Changing the configuration does not stop registered schedules.

Install a Go Worker advertising `operations.replay_policy: 1` on every
operator path before relying on the guard. Earlier Go binaries do not
understand the restriction. Existing rows require explicit reconciliation and
marking. Detached replays permitted by policy retain the source expiry and
refuse expired work. A same-row retry retains its original task metadata and
still invokes the handler. Design the handler to give the same intended effect
across attempts and use a durable effect identifier or provider idempotency key
across distinct enqueue calls.

## Inspecting a Spec Hash
You can look up the canonical hash for a task run in the database:

```python
from reproq_django.models import TaskRun

task_run = TaskRun.objects.get(result_id=result_1.id)
print(task_run.spec_hash)
```

ReproQ stores versioned canonical JSON with sorted keys and hashes the exact
UTF-8 bytes. Django's JSON encoder represents decimals, UUIDs and datetimes as
strings. The argument codec round-trips timedeltas and resolves saved model
references against the current state of their source database. Literal marker
dictionaries remain ordinary user data. Code and lockfile provenance strings
are recorded metadata. A reproducible run also needs verified executable and
input versions.

### Note on `lock_key`
`lock_key` is included in the canonical spec hash. Tasks that differ only by `lock_key` will **not** deduplicate when `DEDUP_ACTIVE` is enabled.
