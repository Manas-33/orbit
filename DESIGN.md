# Orbit — Delivery Guarantees & Failure Modes

This document states the guarantees Orbit makes, why, and how each is enforced and tested.

## Delivery semantics: at-least-once

Every accepted job runs **at least once** and is never silently dropped. Orbit does **not**
promise exactly-once execution — a task can run more than once — so **tasks must be idempotent**.
For teams that need effectively-once behaviour, a client-supplied idempotency key for server-side
deduplication is the natural next step (not yet implemented).

Exactly-once is impossible here for the usual reason: a worker can finish a task and then crash
*before* its `ReportResult` reaches the scheduler. The scheduler cannot tell "did the work, lost
the acknowledgement" apart from "died before doing the work", so it re-queues the job and the
task runs again. Choosing at-least-once (with a durable queue) over at-most-once (which can drop
work) is the right trade for a job runner: a re-run is recoverable, a lost job is not.

## The queue and race-free claiming

PostgreSQL is the single source of truth. Workers claim work by pulling, not by being pushed:

```sql
SELECT id FROM jobs
WHERE state IN ('queued', 'retrying') AND cancel_requested = FALSE AND next_run_at <= NOW()
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

`FOR UPDATE SKIP LOCKED` is what makes claiming race-free: a row a worker is claiming is locked
for the duration of that transaction, and every other worker simply skips it. Two workers can
therefore never claim the same job, without any application-level locking. The claim, the job's
transition to `processing`, the new `job_attempts` row, and the worker's counter update all
happen in one transaction — so a claim is atomic and, if it fails, leaves no trace.

Proven by **`TestConcurrentLeaseNoDuplicates`**: 12 workers race to lease 200 jobs; the test
asserts every job is claimed exactly once and every attempt id is unique.

## State machine

```
created ─▶ queued ─▶ processing ─┬─▶ completed
                ▲                 ├─▶ failed
   retrying ────┘                 ├─▶ retrying ─▶ queued (next_run_at = now + backoff)
                                  └─▶ cancelled
```

A job submitted inside a graph with unmet dependencies starts `blocked`, and is promoted to
`queued` only once every one of its dependencies has completed (see Job dependencies below).

## Failure modes and recovery

| Failure | How it's detected | Recovery |
|---|---|---|
| Worker dies mid-task | Heartbeats stop; `last_heartbeat_at` ages past `ORBIT_HEARTBEAT_TTL` | Reaper marks the worker `stale`, fails its in-flight attempts, and requeues those jobs as `retrying` (up to `max_attempts`) |
| Task exits non-zero | Worker reports a failed result | Retried with backoff up to `max_attempts`, then `failed` |
| Task cancelled while running | `cancel_requested` set; delivered to the worker on its next heartbeat | Worker stops the container; attempt and job end `cancelled` |
| Lease expires (task hangs / silent worker) | `lease_expires_at` passes¹ | Attempt reclaimed and job requeued |

¹ A dedicated lease-expiry sweep (independent of whole-worker reaping) is tracked as a follow-up;
today expired leases are recovered when the owning worker is reaped for a missed heartbeat.

Proven by **`TestChaosNoLostJobs`**: workers repeatedly die mid-job (leases left dangling, no
result reported); the reaper must reclaim every abandoned attempt and requeue it. The test
asserts every job eventually completes, that retries actually occurred, and that no attempt is
left stuck in `processing`.

## Retry policy

Each job carries its own `max_attempts` and `backoff_seconds`. A failed or reclaimed attempt
increments the job's attempt count; while it is below `max_attempts` the job returns to
`retrying` with `next_run_at = now() + backoff`, otherwise it terminates as `failed`. Every
attempt is recorded in `job_attempts` (worker, exit code, error, log reference) for a full audit
trail.

## Job dependencies (DAG)

Jobs may be submitted as a DAG via `POST /graphs` — nodes (jobs) plus edges declaring "job X
depends on job Y". This is what makes Orbit an orchestration engine rather than a flat queue.

- **Readiness gating.** A node with dependencies is inserted `blocked`. When a job completes, any
  dependent whose dependencies are *all* now completed is promoted `blocked → queued`. The
  dispatcher is unchanged — it only ever leases `queued`/`retrying`, so blocked work is simply
  never offered.
- **Failure propagation (fail-fast).** When a job ends `failed` or `cancelled`, every transitive
  dependent is cancelled with `last_error = "upstream dependency failed"`. Because a job only
  leaves `blocked` once all its dependencies have completed, a failing job's dependents are always
  still `blocked`, so a single recursive sweep cancels the whole downstream subtree.
- **Cycle detection.** The edge set is checked with a depth-first traversal at submit time; a
  cyclic graph is rejected before anything is written.

Proven by `TestGraphReadinessGating`, `TestGraphFailurePropagation`, and `TestDetectCycle`.

## Scope

Single scheduler, horizontally scalable workers. The scheduler holds no critical state between
requests — everything authoritative lives in PostgreSQL — which is what keeps claiming race-free
and recovery deterministic.
