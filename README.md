# Orbit

Orbit is a distributed task orchestration engine. A Go scheduler hands work to a fleet of
Python workers over gRPC, and each worker runs its task in an isolated Docker container.
PostgreSQL is the single source of truth for the job queue, worker leases, and attempt history.

## Demo: a worker dies mid-job, the reaper recovers it

![Orbit recovering a job after its worker is killed mid-flight](demo/orbit-demo.gif)

One command, `make demo`, starts the scheduler, Postgres, and two workers, submits a job,
then kills the worker running it. The scheduler's reaper detects the dead worker, reclaims its
lease, and the job finishes on the surviving worker. No job lost. See [`demo/`](demo/).

## Highlights

- **Race-free, priority-ordered queue** — workers claim jobs transactionally with
  `SELECT … FOR UPDATE SKIP LOCKED`, so no two workers ever run the same attempt.
- **At-least-once execution** — heartbeat-based fault detection with a reaper that recovers dead
  workers, reclaims stale leases, and retries failed or stalled jobs with configurable backoff.
- **Isolated, polyglot task execution** — every task runs in a CPU- and memory-limited Docker
  container, so anything that ships as an image just works.
- **Typed gRPC control plane** — registration, leasing, heartbeats, result reporting, and live
  log streaming (client-streaming RPC) between the Go scheduler and Python workers.
- **Full attempt history** — every attempt records its worker, exit code, error, and log
  reference for audit trails and post-mortems.

## Architecture

```mermaid
flowchart LR
  client([Client]) -->|REST: POST /jobs| sched[Go Scheduler]
  sched <-->|jobs · attempts · leases · logs| pg[(PostgreSQL)]
  worker[Python Worker] <-->|gRPC: register · lease · heartbeat · report · logs| sched
  worker -->|Docker SDK| task[[Task container<br/>CPU/mem limited]]
```

A job moves through `queued → processing → completed | failed | retrying | cancelled`. Workers
pull leases while they have spare capacity; the scheduler tracks heartbeats, and when a worker
goes silent a reaper fails its in-flight attempt and requeues the job up to its retry limit.

## Quick start

Requires Docker.

```bash
docker compose up --build
```

Submit a job:

```bash
curl -X POST http://localhost:8080/jobs \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer orbit-dev-key' \
  -d '{
    "priority": 100,
    "image": "alpine:3.20",
    "command": ["sh", "-c", "echo hello from orbit"],
    "timeout_seconds": 60,
    "retry_policy": {"max_attempts": 3, "backoff_seconds": 5}
  }'
```

Then check on it (`GET /jobs/<id>`):

```bash
curl -H 'Authorization: Bearer orbit-dev-key' http://localhost:8080/jobs/<job-id>
```

> The API key and database credentials shown here are local-development defaults. Set
> `ORBIT_API_KEY` and `ORBIT_DATABASE_URL` for any real deployment.

## HTTP API

Every route except `/healthz` requires `Authorization: Bearer $ORBIT_API_KEY`.

| Method & path | Description |
|---|---|
| `GET /healthz` | Liveness check |
| `GET /metrics` | Prometheus metrics |
| `POST /jobs` | Submit a job |
| `GET /jobs?state=&limit=` | List jobs |
| `GET /jobs/{id}` | Fetch a job |
| `GET /jobs/{id}/attempts` | Per-attempt history (retry audit trail) |
| `GET /jobs/{id}/logs` | Captured logs, grouped by attempt (capped per attempt) |
| `POST /jobs/{id}/cancel` | Request cancellation |
| `POST /jobs/{id}/retry` | Requeue a failed/cancelled job |
| `POST /graphs` | Submit a DAG of dependent jobs |
| `GET /workers` | List registered workers |

### Job graphs (DAG)

Submit dependent jobs as a graph — a dependent stays `blocked` until all its dependencies
complete, and a failed dependency fail-fast cancels everything downstream:

```bash
curl -X POST http://localhost:8080/graphs \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer orbit-dev-key' \
  -d '{
    "nodes": [
      {"key": "extract",   "image": "alpine:3.20", "command": ["sh","-c","echo extract"]},
      {"key": "transform", "image": "alpine:3.20", "command": ["sh","-c","echo transform"]},
      {"key": "load",      "image": "alpine:3.20", "command": ["sh","-c","echo load"]}
    ],
    "edges": [
      {"job": "transform", "depends_on": "extract"},
      {"job": "load",      "depends_on": "transform"}
    ]
  }'
```

## Configuration

Scheduler:

| Variable | Default | Purpose |
|---|---|---|
| `ORBIT_DATABASE_URL` | `postgres://orbit:orbit@localhost:5432/orbit?sslmode=disable` | Postgres DSN |
| `ORBIT_HTTP_ADDR` | `:8080` | REST listen address |
| `ORBIT_GRPC_ADDR` | `:9090` | gRPC listen address |
| `ORBIT_API_KEY` | `orbit-dev-key` | Shared API key |
| `ORBIT_HEARTBEAT_TTL` | `20s` | Worker is considered stale after this |
| `ORBIT_REAPER_INTERVAL` | `10s` | Reaper sweep cadence |
| `ORBIT_DISPATCH_INTERVAL` | `2s` | Dispatch tick / worker lease-poll hint |
| `ORBIT_DISPATCH_WAIT` | `2s` | Long-poll window a worker parks for when the queue is empty |
| `ORBIT_LEASE_DURATION` | `30s` | Attempt lease length |
| `ORBIT_MAX_LOG_ROWS_PER_ATTEMPT` | `500` | Log rows retained per attempt |

Worker: `ORBIT_SCHEDULER_ADDR`, `ORBIT_API_KEY`, `ORBIT_WORKER_HOSTNAME`,
`ORBIT_WORKER_CAPACITY`, `ORBIT_HEARTBEAT_INTERVAL`, `ORBIT_LEASE_POLL_INTERVAL_MS`.

## Observability

The scheduler exposes Prometheus metrics at `GET /metrics` (unauthenticated): dispatch-latency
percentiles, queue depth by state, retry / worker-reap / lease-expiry counters, and active worker
and lease gauges.

![The provisioned Orbit Overview dashboard under a synthetic workload](deploy/grafana/orbit-overview.png)

A Prometheus + Grafana stack with a provisioned **Orbit Overview** dashboard is included behind a
compose profile:

```bash
docker compose --profile observability up --build
```

Grafana is then at `http://localhost:3000` (anonymous access enabled) and Prometheus at
`http://localhost:9091`.

## Development

```bash
make proto        # regenerate gRPC stubs (Go + Python)
go test ./...     # Go tests
make test-py      # Python tests
```

## Project layout

```
cmd/scheduler        Scheduler entrypoint
internal/            app · config · api (REST + gRPC) · service · domain · persistence
api/proto            gRPC / protobuf contract
gen/                 generated Go stubs
migrations/          PostgreSQL schema
worker/orbit_worker  Python worker (Docker execution)
deploy/docker        Dockerfiles
```

## Design notes

- **Postgres is the source of truth.** The scheduler keeps no critical state between requests —
  jobs, leases, and attempts all live in the database, which is what makes claiming race-free and
  recovery deterministic.
- **At-least-once, not exactly-once.** A task can run more than once (for example, a worker
  finishes and then dies before reporting the result), so tasks should be idempotent.
- **Workers scale horizontally.** Run as many as you like against a single scheduler; each pulls
  work up to its configured capacity.
