# Orbit demo: a worker dies, the reaper recovers the job

A self-contained demo of Orbit's fault tolerance, the behavior that is otherwise hard to
see in a running system. It submits a long-running job, kills the worker running it
mid-flight, and shows the scheduler notice the dead worker, reclaim its lease, and finish
the job on a surviving worker, with no job lost.

![Orbit recovering a job after its worker is killed mid-flight](orbit-demo.gif)

## Requirements

Docker, plus `curl`, `jq`, and `docker` available on your PATH (the script uses them).

## Run it

From the repository root:

```bash
make demo
```

That builds and starts the stack (`make demo-up`) and then runs the scenario
(`make demo-run`). When you are finished:

```bash
make demo-down
```

## What happens

The scenario submits one job, waits for a worker to lease it, then kills that worker with
`docker kill`. Because that is a hard SIGKILL, the worker never gets to unregister, so the
scheduler has to detect the failure on its own:

1. The killed worker stops sending heartbeats.
2. Once the heartbeat TTL passes, the reaper marks the worker stale and fails its
   in-flight attempt.
3. The job is requeued, and a surviving worker leases it and runs it to completion.

Sample run:

```
  • orbit-demo-worker-1  [active]  capacity 2
  • orbit-demo-worker-2  [active]  capacity 2

▶ Submitting a ~15s job (retry policy: up to 3 attempts)...
  job 21a89899-a57d-4365-aab7-d0c27c67ab3c

▶ Waiting for a worker to lease the job...
  attempt 1 is running on orbit-demo-worker-2

▶ Killing orbit-demo-worker-2 mid-job (docker kill)
  SIGKILL, no graceful unregister. The scheduler only finds out when the heartbeats stop.

▶ Watching the reaper (heartbeat TTL 6s, sweeps every 2s)...
  after ~8s: orbit-demo-worker-2 marked stale; its in-flight attempt was failed and requeued

▶ Waiting for a surviving worker to finish the job...
  job state → retrying
  job state → processing
  job state → completed

▶ Attempt trail
  attempt 1: failed     ·  worker 710f44cb (worker heartbeat lost)
  attempt 2: completed  ·  worker 72ef9f32

✔ Recovered. Worker died mid-flight, Orbit re-ran the job on another worker. No job lost.
```

## Why this stack is separate from the main one

This demo is intentionally kept apart from the repository's main
[`docker-compose.yml`](../docker-compose.yml). It runs two workers instead of one, and it
compresses the fault-detection timers (a heartbeat TTL of 6s instead of the default 20s)
so recovery happens in a few seconds rather than roughly 30. Those settings make for a
clear recording but are not how you would run Orbit in production, so they stay here.

## At-least-once execution

When a worker is killed, the task container it launched keeps running, now orphaned, so
the job ends up running a second time on the surviving worker. This is Orbit's
at-least-once contract: a task can run more than once, so tasks should be idempotent.
