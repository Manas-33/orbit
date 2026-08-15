#!/usr/bin/env bash
#
# Orbit chaos demo.
#
# Submits a long-running job, kills the worker running it mid-flight (SIGKILL, no
# graceful unregister), and watches the scheduler's reaper detect the dead worker,
# fail and requeue its in-flight attempt, and let a surviving worker finish the job
# with no job lost. This is the fault tolerance that's otherwise invisible.
#
# Prereqs: the demo stack running (`make demo-up`), plus curl, jq and docker.
#
# Env overrides: ORBIT_API (default http://localhost:8080), ORBIT_API_KEY, TICKS.

set -euo pipefail

API="${ORBIT_API:-http://localhost:8080}"
KEY="${ORBIT_API_KEY:-orbit-dev-key}"
TICKS="${TICKS:-15}" # how many 1s ticks the demo job prints before finishing
AUTH=(-H "Authorization: Bearer ${KEY}")

bold=$'\033[1m'; cyan=$'\033[1;36m'; green=$'\033[1;32m'; red=$'\033[1;31m'; dim=$'\033[2m'; rst=$'\033[0m'
step() { printf '\n%s▶ %s%s\n' "$cyan" "$*" "$rst"; }
info() { printf '  %s\n' "$*"; }
note() { printf '  %s%s%s\n' "$dim" "$*" "$rst"; }
api()  { curl -sS "${AUTH[@]}" "$@"; }

# ---------------------------------------------------------------- wait for stack
step "Waiting for the scheduler and both workers to be ready..."
deadline=$((SECONDS + 90))
until curl -sf "${API}/healthz" >/dev/null 2>&1; do
  [ $SECONDS -ge $deadline ] && { echo "scheduler never became healthy" >&2; exit 1; }
  sleep 1
done
until [ "$(api "${API}/workers" | jq 'length')" -ge 2 ]; do
  [ $SECONDS -ge $deadline ] && { echo "workers never registered" >&2; exit 1; }
  sleep 1
done
api "${API}/workers" | jq -r '.[] | "  • \(.hostname)  [\(.status)]  capacity \(.capacity)"'

# ------------------------------------------------------------------- submit a job
step "Submitting a ~${TICKS}s job (retry policy: up to 3 attempts)..."
job_id=$(api -H 'Content-Type: application/json' -X POST "${API}/jobs" --data @- <<JSON | jq -r '.id'
{
  "priority": 100,
  "image": "alpine:3.20",
  "command": ["sh", "-c", "for i in \$(seq 1 ${TICKS}); do echo tick \$i/${TICKS}; sleep 1; done"],
  "timeout_seconds": 120,
  "retry_policy": {"max_attempts": 3, "backoff_seconds": 2}
}
JSON
)
[ -n "$job_id" ] && [ "$job_id" != "null" ] || { echo "job submission failed" >&2; exit 1; }
info "job ${bold}${job_id}${rst}"

# --------------------------------------------------- wait for a worker to lease it
step "Waiting for a worker to lease the job..."
victim_id=""
deadline=$((SECONDS + 60))
printf '  '
while :; do
  victim_id=$(api "${API}/jobs/${job_id}/attempts" | jq -r '[.[] | select(.state=="processing")][0].worker_id // ""')
  [ -n "$victim_id" ] && { printf '\n'; break; }
  [ $SECONDS -ge $deadline ] && { printf '\n'; echo "job was never leased" >&2; exit 1; }
  printf '%s·%s' "$dim" "$rst"; sleep 1
done
victim_host=$(api "${API}/workers" | jq -r --arg id "$victim_id" '.[] | select(.id==$id) | .hostname')
info "attempt 1 is running on ${bold}${victim_host}${rst}"

# ------------------------------------------------------------- kill it mid-flight
step "${red}Killing ${victim_host} mid-job (docker kill)${rst}"
docker kill "${victim_host}" >/dev/null
note "SIGKILL, no graceful unregister. The scheduler only finds out when the heartbeats stop."

# ------------------------------------------------------------- watch the reaper
step "Watching the reaper (heartbeat TTL 6s, sweeps every 2s)..."
start=$SECONDS
deadline=$((SECONDS + 30))
printf '  '
until [ "$(api "${API}/workers" | jq -r --arg h "$victim_host" '[.[] | select(.hostname==$h and .status!="active")] | length')" -ge 1 ]; do
  [ $SECONDS -ge $deadline ] && { printf '\n'; echo "worker was never reaped" >&2; exit 1; }
  printf '%s·%s' "$dim" "$rst"; sleep 1
done
printf '\n'
info "after ~$((SECONDS - start))s: ${victim_host} marked ${bold}stale${rst}; its in-flight attempt was failed and requeued"

# ----------------------------------------------- wait for the survivor to finish
step "Waiting for a surviving worker to finish the job..."
state=""; last=""
deadline=$((SECONDS + TICKS + 60))
until [ "$state" = "completed" ] || [ "$state" = "failed" ] || [ "$state" = "cancelled" ]; do
  [ $SECONDS -ge $deadline ] && { echo "job never reached a terminal state (stuck in ${state})" >&2; exit 1; }
  state=$(api "${API}/jobs/${job_id}" | jq -r '.state')
  if [ "$state" != "$last" ] && [ -n "$state" ]; then info "job state → ${bold}${state}${rst}"; last="$state"; fi
  sleep 1
done

# --------------------------------------------------------------------- receipts
step "Attempt trail"
api "${API}/jobs/${job_id}/attempts" | jq -r '
  .[] | "  attempt \(.attempt_number): \(.state)  ·  worker \((.worker_id // "········")[0:8])\(if (.error_message // "") != "" then " (" + .error_message + ")" else "" end)"'

if [ "$state" = "completed" ]; then
  printf '\n%s✔ Recovered. Worker died mid-flight, Orbit re-ran the job on another worker. No job lost.%s\n' "$green" "$rst"
else
  printf '\n%s✘ Job ended in state: %s%s\n' "$red" "$state" "$rst"
  exit 1
fi
