//go:build integration

// These tests run against a real, ephemeral PostgreSQL spun up with
// testcontainers-go, so they exercise the actual row-locking and transactional
// behaviour the scheduler relies on. They require a running Docker daemon and
// the `integration` build tag:
//
//	go test -race -tags=integration ./internal/persistence/
package persistence_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/manas-33/orbit/internal/domain"
	"github.com/manas-33/orbit/internal/persistence"
)

// newTestDB starts an ephemeral PostgreSQL with the schema applied and returns a
// connection pool plus a cleanup function.
func newTestDB(t *testing.T) (*pgxpool.Pool, func()) {
	t.Helper()
	ctx := context.Background()

	init001, err := filepath.Abs(filepath.Join("..", "..", "migrations", "001_init.sql"))
	require.NoError(t, err)
	init002, err := filepath.Abs(filepath.Join("..", "..", "migrations", "002_dag.sql"))
	require.NoError(t, err)

	container, err := postgres.Run(ctx, "postgres:16",
		postgres.WithDatabase("orbit"),
		postgres.WithUsername("orbit"),
		postgres.WithPassword("orbit"),
		postgres.WithInitScripts(init001, init002),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	require.NoError(t, err)

	connStr, err := container.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	cfg, err := pgxpool.ParseConfig(connStr)
	require.NoError(t, err)
	cfg.MaxConns = 16 // allow real concurrency, not serialized-through-one-conn
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)

	return pool, func() {
		pool.Close()
		_ = container.Terminate(ctx)
	}
}

// TestConcurrentLeaseNoDuplicates is the "race-free dispatch" proof: many workers
// hammering LeaseJob concurrently must never claim the same job twice, and every
// job must be claimed exactly once.
func TestConcurrentLeaseNoDuplicates(t *testing.T) {
	pool, cleanup := newTestDB(t)
	defer cleanup()

	ctx := context.Background()
	repo := persistence.NewRepository(pool, 30*time.Second)

	const jobCount = 200
	for i := 0; i < jobCount; i++ {
		_, err := repo.CreateJob(ctx, domain.CreateJobRequest{
			Priority:       int32(i % 7),
			Image:          "alpine:3.20",
			Command:        []string{"true"},
			TimeoutSeconds: 30,
			RetryPolicy:    domain.RetryPolicy{MaxAttempts: 1, BackoffSeconds: 1},
		})
		require.NoError(t, err)
	}

	const workerCount = 12
	workerIDs := make([]string, workerCount)
	for i := 0; i < workerCount; i++ {
		w, err := repo.RegisterWorker(ctx, fmt.Sprintf("worker-%d", i), jobCount, "api-key")
		require.NoError(t, err)
		workerIDs[i] = w.ID
	}

	var (
		mu        sync.Mutex
		leaseHits = make(map[string]int)  // job ID -> times leased
		seenAttID = make(map[string]bool) // attempt IDs must be globally unique
		wg        sync.WaitGroup
	)

	// Each worker greedily leases until the queue is drained. SKIP LOCKED means a
	// worker that momentarily finds everything locked simply exits; the workers
	// holding those locks will claim them, so nothing is left behind.
	for _, wid := range workerIDs {
		wg.Add(1)
		go func(workerID string) {
			defer wg.Done()
			for {
				attempt, job, err := repo.LeaseJob(ctx, workerID)
				if err != nil {
					t.Errorf("lease failed: %v", err)
					return
				}
				if attempt == nil || job == nil {
					return
				}
				mu.Lock()
				leaseHits[job.ID]++
				if seenAttID[attempt.ID] {
					t.Errorf("duplicate attempt id %s", attempt.ID)
				}
				seenAttID[attempt.ID] = true
				mu.Unlock()
			}
		}(wid)
	}
	wg.Wait()

	require.Len(t, leaseHits, jobCount, "every job should be leased exactly once")
	for id, n := range leaseHits {
		require.Equalf(t, 1, n, "job %s was claimed %d times (duplicate claim)", id, n)
	}
}

// TestChaosNoLostJobs is the at-least-once proof: workers repeatedly die mid-job
// (leases left dangling, no result reported). The reaper must reclaim every
// abandoned attempt and requeue the job, so no job is ever lost — each one
// eventually completes.
func TestChaosNoLostJobs(t *testing.T) {
	pool, cleanup := newTestDB(t)
	defer cleanup()

	ctx := context.Background()
	repo := persistence.NewRepository(pool, time.Second)
	rng := rand.New(rand.NewSource(42))

	const jobCount = 40
	jobIDs := make([]string, jobCount)
	for i := 0; i < jobCount; i++ {
		j, err := repo.CreateJob(ctx, domain.CreateJobRequest{
			Priority:       0,
			Image:          "alpine:3.20",
			Command:        []string{"true"},
			TimeoutSeconds: 30,
			// Lots of retry headroom so no job ever exhausts its attempts during the
			// chaos. (Backoff is clamped to a 1s minimum by CreateJob, so requeued
			// work becomes runnable ~1s after each reap — the loop waits for that.)
			RetryPolicy: domain.RetryPolicy{MaxAttempts: 50, BackoffSeconds: 1},
		})
		require.NoError(t, err)
		jobIDs[i] = j.ID
	}

	type lease struct{ attemptID, jobID, workerID string }
	deaths := 0
	round := 0
	deadline := time.Now().Add(90 * time.Second)
	for {
		var pending int
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT count(*) FROM jobs WHERE state <> 'completed'`).Scan(&pending))
		if pending == 0 {
			break // every job completed -> nothing lost
		}
		require.Falsef(t, time.Now().After(deadline), "chaos did not converge; %d jobs still pending", pending)

		w, err := repo.RegisterWorker(ctx, fmt.Sprintf("chaos-%d", round), jobCount, "api-key")
		require.NoError(t, err)
		round++

		var leased []lease
		for {
			attempt, job, err := repo.LeaseJob(ctx, w.ID)
			require.NoError(t, err)
			if attempt == nil || job == nil {
				break
			}
			leased = append(leased, lease{attempt.ID, job.ID, w.ID})
		}
		if len(leased) == 0 {
			// Jobs remain but none are due yet (retry backoff). Wait it out.
			time.Sleep(1100 * time.Millisecond)
			continue
		}

		// Keep killing workers until we've caused plenty of deaths (proving retries
		// recover work), then let everything complete so the run converges.
		for _, l := range leased {
			if deaths < jobCount && rng.Intn(2) == 0 {
				deaths++ // abandon: leave the attempt 'processing' for the reaper
				continue
			}
			_, rerr := repo.ReportResult(ctx, persistence.ReportResultInput{
				WorkerID:      l.workerID,
				AttemptID:     l.attemptID,
				JobID:         l.jobID,
				TerminalState: domain.JobStateCompleted,
				ExitCode:      0,
			})
			require.NoError(t, rerr)
		}

		// Worker's heartbeat goes stale; the reaper fails its dangling attempts and
		// requeues those jobs. Then wait out the retry backoff before the next round.
		time.Sleep(30 * time.Millisecond)
		_, err = repo.ReapStaleWorkers(ctx, 10*time.Millisecond)
		require.NoError(t, err)
		time.Sleep(1100 * time.Millisecond)
	}

	require.Positive(t, deaths, "test should have simulated at least one worker death")

	// Invariant 1 — no job lost: every job completed.
	for _, id := range jobIDs {
		j, err := repo.GetJob(ctx, id)
		require.NoError(t, err)
		require.Equalf(t, domain.JobStateCompleted, j.State, "job %s ended in %q, not completed", id, j.State)
	}

	// Invariant 2 — retries really happened: more attempts than jobs.
	var totalAttempts int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM job_attempts`).Scan(&totalAttempts))
	require.Greaterf(t, totalAttempts, jobCount, "expected retries to produce extra attempts (deaths=%d)", deaths)

	// Invariant 3 — nothing stuck: no attempt left in 'processing'.
	var stuck int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM job_attempts WHERE state = 'processing'`).Scan(&stuck))
	require.Zerof(t, stuck, "found %d attempts stuck in processing", stuck)
}

// TestExpireStaleLeasesReclaimsHungAttempt proves the lease-expiry sweep is a
// mechanism distinct from whole-worker reaping: an attempt held past its lease is
// reclaimed and its job requeued, while the worker itself stays active (it is never
// reaped for a missed heartbeat here).
func TestExpireStaleLeasesReclaimsHungAttempt(t *testing.T) {
	pool, cleanup := newTestDB(t)
	defer cleanup()

	ctx := context.Background()
	repo := persistence.NewRepository(pool, 100*time.Millisecond) // very short lease

	created, err := repo.CreateJob(ctx, domain.CreateJobRequest{
		Image:          "alpine:3.20",
		Command:        []string{"true"},
		TimeoutSeconds: 30,
		RetryPolicy:    domain.RetryPolicy{MaxAttempts: 3, BackoffSeconds: 1},
	})
	require.NoError(t, err)

	w, err := repo.RegisterWorker(ctx, "hung-worker", 1, "api-key")
	require.NoError(t, err)

	attempt, job, err := repo.LeaseJob(ctx, w.ID)
	require.NoError(t, err)
	require.NotNil(t, attempt)
	require.Equal(t, created.ID, job.ID)

	// Let the lease expire without any reaping of the worker.
	time.Sleep(200 * time.Millisecond)

	reclaimed, err := repo.ExpireStaleLeases(ctx)
	require.NoError(t, err)
	require.Contains(t, reclaimed, attempt.ID, "expired lease should be reclaimed")

	// Attempt is failed; job is back to retrying (attempts remain).
	var attemptState string
	require.NoError(t, pool.QueryRow(ctx, `SELECT state FROM job_attempts WHERE id = $1`, attempt.ID).Scan(&attemptState))
	require.Equal(t, "failed", attemptState)

	j, err := repo.GetJob(ctx, created.ID)
	require.NoError(t, err)
	require.Equal(t, domain.JobStateRetrying, j.State)

	// The worker was NOT reaped — this is lease expiry, not worker death.
	var workerStatus string
	require.NoError(t, pool.QueryRow(ctx, `SELECT status FROM workers WHERE id = $1`, w.ID).Scan(&workerStatus))
	require.Equal(t, "active", workerStatus)

	// A second sweep finds nothing left to reclaim.
	reclaimed2, err := repo.ExpireStaleLeases(ctx)
	require.NoError(t, err)
	require.Empty(t, reclaimed2)
}

func graphJobReq() domain.CreateJobRequest {
	return domain.CreateJobRequest{
		Image:          "alpine:3.20",
		Command:        []string{"true"},
		TimeoutSeconds: 30,
		RetryPolicy:    domain.RetryPolicy{MaxAttempts: 1, BackoffSeconds: 1},
	}
}

func jobState(t *testing.T, repo *persistence.Repository, ctx context.Context, id string) domain.JobState {
	t.Helper()
	j, err := repo.GetJob(ctx, id)
	require.NoError(t, err)
	return j.State
}

// leaseAndComplete leases whatever job is available and reports it completed,
// returning the completed job's ID.
func leaseAndComplete(t *testing.T, repo *persistence.Repository, ctx context.Context, workerID string) string {
	t.Helper()
	attempt, job, err := repo.LeaseJob(ctx, workerID)
	require.NoError(t, err)
	require.NotNil(t, attempt, "expected a job available to lease")
	_, err = repo.ReportResult(ctx, persistence.ReportResultInput{
		WorkerID:      workerID,
		AttemptID:     attempt.ID,
		JobID:         job.ID,
		TerminalState: domain.JobStateCompleted,
		ExitCode:      0,
	})
	require.NoError(t, err)
	return job.ID
}

// TestGraphReadinessGating proves DAG readiness: a diamond (A,B -> C -> D) starts
// with roots queued and dependents blocked, and each dependent is promoted only once
// all of its dependencies complete.
func TestGraphReadinessGating(t *testing.T) {
	pool, cleanup := newTestDB(t)
	defer cleanup()

	ctx := context.Background()
	repo := persistence.NewRepository(pool, 30*time.Second)

	jobs, err := repo.CreateGraph(ctx, domain.CreateGraphRequest{
		Nodes: []domain.GraphNode{
			{Key: "a", CreateJobRequest: graphJobReq()},
			{Key: "b", CreateJobRequest: graphJobReq()},
			{Key: "c", CreateJobRequest: graphJobReq()},
			{Key: "d", CreateJobRequest: graphJobReq()},
		},
		Edges: []domain.GraphEdge{
			{Job: "c", DependsOn: "a"},
			{Job: "c", DependsOn: "b"},
			{Job: "d", DependsOn: "c"},
		},
	})
	require.NoError(t, err)
	require.Len(t, jobs, 4)
	id := map[string]string{"a": jobs[0].ID, "b": jobs[1].ID, "c": jobs[2].ID, "d": jobs[3].ID}

	// Roots queued, dependents blocked.
	require.Equal(t, domain.JobStateQueued, jobState(t, repo, ctx, id["a"]))
	require.Equal(t, domain.JobStateQueued, jobState(t, repo, ctx, id["b"]))
	require.Equal(t, domain.JobStateBlocked, jobState(t, repo, ctx, id["c"]))
	require.Equal(t, domain.JobStateBlocked, jobState(t, repo, ctx, id["d"]))

	w, err := repo.RegisterWorker(ctx, "graph-worker", 4, "api-key")
	require.NoError(t, err)

	// Complete one root: C still needs the other, stays blocked.
	leaseAndComplete(t, repo, ctx, w.ID)
	require.Equal(t, domain.JobStateBlocked, jobState(t, repo, ctx, id["c"]))

	// Complete the second root: C becomes runnable, D still blocked on C.
	leaseAndComplete(t, repo, ctx, w.ID)
	require.Equal(t, domain.JobStateQueued, jobState(t, repo, ctx, id["c"]))
	require.Equal(t, domain.JobStateBlocked, jobState(t, repo, ctx, id["d"]))

	// Complete C (the only runnable job): D becomes runnable.
	require.Equal(t, id["c"], leaseAndComplete(t, repo, ctx, w.ID))
	require.Equal(t, domain.JobStateQueued, jobState(t, repo, ctx, id["d"]))

	// Complete D: whole graph done.
	require.Equal(t, id["d"], leaseAndComplete(t, repo, ctx, w.ID))
	for _, k := range []string{"a", "b", "c", "d"} {
		require.Equal(t, domain.JobStateCompleted, jobState(t, repo, ctx, id[k]))
	}
}

// TestGraphFailurePropagation proves fail-fast: when a mid-graph job fails, its
// transitive dependents are cancelled rather than left blocked forever.
func TestGraphFailurePropagation(t *testing.T) {
	pool, cleanup := newTestDB(t)
	defer cleanup()

	ctx := context.Background()
	repo := persistence.NewRepository(pool, 30*time.Second)

	jobs, err := repo.CreateGraph(ctx, domain.CreateGraphRequest{
		Nodes: []domain.GraphNode{
			{Key: "a", CreateJobRequest: graphJobReq()},
			{Key: "b", CreateJobRequest: graphJobReq()},
			{Key: "c", CreateJobRequest: graphJobReq()},
		},
		Edges: []domain.GraphEdge{
			{Job: "b", DependsOn: "a"},
			{Job: "c", DependsOn: "b"},
		},
	})
	require.NoError(t, err)
	id := map[string]string{"a": jobs[0].ID, "b": jobs[1].ID, "c": jobs[2].ID}

	w, err := repo.RegisterWorker(ctx, "graph-worker", 4, "api-key")
	require.NoError(t, err)

	// Complete A -> B runnable, C still blocked.
	require.Equal(t, id["a"], leaseAndComplete(t, repo, ctx, w.ID))
	require.Equal(t, domain.JobStateQueued, jobState(t, repo, ctx, id["b"]))
	require.Equal(t, domain.JobStateBlocked, jobState(t, repo, ctx, id["c"]))

	// Lease B and fail it terminally (max_attempts=1).
	attempt, job, err := repo.LeaseJob(ctx, w.ID)
	require.NoError(t, err)
	require.Equal(t, id["b"], job.ID)
	state, err := repo.ReportResult(ctx, persistence.ReportResultInput{
		WorkerID:      w.ID,
		AttemptID:     attempt.ID,
		JobID:         job.ID,
		TerminalState: domain.JobStateFailed,
		ExitCode:      1,
		ErrorMessage:  "boom",
	})
	require.NoError(t, err)
	require.Equal(t, domain.JobStateFailed, state)

	// B failed; C cancelled by downstream propagation.
	require.Equal(t, domain.JobStateFailed, jobState(t, repo, ctx, id["b"]))
	cJob, err := repo.GetJob(ctx, id["c"])
	require.NoError(t, err)
	require.Equal(t, domain.JobStateCancelled, cJob.State)
	require.Equal(t, "upstream dependency failed", cJob.LastError)
}

// TestJobLogsAndAttempts covers the read APIs: a job that fails once then succeeds
// should expose both attempts (with their exit codes/states) and their logs grouped
// per attempt in order.
func TestJobLogsAndAttempts(t *testing.T) {
	pool, cleanup := newTestDB(t)
	defer cleanup()

	ctx := context.Background()
	repo := persistence.NewRepository(pool, 30*time.Second)

	job, err := repo.CreateJob(ctx, domain.CreateJobRequest{
		Image:          "alpine:3.20",
		Command:        []string{"true"},
		TimeoutSeconds: 30,
		RetryPolicy:    domain.RetryPolicy{MaxAttempts: 2, BackoffSeconds: 1},
	})
	require.NoError(t, err)

	w, err := repo.RegisterWorker(ctx, "logs-worker", 4, "api-key")
	require.NoError(t, err)

	// Attempt 1: lease, stream two log chunks, then fail (-> retry).
	a1, _, err := repo.LeaseJob(ctx, w.ID)
	require.NoError(t, err)
	require.NoError(t, repo.AppendLog(ctx, a1.ID, "attempt1-line1", 500))
	require.NoError(t, repo.AppendLog(ctx, a1.ID, "attempt1-line2", 500))
	state, err := repo.ReportResult(ctx, persistence.ReportResultInput{
		WorkerID:      w.ID,
		AttemptID:     a1.ID,
		JobID:         job.ID,
		TerminalState: domain.JobStateFailed,
		ExitCode:      3,
		ErrorMessage:  "boom",
	})
	require.NoError(t, err)
	require.Equal(t, domain.JobStateRetrying, state)

	time.Sleep(1100 * time.Millisecond) // clear the retry backoff

	// Attempt 2: lease, stream one chunk, complete.
	a2, _, err := repo.LeaseJob(ctx, w.ID)
	require.NoError(t, err)
	require.NotEqual(t, a1.ID, a2.ID)
	require.NoError(t, repo.AppendLog(ctx, a2.ID, "attempt2-done", 500))
	_, err = repo.ReportResult(ctx, persistence.ReportResultInput{
		WorkerID:      w.ID,
		AttemptID:     a2.ID,
		JobID:         job.ID,
		TerminalState: domain.JobStateCompleted,
		ExitCode:      0,
	})
	require.NoError(t, err)

	// Attempts: two, ordered, with the right states and exit codes.
	attempts, err := repo.JobAttempts(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, attempts, 2)
	require.Equal(t, int32(1), attempts[0].AttemptNumber)
	require.Equal(t, domain.JobStateFailed, attempts[0].State)
	require.NotNil(t, attempts[0].ExitCode)
	require.Equal(t, int32(3), *attempts[0].ExitCode)
	require.Equal(t, "boom", attempts[0].ErrorMessage)
	require.Equal(t, int32(2), attempts[1].AttemptNumber)
	require.Equal(t, domain.JobStateCompleted, attempts[1].State)

	// Logs: grouped per attempt, in arrival order.
	logs, err := repo.JobLogs(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, logs, 2)
	require.Equal(t, int32(1), logs[0].AttemptNumber)
	require.Equal(t, []string{"attempt1-line1", "attempt1-line2"}, logs[0].Chunks)
	require.Equal(t, int32(2), logs[1].AttemptNumber)
	require.Equal(t, []string{"attempt2-done"}, logs[1].Chunks)
}
