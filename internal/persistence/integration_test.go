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

	migration, err := filepath.Abs(filepath.Join("..", "..", "migrations", "001_init.sql"))
	require.NoError(t, err)

	container, err := postgres.Run(ctx, "postgres:16",
		postgres.WithDatabase("orbit"),
		postgres.WithUsername("orbit"),
		postgres.WithPassword("orbit"),
		postgres.WithInitScripts(migration),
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
