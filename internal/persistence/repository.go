package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/manas-33/orbit/internal/domain"
)

var ErrNotFound = errors.New("not found")

type Repository struct {
	pool          *pgxpool.Pool
	leaseDuration time.Duration
}

type ReportResultInput struct {
	WorkerID      string
	AttemptID     string
	JobID         string
	TerminalState domain.JobState
	ExitCode      int32
	ErrorMessage  string
	LogRef        string
}

func NewRepository(pool *pgxpool.Pool, leaseDuration time.Duration) *Repository {
	return &Repository{pool: pool, leaseDuration: leaseDuration}
}

func (r *Repository) CreateJob(ctx context.Context, request domain.CreateJobRequest) (domain.Job, error) {
	command, err := json.Marshal(request.Command)
	if err != nil {
		return domain.Job{}, err
	}
	env, err := json.Marshal(defaultEnv(request.Env))
	if err != nil {
		return domain.Job{}, err
	}

	row := r.pool.QueryRow(ctx, `
		INSERT INTO jobs (
			state, priority, image, command, env, timeout_seconds,
			retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb
		)
		VALUES ('queued', $1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING id, state, priority, image, command, env, timeout_seconds,
			retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb,
			cancel_requested, next_run_at, last_error, created_at, updated_at, completed_at
	`,
		request.Priority,
		request.Image,
		command,
		env,
		request.TimeoutSeconds,
		max(request.RetryPolicy.MaxAttempts, 1),
		max(request.RetryPolicy.BackoffSeconds, 1),
		request.ResourceHints.CPU,
		request.ResourceHints.MemoryMB,
	)

	return scanJob(row)
}

// CreateGraph inserts a DAG of jobs and their dependency edges atomically. Nodes
// with no dependencies start 'queued'; nodes with dependencies start 'blocked' and
// are promoted as their dependencies complete. The edge set is checked for cycles
// before anything is written.
func (r *Repository) CreateGraph(ctx context.Context, request domain.CreateGraphRequest) ([]domain.Job, error) {
	if len(request.Nodes) == 0 {
		return nil, errors.New("graph must contain at least one node")
	}

	keys := make(map[string]struct{}, len(request.Nodes))
	for _, node := range request.Nodes {
		if node.Key == "" {
			return nil, errors.New("every node needs a non-empty key")
		}
		if _, dup := keys[node.Key]; dup {
			return nil, fmt.Errorf("duplicate node key %q", node.Key)
		}
		if node.Image == "" || len(node.Command) == 0 {
			return nil, fmt.Errorf("node %q needs image and command", node.Key)
		}
		keys[node.Key] = struct{}{}
	}

	deps := make(map[string][]string, len(request.Nodes))
	hasDep := make(map[string]bool, len(request.Nodes))
	for _, edge := range request.Edges {
		if _, ok := keys[edge.Job]; !ok {
			return nil, fmt.Errorf("edge references unknown node %q", edge.Job)
		}
		if _, ok := keys[edge.DependsOn]; !ok {
			return nil, fmt.Errorf("edge references unknown node %q", edge.DependsOn)
		}
		if edge.Job == edge.DependsOn {
			return nil, fmt.Errorf("node %q cannot depend on itself", edge.Job)
		}
		deps[edge.Job] = append(deps[edge.Job], edge.DependsOn)
		hasDep[edge.Job] = true
	}

	order := make([]string, 0, len(request.Nodes))
	for _, node := range request.Nodes {
		order = append(order, node.Key)
	}
	if err := detectCycle(order, deps); err != nil {
		return nil, err
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	idByKey := make(map[string]string, len(request.Nodes))
	jobs := make([]domain.Job, 0, len(request.Nodes))
	for _, node := range request.Nodes {
		command, err := json.Marshal(node.Command)
		if err != nil {
			return nil, err
		}
		env, err := json.Marshal(defaultEnv(node.Env))
		if err != nil {
			return nil, err
		}
		state := domain.JobStateQueued
		if hasDep[node.Key] {
			state = domain.JobStateBlocked
		}
		timeout := node.TimeoutSeconds
		if timeout <= 0 {
			timeout = 300
		}
		job, err := scanJob(tx.QueryRow(ctx, `
			INSERT INTO jobs (
				state, priority, image, command, env, timeout_seconds,
				retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb
			)
			VALUES ($1::job_state, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			RETURNING id, state, priority, image, command, env, timeout_seconds,
				retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb,
				cancel_requested, next_run_at, last_error, created_at, updated_at, completed_at
		`,
			string(state),
			node.Priority,
			node.Image,
			command,
			env,
			timeout,
			max(node.RetryPolicy.MaxAttempts, 1),
			max(node.RetryPolicy.BackoffSeconds, 1),
			node.ResourceHints.CPU,
			node.ResourceHints.MemoryMB,
		))
		if err != nil {
			return nil, err
		}
		idByKey[node.Key] = job.ID
		jobs = append(jobs, job)
	}

	for _, edge := range request.Edges {
		if _, err := tx.Exec(ctx, `
			INSERT INTO job_dependencies (job_id, depends_on_job_id)
			VALUES ($1, $2)
			ON CONFLICT DO NOTHING
		`, idByKey[edge.Job], idByKey[edge.DependsOn]); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return jobs, nil
}

// detectCycle reports an error if the dependency edges (job -> its dependencies)
// contain a cycle, using a depth-first three-colour traversal.
func detectCycle(nodes []string, deps map[string][]string) error {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int, len(nodes))

	var visit func(string) error
	visit = func(n string) error {
		color[n] = gray
		for _, dep := range deps[n] {
			switch color[dep] {
			case gray:
				return fmt.Errorf("dependency cycle detected at %q", dep)
			case white:
				if err := visit(dep); err != nil {
					return err
				}
			}
		}
		color[n] = black
		return nil
	}

	for _, n := range nodes {
		if color[n] == white {
			if err := visit(n); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Repository) GetJob(ctx context.Context, id string) (domain.Job, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT id, state, priority, image, command, env, timeout_seconds,
			retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb,
			cancel_requested, next_run_at, last_error, created_at, updated_at, completed_at
		FROM jobs
		WHERE id = $1
	`, id)
	return scanJob(row)
}

func (r *Repository) ListJobs(ctx context.Context, state string, limit int) ([]domain.Job, error) {
	query := `
		SELECT id, state, priority, image, command, env, timeout_seconds,
			retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb,
			cancel_requested, next_run_at, last_error, created_at, updated_at, completed_at
		FROM jobs
	`
	args := []any{}
	if state != "" {
		query += ` WHERE state = $1`
		args = append(args, state)
	}
	query += ` ORDER BY created_at DESC LIMIT $` + fmt.Sprint(len(args)+1)
	args = append(args, limit)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []domain.Job
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

// JobAttempts returns a job's attempts in order — the retry audit trail (worker,
// exit code, error, timing per attempt).
func (r *Repository) JobAttempts(ctx context.Context, jobID string) ([]domain.Attempt, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, job_id, worker_id, attempt_number, state, lease_expires_at, exit_code,
			error_message, log_ref, started_at, finished_at
		FROM job_attempts
		WHERE job_id = $1
		ORDER BY attempt_number ASC
	`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var attempts []domain.Attempt
	for rows.Next() {
		attempt, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		attempts = append(attempts, attempt)
	}
	return attempts, rows.Err()
}

// JobLogs returns a job's captured log chunks grouped by attempt, each in arrival
// order. Chunks are capped per attempt by the log-retention limit (AppendLog).
func (r *Repository) JobLogs(ctx context.Context, jobID string) ([]domain.AttemptLogs, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT a.id, a.attempt_number, t.log_chunk
		FROM job_attempts a
		JOIN task_logs t ON t.attempt_id = a.id
		WHERE a.job_id = $1
		ORDER BY a.attempt_number ASC, t.id ASC
	`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []domain.AttemptLogs
	indexByAttempt := make(map[string]int)
	for rows.Next() {
		var attemptID string
		var attemptNumber int32
		var chunk string
		if err := rows.Scan(&attemptID, &attemptNumber, &chunk); err != nil {
			return nil, err
		}
		i, ok := indexByAttempt[attemptID]
		if !ok {
			result = append(result, domain.AttemptLogs{AttemptID: attemptID, AttemptNumber: attemptNumber})
			i = len(result) - 1
			indexByAttempt[attemptID] = i
		}
		result[i].Chunks = append(result[i].Chunks, chunk)
	}
	return result, rows.Err()
}

func (r *Repository) CancelJob(ctx context.Context, id string) (domain.Job, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Job{}, err
	}
	defer tx.Rollback(ctx)

	job, err := scanJob(tx.QueryRow(ctx, `
		UPDATE jobs
		SET
			cancel_requested = TRUE,
			state = CASE
				WHEN state IN ('created', 'queued', 'retrying', 'blocked') THEN 'cancelled'::job_state
				ELSE state
			END,
			completed_at = CASE
				WHEN state IN ('created', 'queued', 'retrying', 'blocked') THEN NOW()
				ELSE completed_at
			END
		WHERE id = $1
		RETURNING id, state, priority, image, command, env, timeout_seconds,
			retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb,
			cancel_requested, next_run_at, last_error, created_at, updated_at, completed_at
	`, id))
	if err != nil {
		return domain.Job{}, err
	}

	if job.State == domain.JobStateCancelled {
		if err := cancelDownstream(ctx, tx, id, "upstream dependency cancelled"); err != nil {
			return domain.Job{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func (r *Repository) RetryJob(ctx context.Context, id string) (domain.Job, error) {
	row := r.pool.QueryRow(ctx, `
		UPDATE jobs
		SET
			state = 'retrying',
			cancel_requested = FALSE,
			next_run_at = NOW(),
			last_error = NULL,
			completed_at = NULL
		WHERE id = $1 AND state IN ('failed', 'cancelled')
		RETURNING id, state, priority, image, command, env, timeout_seconds,
			retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb,
			cancel_requested, next_run_at, last_error, created_at, updated_at, completed_at
	`, id)
	return scanJob(row)
}

func (r *Repository) RegisterWorker(ctx context.Context, hostname string, capacity int32, apiKey string) (domain.Worker, error) {
	sum := sha256.Sum256([]byte(apiKey))
	row := r.pool.QueryRow(ctx, `
		INSERT INTO workers (hostname, capacity, running_tasks, status, api_key_hash)
		VALUES ($1, $2, 0, 'active', $3)
		RETURNING id, hostname, capacity, running_tasks, status, registered_at, last_heartbeat_at
	`, hostname, capacity, hex.EncodeToString(sum[:]))
	return scanWorker(row)
}

func (r *Repository) ValidateWorker(ctx context.Context, workerID, apiKey string) error {
	var stored string
	sum := sha256.Sum256([]byte(apiKey))
	err := r.pool.QueryRow(ctx, `SELECT api_key_hash FROM workers WHERE id = $1`, workerID).Scan(&stored)
	if err != nil {
		return err
	}
	if stored != hex.EncodeToString(sum[:]) {
		return errors.New("invalid worker credentials")
	}
	return nil
}

func (r *Repository) UnregisterWorker(ctx context.Context, workerID string) error {
	tag, err := r.pool.Exec(ctx, `UPDATE workers SET status = 'offline', running_tasks = 0 WHERE id = $1`, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *Repository) LeaseJob(ctx context.Context, workerID string) (*domain.Attempt, *domain.Job, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(ctx)

	var capacity, running int32
	var status domain.WorkerStatus
	err = tx.QueryRow(ctx, `
		SELECT capacity, running_tasks, status
		FROM workers
		WHERE id = $1
		FOR UPDATE
	`, workerID).Scan(&capacity, &running, &status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, err
	}
	if status != domain.WorkerStatusActive || running >= capacity {
		if err := tx.Commit(ctx); err != nil {
			return nil, nil, err
		}
		return nil, nil, nil
	}

	var jobID string
	err = tx.QueryRow(ctx, `
		SELECT id
		FROM jobs
		WHERE state IN ('queued', 'retrying')
			AND cancel_requested = FALSE
			AND next_run_at <= NOW()
		ORDER BY priority DESC, created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`).Scan(&jobID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			if err := tx.Commit(ctx); err != nil {
				return nil, nil, err
			}
			return nil, nil, nil
		}
		return nil, nil, err
	}

	job, err := scanJob(tx.QueryRow(ctx, `
		UPDATE jobs
		SET state = 'processing'
		WHERE id = $1
		RETURNING id, state, priority, image, command, env, timeout_seconds,
			retry_max_attempts, retry_backoff_seconds, resource_cpu, resource_memory_mb,
			cancel_requested, next_run_at, last_error, created_at, updated_at, completed_at
	`, jobID))
	if err != nil {
		return nil, nil, err
	}

	var nextAttempt int32
	err = tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(attempt_number), 0) + 1
		FROM job_attempts
		WHERE job_id = $1
	`, jobID).Scan(&nextAttempt)
	if err != nil {
		return nil, nil, err
	}

	attemptID := uuid.NewString()
	attempt, err := scanAttempt(tx.QueryRow(ctx, `
		INSERT INTO job_attempts (id, job_id, worker_id, attempt_number, state, lease_expires_at)
		VALUES ($1, $2, $3, $4, 'processing', NOW() + $5::interval)
		RETURNING id, job_id, worker_id, attempt_number, state, lease_expires_at, exit_code,
			error_message, log_ref, started_at, finished_at
	`, attemptID, jobID, workerID, nextAttempt, durationToInterval(r.leaseDuration)))
	if err != nil {
		return nil, nil, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE workers
		SET running_tasks = running_tasks + 1, last_heartbeat_at = NOW()
		WHERE id = $1
	`, workerID); err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return &attempt, &job, nil
}

func (r *Repository) RecordHeartbeat(ctx context.Context, workerID string, runningTasks int32, activeAttemptIDs []string) ([]string, error) {
	rawAttempts, err := json.Marshal(activeAttemptIDs)
	if err != nil {
		return nil, err
	}
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		UPDATE workers
		SET running_tasks = $2, last_heartbeat_at = NOW(), status = 'active'
		WHERE id = $1
	`, workerID, runningTasks)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrNotFound
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO heartbeats (worker_id, active_attempt_ids, running_tasks)
		VALUES ($1, $2, $3)
	`, workerID, rawAttempts, runningTasks); err != nil {
		return nil, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE job_attempts
		SET lease_expires_at = NOW() + $2::interval
		WHERE worker_id = $1 AND state = 'processing'
	`, workerID, durationToInterval(r.leaseDuration)); err != nil {
		return nil, err
	}

	rows, err := tx.Query(ctx, `
		SELECT a.id
		FROM job_attempts a
		JOIN jobs j ON j.id = a.job_id
		WHERE a.worker_id = $1
			AND a.state = 'processing'
			AND j.cancel_requested = TRUE
	`, workerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cancelled []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		cancelled = append(cancelled, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return cancelled, nil
}

// ReportResult records a terminal result for an attempt and advances its job. It
// returns the job's resulting state (completed/cancelled/retrying/failed) so callers
// can emit metrics; an empty state means the attempt was already terminal (no-op).
func (r *Repository) ReportResult(ctx context.Context, input ReportResultInput) (domain.JobState, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)

	var attempt domain.Attempt
	attempt, err = scanAttempt(tx.QueryRow(ctx, `
		SELECT id, job_id, worker_id, attempt_number, state, lease_expires_at, exit_code,
			error_message, log_ref, started_at, finished_at
		FROM job_attempts
		WHERE id = $1
		FOR UPDATE
	`, input.AttemptID))
	if err != nil {
		return "", err
	}
	if attempt.State != domain.JobStateProcessing {
		return "", tx.Commit(ctx)
	}

	finishedAt := time.Now().UTC()
	if _, err := tx.Exec(ctx, `
		UPDATE job_attempts
		SET state = $2, exit_code = $3, error_message = $4, log_ref = $5, finished_at = $6
		WHERE id = $1
	`, input.AttemptID, input.TerminalState, input.ExitCode, input.ErrorMessage, input.LogRef, finishedAt); err != nil {
		return "", err
	}

	resultState := input.TerminalState
	switch input.TerminalState {
	case domain.JobStateCompleted:
		if _, err = tx.Exec(ctx, `
			UPDATE jobs
			SET state = 'completed', completed_at = $2, last_error = NULL
			WHERE id = $1 AND state = 'processing'
		`, input.JobID, finishedAt); err == nil {
			err = promoteReadyDependents(ctx, tx, input.JobID)
		}
	case domain.JobStateCancelled:
		if _, err = tx.Exec(ctx, `
			UPDATE jobs
			SET state = 'cancelled', completed_at = $2, last_error = $3
			WHERE id = $1 AND state = 'processing'
		`, input.JobID, finishedAt, input.ErrorMessage); err == nil {
			err = cancelDownstream(ctx, tx, input.JobID, "upstream dependency cancelled")
		}
	default:
		var maxAttempts, backoff int32
		err = tx.QueryRow(ctx, `
			SELECT retry_max_attempts, retry_backoff_seconds
			FROM jobs
			WHERE id = $1
			FOR UPDATE
		`, input.JobID).Scan(&maxAttempts, &backoff)
		if err == nil {
			if attempt.AttemptNumber < maxAttempts {
				resultState = domain.JobStateRetrying
				_, err = tx.Exec(ctx, `
					UPDATE jobs
					SET state = 'retrying',
						last_error = $2,
						next_run_at = NOW() + $3::interval
					WHERE id = $1
				`, input.JobID, input.ErrorMessage, durationToInterval(time.Duration(backoff)*time.Second))
			} else {
				resultState = domain.JobStateFailed
				if _, err = tx.Exec(ctx, `
					UPDATE jobs
					SET state = 'failed',
						last_error = $2,
						completed_at = $3
					WHERE id = $1
				`, input.JobID, input.ErrorMessage, finishedAt); err == nil {
					err = cancelDownstream(ctx, tx, input.JobID, "upstream dependency failed")
				}
			}
		}
	}
	if err != nil {
		return "", err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE workers
		SET running_tasks = GREATEST(running_tasks - 1, 0)
		WHERE id = $1
	`, input.WorkerID); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return resultState, nil
}

func (r *Repository) AppendLog(ctx context.Context, attemptID, chunk string, maxRows int) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `
		INSERT INTO task_logs (attempt_id, log_chunk)
		VALUES ($1, $2)
	`, attemptID, chunk); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `
		DELETE FROM task_logs
		WHERE id IN (
			SELECT id
			FROM task_logs
			WHERE attempt_id = $1
			ORDER BY created_at DESC
			OFFSET $2
		)
	`, attemptID, maxRows); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Repository) ListWorkers(ctx context.Context) ([]domain.Worker, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, hostname, capacity, running_tasks, status, registered_at, last_heartbeat_at
		FROM workers
		ORDER BY registered_at DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []domain.Worker
	for rows.Next() {
		worker, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}

func (r *Repository) ReapStaleWorkers(ctx context.Context, heartbeatTTL time.Duration) ([]string, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id
		FROM workers
		WHERE status = 'active'
			AND last_heartbeat_at < NOW() - $1::interval
		FOR UPDATE
	`, durationToInterval(heartbeatTTL))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var staleWorkers []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		staleWorkers = append(staleWorkers, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, workerID := range staleWorkers {
		if _, err := tx.Exec(ctx, `
			UPDATE workers
			SET status = 'stale', running_tasks = 0
			WHERE id = $1
		`, workerID); err != nil {
			return nil, err
		}

		attemptRows, err := tx.Query(ctx, `
			SELECT a.id, a.job_id, a.attempt_number, j.retry_max_attempts, j.retry_backoff_seconds, j.cancel_requested
			FROM job_attempts a
			JOIN jobs j ON j.id = a.job_id
			WHERE a.worker_id = $1
				AND a.state = 'processing'
			FOR UPDATE
		`, workerID)
		if err != nil {
			return nil, err
		}

		var attempts []failedAttempt
		for attemptRows.Next() {
			var item failedAttempt
			if err := attemptRows.Scan(&item.attemptID, &item.jobID, &item.attemptNumber, &item.maxAttempts, &item.backoffSeconds, &item.cancelRequested); err != nil {
				attemptRows.Close()
				return nil, err
			}
			attempts = append(attempts, item)
		}
		if err := attemptRows.Err(); err != nil {
			attemptRows.Close()
			return nil, err
		}
		attemptRows.Close()

		for _, attempt := range attempts {
			if err := advanceAfterFailedAttempt(ctx, tx, attempt, "worker heartbeat lost"); err != nil {
				return nil, err
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return staleWorkers, nil
}

// failedAttempt carries the fields needed to fail an in-flight attempt and advance
// its job. Shared by ReapStaleWorkers (whole dead worker) and ExpireStaleLeases
// (a single expired lease).
type failedAttempt struct {
	attemptID       string
	jobID           string
	attemptNumber   int32
	maxAttempts     int32
	backoffSeconds  int32
	cancelRequested bool
}

// advanceAfterFailedAttempt marks a processing attempt as failed and transitions
// its job: cancelled if cancellation was requested, retrying (with backoff) while
// attempts remain, otherwise failed. Runs inside the caller's transaction; the
// job UPDATEs are guarded on `state = 'processing'` so a concurrent ReportResult
// can never be clobbered.
func advanceAfterFailedAttempt(ctx context.Context, tx pgx.Tx, a failedAttempt, reason string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE job_attempts
		SET state = 'failed', error_message = $2, finished_at = NOW()
		WHERE id = $1 AND state = 'processing'
	`, a.attemptID, reason); err != nil {
		return err
	}

	switch {
	case a.cancelRequested:
		if _, err := tx.Exec(ctx, `
			UPDATE jobs
			SET state = 'cancelled', completed_at = NOW(), last_error = $2
			WHERE id = $1 AND state = 'processing'
		`, a.jobID, "cancelled after "+reason); err != nil {
			return err
		}
		return cancelDownstream(ctx, tx, a.jobID, "upstream dependency cancelled")
	case a.attemptNumber < a.maxAttempts:
		_, err := tx.Exec(ctx, `
			UPDATE jobs
			SET state = 'retrying', last_error = $2, next_run_at = NOW() + $3::interval
			WHERE id = $1 AND state = 'processing'
		`, a.jobID, reason, durationToInterval(time.Duration(a.backoffSeconds)*time.Second))
		return err
	default:
		if _, err := tx.Exec(ctx, `
			UPDATE jobs
			SET state = 'failed', completed_at = NOW(), last_error = $2
			WHERE id = $1 AND state = 'processing'
		`, a.jobID, reason); err != nil {
			return err
		}
		return cancelDownstream(ctx, tx, a.jobID, "upstream dependency failed")
	}
}

// promoteReadyDependents moves any 'blocked' dependents of the just-completed job to
// 'queued', but only once every one of their dependencies has completed.
func promoteReadyDependents(ctx context.Context, tx pgx.Tx, completedJobID string) error {
	_, err := tx.Exec(ctx, `
		UPDATE jobs
		SET state = 'queued'
		WHERE state = 'blocked'
			AND id IN (SELECT job_id FROM job_dependencies WHERE depends_on_job_id = $1)
			AND NOT EXISTS (
				SELECT 1
				FROM job_dependencies d
				JOIN jobs dep ON dep.id = d.depends_on_job_id
				WHERE d.job_id = jobs.id AND dep.state <> 'completed'
			)
	`, completedJobID)
	return err
}

// cancelDownstream fail-fast cancels every transitive dependent of a job that has
// failed or been cancelled. Dependents are still 'blocked' at that point (a job only
// leaves 'blocked' once all its dependencies complete), so one recursive sweep covers
// the whole downstream subtree.
func cancelDownstream(ctx context.Context, tx pgx.Tx, jobID, reason string) error {
	_, err := tx.Exec(ctx, `
		WITH RECURSIVE downstream AS (
			SELECT job_id FROM job_dependencies WHERE depends_on_job_id = $1
			UNION
			SELECT d.job_id
			FROM job_dependencies d
			JOIN downstream ds ON d.depends_on_job_id = ds.job_id
		)
		UPDATE jobs
		SET state = 'cancelled', completed_at = NOW(), last_error = $2
		WHERE id IN (SELECT job_id FROM downstream) AND state = 'blocked'
	`, jobID, reason)
	return err
}

// ExpireStaleLeases reclaims individual attempts whose lease has passed
// `lease_expires_at`, even when the owning worker is otherwise alive — a mechanism
// distinct from whole-worker reaping. Each expired attempt is failed and its job
// advanced (retry/fail/cancel); the reclaimed attempt IDs are returned. The
// worker's `running_tasks` is intentionally left to self-heal on the next
// heartbeat (or a full reap), which avoids a lock cycle with RecordHeartbeat.
func (r *Repository) ExpireStaleLeases(ctx context.Context) ([]string, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT a.id, a.job_id, a.attempt_number,
			j.retry_max_attempts, j.retry_backoff_seconds, j.cancel_requested
		FROM job_attempts a
		JOIN jobs j ON j.id = a.job_id
		WHERE a.state = 'processing'
			AND a.lease_expires_at < NOW()
		FOR UPDATE OF a SKIP LOCKED
	`)
	if err != nil {
		return nil, err
	}

	var expired []failedAttempt
	for rows.Next() {
		var a failedAttempt
		if err := rows.Scan(&a.attemptID, &a.jobID, &a.attemptNumber, &a.maxAttempts, &a.backoffSeconds, &a.cancelRequested); err != nil {
			rows.Close()
			return nil, err
		}
		expired = append(expired, a)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	reclaimed := make([]string, 0, len(expired))
	for _, a := range expired {
		if err := advanceAfterFailedAttempt(ctx, tx, a, "lease expired"); err != nil {
			return nil, err
		}
		reclaimed = append(reclaimed, a.attemptID)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return reclaimed, nil
}

// Stats is a point-in-time snapshot used to publish gauges.
type Stats struct {
	JobsByState   map[string]int
	WorkersActive int
	LeasesActive  int
}

// CollectStats returns queue depth by job state, the active worker count, and the
// number of in-flight leases.
func (r *Repository) CollectStats(ctx context.Context) (Stats, error) {
	stats := Stats{JobsByState: make(map[string]int)}

	rows, err := r.pool.Query(ctx, `SELECT state::text, count(*) FROM jobs GROUP BY state`)
	if err != nil {
		return stats, err
	}
	for rows.Next() {
		var state string
		var count int
		if err := rows.Scan(&state, &count); err != nil {
			rows.Close()
			return stats, err
		}
		stats.JobsByState[state] = count
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return stats, err
	}
	rows.Close()

	if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM workers WHERE status = 'active'`).Scan(&stats.WorkersActive); err != nil {
		return stats, err
	}
	if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM job_attempts WHERE state = 'processing'`).Scan(&stats.LeasesActive); err != nil {
		return stats, err
	}
	return stats, nil
}

func defaultEnv(input map[string]string) map[string]string {
	if input == nil {
		return map[string]string{}
	}
	return input
}

func durationToInterval(value time.Duration) string {
	return fmt.Sprintf("%.0f seconds", value.Seconds())
}

func max(value, fallback int32) int32 {
	if value <= 0 {
		return fallback
	}
	return value
}

type scanner interface {
	Scan(dest ...any) error
}

func scanJob(row scanner) (domain.Job, error) {
	var (
		job         domain.Job
		commandRaw  []byte
		envRaw      []byte
		lastError   *string
		completedAt *time.Time
	)
	err := row.Scan(
		&job.ID,
		&job.State,
		&job.Priority,
		&job.Image,
		&commandRaw,
		&envRaw,
		&job.TimeoutSeconds,
		&job.RetryPolicy.MaxAttempts,
		&job.RetryPolicy.BackoffSeconds,
		&job.ResourceHints.CPU,
		&job.ResourceHints.MemoryMB,
		&job.CancelRequested,
		&job.NextRunAt,
		&lastError,
		&job.CreatedAt,
		&job.UpdatedAt,
		&completedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Job{}, ErrNotFound
		}
		return domain.Job{}, err
	}
	if err := json.Unmarshal(commandRaw, &job.Command); err != nil {
		return domain.Job{}, err
	}
	if err := json.Unmarshal(envRaw, &job.Env); err != nil {
		return domain.Job{}, err
	}
	if lastError != nil {
		job.LastError = *lastError
	}
	job.CompletedAt = completedAt
	return job, nil
}

func scanAttempt(row scanner) (domain.Attempt, error) {
	var attempt domain.Attempt
	var (
		workerID   *string
		errorMsg   *string
		logRef     *string
		exitCode   *int32
		finishedAt *time.Time
	)
	err := row.Scan(
		&attempt.ID,
		&attempt.JobID,
		&workerID,
		&attempt.AttemptNumber,
		&attempt.State,
		&attempt.LeaseExpiresAt,
		&exitCode,
		&errorMsg,
		&logRef,
		&attempt.StartedAt,
		&finishedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Attempt{}, ErrNotFound
		}
		return domain.Attempt{}, err
	}
	if workerID != nil {
		attempt.WorkerID = *workerID
	}
	if errorMsg != nil {
		attempt.ErrorMessage = *errorMsg
	}
	if logRef != nil {
		attempt.LogRef = *logRef
	}
	attempt.ExitCode = exitCode
	attempt.FinishedAt = finishedAt
	return attempt, nil
}

func scanWorker(row scanner) (domain.Worker, error) {
	var worker domain.Worker
	err := row.Scan(
		&worker.ID,
		&worker.Hostname,
		&worker.Capacity,
		&worker.RunningTasks,
		&worker.Status,
		&worker.RegisteredAt,
		&worker.LastHeartbeatAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Worker{}, ErrNotFound
		}
		return domain.Worker{}, err
	}
	return worker, nil
}
