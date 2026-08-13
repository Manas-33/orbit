package domain

import "time"

type JobState string

const (
	JobStateCreated    JobState = "created"
	JobStateQueued     JobState = "queued"
	JobStateProcessing JobState = "processing"
	JobStateRetrying   JobState = "retrying"
	JobStateCompleted  JobState = "completed"
	JobStateFailed     JobState = "failed"
	JobStateCancelled  JobState = "cancelled"
	JobStateBlocked    JobState = "blocked"
)

type WorkerStatus string

const (
	WorkerStatusActive   WorkerStatus = "active"
	WorkerStatusStale    WorkerStatus = "stale"
	WorkerStatusDraining WorkerStatus = "draining"
	WorkerStatusOffline  WorkerStatus = "offline"
)

type RetryPolicy struct {
	MaxAttempts    int32 `json:"max_attempts"`
	BackoffSeconds int32 `json:"backoff_seconds"`
}

type ResourceHints struct {
	CPU      float64 `json:"cpu"`
	MemoryMB int32   `json:"memory_mb"`
}

type JobSpec struct {
	Image          string            `json:"image"`
	Command        []string          `json:"command"`
	Env            map[string]string `json:"env"`
	TimeoutSeconds int32             `json:"timeout_seconds"`
	RetryPolicy    RetryPolicy       `json:"retry_policy"`
	ResourceHints  ResourceHints     `json:"resource_hints"`
}

type Job struct {
	ID              string            `json:"id"`
	State           JobState          `json:"state"`
	Priority        int32             `json:"priority"`
	Image           string            `json:"image"`
	Command         []string          `json:"command"`
	Env             map[string]string `json:"env"`
	TimeoutSeconds  int32             `json:"timeout_seconds"`
	RetryPolicy     RetryPolicy       `json:"retry_policy"`
	ResourceHints   ResourceHints     `json:"resource_hints"`
	CancelRequested bool              `json:"cancel_requested"`
	NextRunAt       time.Time         `json:"next_run_at"`
	LastError       string            `json:"last_error,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
	CompletedAt     *time.Time        `json:"completed_at,omitempty"`
}

type Attempt struct {
	ID             string     `json:"id"`
	JobID          string     `json:"job_id"`
	WorkerID       string     `json:"worker_id,omitempty"`
	AttemptNumber  int32      `json:"attempt_number"`
	State          JobState   `json:"state"`
	LeaseExpiresAt time.Time  `json:"lease_expires_at"`
	ExitCode       *int32     `json:"exit_code,omitempty"`
	ErrorMessage   string     `json:"error_message,omitempty"`
	LogRef         string     `json:"log_ref,omitempty"`
	StartedAt      time.Time  `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
}

type Worker struct {
	ID              string       `json:"id"`
	Hostname        string       `json:"hostname"`
	Capacity        int32        `json:"capacity"`
	RunningTasks    int32        `json:"running_tasks"`
	Status          WorkerStatus `json:"status"`
	RegisteredAt    time.Time    `json:"registered_at"`
	LastHeartbeatAt time.Time    `json:"last_heartbeat_at"`
}

type CreateJobRequest struct {
	Priority       int32             `json:"priority"`
	Image          string            `json:"image"`
	Command        []string          `json:"command"`
	Env            map[string]string `json:"env"`
	TimeoutSeconds int32             `json:"timeout_seconds"`
	RetryPolicy    RetryPolicy       `json:"retry_policy"`
	ResourceHints  ResourceHints     `json:"resource_hints"`
}

// GraphNode is one job in a submitted DAG, identified by a client-supplied key that
// edges reference.
type GraphNode struct {
	Key string `json:"key"`
	CreateJobRequest
}

// GraphEdge declares that Job depends on DependsOn (both are node keys): Job only
// becomes runnable once DependsOn — and all its other dependencies — complete.
type GraphEdge struct {
	Job       string `json:"job"`
	DependsOn string `json:"depends_on"`
}

// CreateGraphRequest submits a DAG of jobs plus their dependency edges atomically.
type CreateGraphRequest struct {
	Nodes []GraphNode `json:"nodes"`
	Edges []GraphEdge `json:"edges"`
}

// AttemptLogs groups a single attempt's captured log chunks in arrival order.
type AttemptLogs struct {
	AttemptID     string   `json:"attempt_id"`
	AttemptNumber int32    `json:"attempt_number"`
	Chunks        []string `json:"chunks"`
}
