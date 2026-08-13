package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	orbitv1 "github.com/manas-33/orbit/gen/orbit/v1"
	"github.com/manas-33/orbit/internal/domain"
	"github.com/manas-33/orbit/internal/metrics"
	"github.com/manas-33/orbit/internal/persistence"
	"github.com/manas-33/orbit/internal/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type WorkerGRPCServer struct {
	orbitv1.UnimplementedWorkerServiceServer
	log             *slog.Logger
	repo            *persistence.Repository
	hub             *service.DispatchHub
	apiKey          string
	heartbeatSecs   int32
	leasePollMillis int32
	maxLogRows      int
	dispatchWait    time.Duration
}

func NewWorkerGRPCServer(logger *slog.Logger, repo *persistence.Repository, apiKey string, heartbeatSecs, leasePollMillis int32, maxLogRows int, hub *service.DispatchHub, dispatchWait time.Duration) *WorkerGRPCServer {
	return &WorkerGRPCServer{
		log:             logger,
		repo:            repo,
		hub:             hub,
		apiKey:          apiKey,
		heartbeatSecs:   heartbeatSecs,
		leasePollMillis: leasePollMillis,
		maxLogRows:      maxLogRows,
		dispatchWait:    dispatchWait,
	}
}

func (s *WorkerGRPCServer) RegisterWorker(ctx context.Context, request *orbitv1.RegisterWorkerRequest) (*orbitv1.RegisterWorkerResponse, error) {
	if request.GetApiKey() != s.apiKey {
		return nil, status.Error(codes.Unauthenticated, "invalid api key")
	}
	worker, err := s.repo.RegisterWorker(ctx, request.GetHostname(), request.GetCapacity(), request.GetApiKey())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &orbitv1.RegisterWorkerResponse{
		Worker: &orbitv1.Worker{
			Id:                worker.ID,
			Hostname:          worker.Hostname,
			Capacity:          worker.Capacity,
			RunningTasks:      worker.RunningTasks,
			Status:            string(worker.Status),
			RegisteredAtUnix:  worker.RegisteredAt.Unix(),
			LastHeartbeatUnix: worker.LastHeartbeatAt.Unix(),
		},
		HeartbeatIntervalSeconds: s.heartbeatSecs,
		LeasePollIntervalMillis:  s.leasePollMillis,
	}, nil
}

func (s *WorkerGRPCServer) UnregisterWorker(ctx context.Context, request *orbitv1.UnregisterWorkerRequest) (*orbitv1.UnregisterWorkerResponse, error) {
	if err := s.repo.UnregisterWorker(ctx, request.GetWorkerId()); err != nil {
		if errors.Is(err, persistence.ErrNotFound) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &orbitv1.UnregisterWorkerResponse{}, nil
}

func (s *WorkerGRPCServer) LeaseTask(ctx context.Context, request *orbitv1.LeaseTaskRequest) (*orbitv1.LeaseTaskResponse, error) {
	attempt, job, err := s.repo.LeaseJob(ctx, request.GetWorkerId())
	if err != nil {
		if errors.Is(err, persistence.ErrNotFound) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if attempt == nil || job == nil {
		// No work right now: park on the dispatch hub for a short window, then try
		// once more. A newly created job or freed capacity wakes us immediately, so
		// this replaces blind client polling with near-instant, event-driven leasing.
		s.hub.Wait(ctx, s.dispatchWait)
		attempt, job, err = s.repo.LeaseJob(ctx, request.GetWorkerId())
		if err != nil {
			if errors.Is(err, persistence.ErrNotFound) {
				return nil, status.Error(codes.NotFound, err.Error())
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		if attempt == nil || job == nil {
			return &orbitv1.LeaseTaskResponse{}, nil
		}
	}

	metrics.DispatchLatency.Observe(time.Since(job.NextRunAt).Seconds())
	return &orbitv1.LeaseTaskResponse{
		Lease: &orbitv1.AttemptLease{
			AttemptId:     attempt.ID,
			JobId:         job.ID,
			AttemptNumber: attempt.AttemptNumber,
			Priority:      job.Priority,
			Spec: &orbitv1.JobSpec{
				Image:          job.Image,
				Command:        job.Command,
				Env:            job.Env,
				TimeoutSeconds: job.TimeoutSeconds,
				RetryPolicy: &orbitv1.RetryPolicy{
					MaxAttempts:    job.RetryPolicy.MaxAttempts,
					BackoffSeconds: job.RetryPolicy.BackoffSeconds,
				},
				ResourceHints: &orbitv1.ResourceHints{
					Cpu:      job.ResourceHints.CPU,
					MemoryMb: job.ResourceHints.MemoryMB,
				},
			},
		},
	}, nil
}

func (s *WorkerGRPCServer) Heartbeat(ctx context.Context, request *orbitv1.HeartbeatRequest) (*orbitv1.HeartbeatResponse, error) {
	cancelAttemptIDs, err := s.repo.RecordHeartbeat(ctx, request.GetWorkerId(), request.GetRunningTasks(), request.GetActiveAttemptIds())
	if err != nil {
		if errors.Is(err, persistence.ErrNotFound) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &orbitv1.HeartbeatResponse{CancelAttemptIds: cancelAttemptIDs}, nil
}

func (s *WorkerGRPCServer) ReportResult(ctx context.Context, request *orbitv1.ReportResultRequest) (*orbitv1.ReportResultResponse, error) {
	state, err := s.repo.ReportResult(ctx, persistence.ReportResultInput{
		WorkerID:      request.GetWorkerId(),
		AttemptID:     request.GetAttemptId(),
		JobID:         request.GetJobId(),
		TerminalState: domain.JobState(request.GetTerminalState()),
		ExitCode:      request.GetExitCode(),
		ErrorMessage:  request.GetErrorMessage(),
		LogRef:        request.GetLogRef(),
	})
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if state == domain.JobStateRetrying {
		metrics.JobRetries.Inc()
	}
	s.hub.Signal() // a worker freed capacity — wake a parked waiter
	return &orbitv1.ReportResultResponse{}, nil
}

// StreamLogs receives a worker's live log chunks for an attempt and persists each
// one as it arrives, so logs are queryable while the task is still running.
func (s *WorkerGRPCServer) StreamLogs(stream orbitv1.WorkerService_StreamLogsServer) error {
	var persisted int32
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&orbitv1.StreamLogsResponse{ChunksPersisted: persisted})
		}
		if err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		if chunk.GetAttemptId() == "" || chunk.GetData() == "" {
			continue
		}
		if err := s.repo.AppendLog(stream.Context(), chunk.GetAttemptId(), chunk.GetData(), s.maxLogRows); err != nil {
			s.log.Warn("failed to append log chunk", "attempt_id", chunk.GetAttemptId(), "error", err)
			return status.Error(codes.Internal, err.Error())
		}
		persisted++
	}
}
