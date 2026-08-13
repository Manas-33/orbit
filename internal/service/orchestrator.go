package service

import (
	"context"
	"log/slog"
	"time"

	"github.com/manas-33/orbit/internal/domain"
	"github.com/manas-33/orbit/internal/metrics"
	"github.com/manas-33/orbit/internal/persistence"
)

type Orchestrator struct {
	repo            *persistence.Repository
	log             *slog.Logger
	hub             *DispatchHub
	dispatchEvery   time.Duration
	reapEvery       time.Duration
	heartbeatExpiry time.Duration
}

func NewOrchestrator(repo *persistence.Repository, logger *slog.Logger, dispatchEvery, reapEvery, heartbeatExpiry time.Duration, hub *DispatchHub) *Orchestrator {
	return &Orchestrator{
		repo:            repo,
		log:             logger,
		hub:             hub,
		dispatchEvery:   dispatchEvery,
		reapEvery:       reapEvery,
		heartbeatExpiry: heartbeatExpiry,
	}
}

func (o *Orchestrator) Run(ctx context.Context) {
	go o.runLoop(ctx, "dispatcher", o.dispatchEvery, func(ctx context.Context) error {
		// Periodic safety-net wake-up: nudges any long-polling workers to re-check
		// the queue even if a Signal was missed (e.g. a retry became due on its own).
		o.hub.Signal()
		return nil
	})

	go o.runLoop(ctx, "reaper", o.reapEvery, func(ctx context.Context) error {
		staleWorkers, err := o.repo.ReapStaleWorkers(ctx, o.heartbeatExpiry)
		if err != nil {
			return err
		}
		if len(staleWorkers) > 0 {
			metrics.WorkersReaped.Add(float64(len(staleWorkers)))
			o.log.Warn("reaped stale workers", "count", len(staleWorkers), "workers", staleWorkers)
		}

		expired, err := o.repo.ExpireStaleLeases(ctx)
		if err != nil {
			return err
		}
		if len(expired) > 0 {
			metrics.LeasesExpired.Add(float64(len(expired)))
			o.log.Warn("reclaimed expired leases", "count", len(expired), "attempts", expired)
		}
		return nil
	})

	go o.runLoop(ctx, "metrics", o.dispatchEvery, func(ctx context.Context) error {
		stats, err := o.repo.CollectStats(ctx)
		if err != nil {
			return err
		}
		for _, st := range allJobStates {
			metrics.QueueDepth.WithLabelValues(string(st)).Set(float64(stats.JobsByState[string(st)]))
		}
		metrics.WorkersActive.Set(float64(stats.WorkersActive))
		metrics.LeasesActive.Set(float64(stats.LeasesActive))
		return nil
	})
}

var allJobStates = []domain.JobState{
	domain.JobStateCreated,
	domain.JobStateQueued,
	domain.JobStateProcessing,
	domain.JobStateRetrying,
	domain.JobStateCompleted,
	domain.JobStateFailed,
	domain.JobStateCancelled,
}

func (o *Orchestrator) runLoop(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := fn(ctx); err != nil {
				o.log.Error("background loop failed", "loop", name, "error", err)
			}
		}
	}
}
