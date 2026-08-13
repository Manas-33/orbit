package service

import (
	"context"
	"log/slog"
	"time"

	"github.com/manas-33/orbit/internal/persistence"
)

type Orchestrator struct {
	repo            *persistence.Repository
	log             *slog.Logger
	dispatchEvery   time.Duration
	reapEvery       time.Duration
	heartbeatExpiry time.Duration
}

func NewOrchestrator(repo *persistence.Repository, logger *slog.Logger, dispatchEvery, reapEvery, heartbeatExpiry time.Duration) *Orchestrator {
	return &Orchestrator{
		repo:            repo,
		log:             logger,
		dispatchEvery:   dispatchEvery,
		reapEvery:       reapEvery,
		heartbeatExpiry: heartbeatExpiry,
	}
}

func (o *Orchestrator) Run(ctx context.Context) {
	go o.runLoop(ctx, "dispatcher", o.dispatchEvery, func(ctx context.Context) error {
		// Leasing is pull-based: workers claim jobs in LeaseTask via
		// SELECT ... FOR UPDATE SKIP LOCKED, so the dispatch tick has no push
		// work of its own.
		return nil
	})

	go o.runLoop(ctx, "reaper", o.reapEvery, func(ctx context.Context) error {
		staleWorkers, err := o.repo.ReapStaleWorkers(ctx, o.heartbeatExpiry)
		if err == nil && len(staleWorkers) > 0 {
			o.log.Warn("reaped stale workers", "count", len(staleWorkers), "workers", staleWorkers)
		}
		return err
	})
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
