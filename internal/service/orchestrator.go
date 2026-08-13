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
			o.log.Warn("reaped stale workers", "count", len(staleWorkers), "workers", staleWorkers)
		}

		expired, err := o.repo.ExpireStaleLeases(ctx)
		if err != nil {
			return err
		}
		if len(expired) > 0 {
			o.log.Warn("reclaimed expired leases", "count", len(expired), "attempts", expired)
		}
		return nil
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
