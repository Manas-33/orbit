package app

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	orbitv1 "github.com/manas-33/orbit/gen/orbit/v1"
	"github.com/manas-33/orbit/internal/api"
	"github.com/manas-33/orbit/internal/config"
	"github.com/manas-33/orbit/internal/persistence"
	"github.com/manas-33/orbit/internal/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func Run(cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbpool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer dbpool.Close()

	repo := persistence.NewRepository(dbpool, cfg.LeaseDuration)
	hub := service.NewDispatchHub()
	orchestrator := service.NewOrchestrator(repo, logger, cfg.DispatchInterval, cfg.ReaperInterval, cfg.HeartbeatTTL, hub)
	orchestrator.Run(ctx)

	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewHTTPServer(logger, repo, cfg.APIKey, hub).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	grpcServer := grpc.NewServer()
	orbitv1.RegisterWorkerServiceServer(grpcServer, api.NewWorkerGRPCServer(
		logger,
		repo,
		cfg.APIKey,
		int32(cfg.HeartbeatTTL.Seconds()/2),
		int32(cfg.DispatchInterval.Milliseconds()),
		cfg.MaxLogsPerAttempt,
		hub,
		cfg.DispatchWait,
	))
	reflection.Register(grpcServer)

	errCh := make(chan error, 2)
	go func() {
		logger.Info("starting http server", "addr", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()
	go func() {
		logger.Info("starting grpc server", "addr", cfg.GRPCAddr)
		listener, err := net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			errCh <- err
			return
		}
		if err := grpcServer.Serve(listener); err != nil {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		grpcServer.GracefulStop()
		return httpServer.Shutdown(shutdownCtx)
	}
}
