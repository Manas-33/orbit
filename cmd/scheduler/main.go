package main

import (
	"log/slog"
	"os"

	"github.com/manas-33/orbit/internal/app"
	"github.com/manas-33/orbit/internal/config"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()
	if err := app.Run(cfg, logger); err != nil {
		logger.Error("orbit scheduler exited", "error", err)
		os.Exit(1)
	}
}
