package persistence

import (
	"testing"
	"time"

	"github.com/manas-33/orbit/internal/domain"
)

func TestDurationToInterval(t *testing.T) {
	if got := durationToInterval(15 * time.Second); got != "15 seconds" {
		t.Fatalf("expected interval string, got %q", got)
	}
}

func TestDefaultEnv(t *testing.T) {
	env := defaultEnv(nil)
	if len(env) != 0 {
		t.Fatalf("expected empty env map")
	}
}

func TestJobStateConstants(t *testing.T) {
	if domain.JobStateRetrying != "retrying" {
		t.Fatalf("expected retrying state constant")
	}
}
