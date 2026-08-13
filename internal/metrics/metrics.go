// Package metrics defines Orbit's Prometheus collectors. They register on the
// default registry at init and are served at /metrics.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// DispatchLatency measures how long a job waits after becoming runnable before a
	// worker leases it — the number that shows the long-poll dispatch hub's effect.
	DispatchLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "orbit_dispatch_latency_seconds",
		Help:    "Seconds from a job becoming runnable to being leased by a worker.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
	})

	// JobRetries counts attempts rescheduled as retries after a failed result report.
	JobRetries = promauto.NewCounter(prometheus.CounterOpts{
		Name: "orbit_job_retries_total",
		Help: "Job attempts rescheduled as retries after a failed result report.",
	})

	// WorkersReaped counts workers marked stale by the heartbeat reaper.
	WorkersReaped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "orbit_workers_reaped_total",
		Help: "Workers marked stale by the reaper after missing heartbeats.",
	})

	// LeasesExpired counts attempts reclaimed by the lease-expiry sweep.
	LeasesExpired = promauto.NewCounter(prometheus.CounterOpts{
		Name: "orbit_leases_expired_total",
		Help: "Attempts reclaimed by the lease-expiry sweep.",
	})

	// QueueDepth reports the number of jobs in each state.
	QueueDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "orbit_queue_depth",
		Help: "Number of jobs in each state.",
	}, []string{"state"})

	// WorkersActive reports the number of workers currently active.
	WorkersActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "orbit_workers_active",
		Help: "Workers currently in the active state.",
	})

	// LeasesActive reports the number of attempts currently processing.
	LeasesActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "orbit_leases_active",
		Help: "Attempts currently in the processing state.",
	})
)
