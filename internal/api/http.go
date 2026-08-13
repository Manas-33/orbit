package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/manas-33/orbit/internal/domain"
	"github.com/manas-33/orbit/internal/persistence"
	"github.com/manas-33/orbit/internal/service"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type HTTPServer struct {
	log    *slog.Logger
	repo   *persistence.Repository
	hub    *service.DispatchHub
	apiKey string
	mux    *http.ServeMux
}

func NewHTTPServer(logger *slog.Logger, repo *persistence.Repository, apiKey string, hub *service.DispatchHub) *HTTPServer {
	server := &HTTPServer{
		log:    logger,
		repo:   repo,
		hub:    hub,
		apiKey: apiKey,
		mux:    http.NewServeMux(),
	}
	server.routes()
	return server
}

func (s *HTTPServer) Handler() http.Handler {
	return s.authMiddleware(s.mux)
}

func (s *HTTPServer) routes() {
	s.mux.HandleFunc("/healthz", s.handleHealth)
	s.mux.Handle("/metrics", promhttp.Handler())
	s.mux.HandleFunc("/jobs", s.handleJobs)
	s.mux.HandleFunc("/jobs/", s.handleJobByID)
	s.mux.HandleFunc("/graphs", s.handleGraphs)
	s.mux.HandleFunc("/workers", s.handleWorkers)
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *HTTPServer) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		var req domain.CreateJobRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if req.Image == "" || len(req.Command) == 0 {
			writeError(w, http.StatusBadRequest, errors.New("image and command are required"))
			return
		}
		if req.TimeoutSeconds <= 0 {
			req.TimeoutSeconds = 300
		}
		job, err := s.repo.CreateJob(r.Context(), req)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		s.hub.Signal() // wake a parked worker to pick up the new job
		writeJSON(w, http.StatusCreated, job)
	case http.MethodGet:
		limit := 50
		if raw := r.URL.Query().Get("limit"); raw != "" {
			if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 && parsed <= 500 {
				limit = parsed
			}
		}
		jobs, err := s.repo.ListJobs(r.Context(), r.URL.Query().Get("state"), limit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, jobs)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// handleGraphs submits a DAG of jobs and dependency edges. Root jobs start queued;
// dependent jobs start blocked and are promoted as their dependencies complete.
func (s *HTTPServer) handleGraphs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req domain.CreateGraphRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	jobs, err := s.repo.CreateGraph(r.Context(), req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	s.hub.Signal() // root jobs are queued and ready to lease
	writeJSON(w, http.StatusCreated, jobs)
}

func (s *HTTPServer) handleJobByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/jobs/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	id := parts[0]

	if len(parts) == 1 && r.Method == http.MethodGet {
		job, err := s.repo.GetJob(r.Context(), id)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, persistence.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeError(w, status, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
		return
	}

	if len(parts) == 2 && r.Method == http.MethodGet {
		switch parts[1] {
		case "logs":
			s.handleJobLogs(w, r, id)
		case "attempts":
			s.handleJobAttempts(w, r, id)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
		return
	}

	if len(parts) != 2 || r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	switch parts[1] {
	case "cancel":
		job, err := s.repo.CancelJob(r.Context(), id)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, persistence.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeError(w, status, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	case "retry":
		job, err := s.repo.RetryJob(r.Context(), id)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, persistence.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeError(w, status, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// handleJobLogs returns a job's captured log chunks grouped by attempt.
func (s *HTTPServer) handleJobLogs(w http.ResponseWriter, r *http.Request, id string) {
	if _, err := s.repo.GetJob(r.Context(), id); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, persistence.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeError(w, status, err)
		return
	}
	logs, err := s.repo.JobLogs(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if logs == nil {
		logs = []domain.AttemptLogs{}
	}
	writeJSON(w, http.StatusOK, logs)
}

// handleJobAttempts returns a job's per-attempt history.
func (s *HTTPServer) handleJobAttempts(w http.ResponseWriter, r *http.Request, id string) {
	if _, err := s.repo.GetJob(r.Context(), id); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, persistence.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeError(w, status, err)
		return
	}
	attempts, err := s.repo.JobAttempts(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if attempts == nil {
		attempts = []domain.Attempt{}
	}
	writeJSON(w, http.StatusOK, attempts)
}

func (s *HTTPServer) handleWorkers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	workers, err := s.repo.ListWorkers(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, workers)
}

func (s *HTTPServer) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if token == "" || token != s.apiKey {
			writeError(w, http.StatusUnauthorized, errors.New("unauthorized"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
