package workerapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"

	"local-streaming/internal/common"
)

type JobRunner interface {
	Start(req common.JobStartRequest) (common.JobInfo, error)
	Stop(jobID string) (common.JobInfo, error)
	Get(jobID string) (common.JobInfo, error)
	List() ([]common.JobInfo, error)
}

type Server struct {
	Runner JobRunner
	Logger *log.Logger
}

func (s *Server) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/v1/jobs/start", s.handleStart)
	mux.HandleFunc("/v1/jobs/", s.handleJob) // /v1/jobs/{id}, /v1/jobs/{id}/stop
	mux.HandleFunc("/v1/jobs", s.handleList)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req common.JobStartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.JobID) == "" || strings.TrimSpace(req.InputURL) == "" || strings.TrimSpace(req.OutputDir) == "" {
		http.Error(w, "job_id, input_url and output_dir are required", http.StatusBadRequest)
		return
	}
	info, err := s.Runner.Start(req)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrAlreadyRunning) {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	writeJSON(w, info, http.StatusCreated)
}

func (s *Server) handleJob(w http.ResponseWriter, r *http.Request) {
	// Expected:
	// GET  /v1/jobs/{id}
	// POST /v1/jobs/{id}/stop
	path := strings.TrimPrefix(r.URL.Path, "/v1/jobs/")
	path = strings.TrimSuffix(path, "/")
	parts := strings.Split(path, "/")
	if len(parts) < 1 || parts[0] == "" {
		http.Error(w, "missing job id", http.StatusBadRequest)
		return
	}
	jobID := parts[0]
	if len(parts) == 1 {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		info, err := s.Runner.Get(jobID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, info, http.StatusOK)
		return
	}
	if len(parts) == 2 && parts[1] == "stop" {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		info, err := s.Runner.Stop(jobID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, info, http.StatusOK)
		return
	}
	http.Error(w, fmt.Sprintf("unknown path %q", r.URL.Path), http.StatusNotFound)
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	items, err := s.Runner.List()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, items, http.StatusOK)
}

func writeJSON(w http.ResponseWriter, v any, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

var ErrAlreadyRunning = errors.New("job already exists")
