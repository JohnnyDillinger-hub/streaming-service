package ingestgateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"local-streaming/internal/common"
)

func TestOnPublishStartsBothWorkersAndSetsSymlink(t *testing.T) {
	tmp := t.TempDir()

	var ffStarts atomic.Int64
	var gstStarts atomic.Int64

	ffSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs/start":
			ffStarts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"job_id":"s1","engine":"ffmpeg","status":"running","input_url":"x","output_dir":"y","started_at":"2026-01-01T00:00:00Z"}`))
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ffSrv.Close()

	gstSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs/start":
			gstStarts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"job_id":"s1","engine":"gstreamer","status":"running","input_url":"x","output_dir":"y","started_at":"2026-01-01T00:00:00Z"}`))
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gstSrv.Close()

	svc := New(Config{
		OutputRoot:      tmp,
		RTMPBase:        "rtmp://rtmp:1935",
		App:             "live",
		FFmpegWorkerURL: ffSrv.URL,
		GstWorkerURL:    gstSrv.URL,
		DefaultEngine:   "gstreamer",
	}, nil)

	mux := http.NewServeMux()
	svc.Register(mux)

	req := httptest.NewRequest(http.MethodPost, "/v1/hooks/on_publish?app=live&name=s1", nil)
	rw := httptest.NewRecorder()
	mux.ServeHTTP(rw, req)

	if rw.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d, body=%s", rw.Code, rw.Body.String())
	}
	if ffStarts.Load() != 1 || gstStarts.Load() != 1 {
		t.Fatalf("expected both workers started once; ff=%d gst=%d", ffStarts.Load(), gstStarts.Load())
	}

	// symlink
	active := filepath.Join(tmp, "s1", "active")
	fi, err := os.Lstat(active)
	if err != nil {
		t.Fatalf("active symlink missing: %v", err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("active is not symlink")
	}
	target, err := os.Readlink(active)
	if err != nil {
		t.Fatalf("readlink: %v", err)
	}
	if filepath.Base(filepath.Dir(target)) != "gstreamer" {
		t.Fatalf("expected active to point to gstreamer hls, got %s", target)
	}

	// switch to ffmpeg
	body, _ := json.Marshal(map[string]string{"engine": string(common.EngineFFmpeg)})
	sreq := httptest.NewRequest(http.MethodPost, "/v1/sessions/s1/switch", bytes.NewReader(body))
	srw := httptest.NewRecorder()
	mux.ServeHTTP(srw, sreq)
	if srw.Code != http.StatusOK {
		t.Fatalf("switch expected 200, got %d body=%s", srw.Code, srw.Body.String())
	}
	newTarget, _ := os.Readlink(active)
	if filepath.Base(filepath.Dir(newTarget)) != "ffmpeg" {
		t.Fatalf("expected active to point to ffmpeg hls, got %s", newTarget)
	}
}

func TestOnPublishRejectsMissingName(t *testing.T) {
	svc := New(Config{OutputRoot: t.TempDir()}, nil)
	mux := http.NewServeMux()
	svc.Register(mux)

	req := httptest.NewRequest(http.MethodPost, "/v1/hooks/on_publish?app=live", nil)
	rw := httptest.NewRecorder()
	mux.ServeHTTP(rw, req)

	if rw.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rw.Code)
	}
}
