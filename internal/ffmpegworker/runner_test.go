package ffmpegworker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"local-streaming/internal/common"
	"local-streaming/internal/workerapi"
)

func TestFFmpegWorkerStartStopNoSubprocess(t *testing.T) {
	runner := New(nil)
	mux := http.NewServeMux()
	(&workerapi.Server{Runner: runner}).Register(mux)

	srv := httptest.NewServer(mux)
	defer srv.Close()

	req := common.JobStartRequest{
		JobID:     "job1",
		InputURL:  "rtmp://example/live/x",
		OutputDir: t.TempDir(),
		HLS:       common.HLSConfig{Enabled: false},
		Record:    common.RecordConfig{Enabled: false},
		Effects:   common.EffectsConfig{OverlayText: "HELLO", FontSize: 24},
	}

	body, _ := json.Marshal(req)
	resp, err := http.Post(srv.URL+"/v1/jobs/start", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}

	// GET
	resp2, err := http.Get(srv.URL + "/v1/jobs/job1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp2.StatusCode)
	}

	// STOP
	resp3, err := http.Post(srv.URL+"/v1/jobs/job1/stop", "application/json", nil)
	if err != nil {
		t.Fatalf("stop: %v", err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp3.StatusCode)
	}
}

func TestBuildVideoFilterEscapes(t *testing.T) {
	vf := buildVideoFilter(common.EffectsConfig{OverlayText: "A:B 'C'", TextX: 1, TextY: 2, FontSize: 10})
	if vf == "" {
		t.Fatalf("expected non-empty filter")
	}
	// ensure it includes escaped colon and quotes
	if !(contains(vf, "A\\:B") && contains(vf, "\\'C\\'")) {
		t.Fatalf("unexpected vf: %s", vf)
	}
}

func contains(s, sub string) bool { return bytes.Contains([]byte(s), []byte(sub)) }
