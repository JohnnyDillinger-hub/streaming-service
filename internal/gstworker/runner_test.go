package gstworker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"local-streaming/internal/common"
	"local-streaming/internal/workerapi"
)

func TestGStreamerWorkerStartStopNoSubprocess(t *testing.T) {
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

	resp2, err := http.Get(srv.URL + "/v1/jobs/job1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp2.StatusCode)
	}

	resp3, err := http.Post(srv.URL+"/v1/jobs/job1/stop", "application/json", nil)
	if err != nil {
		t.Fatalf("stop: %v", err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp3.StatusCode)
	}
}

func TestBuildPipelinesContainKeyElements(t *testing.T) {
	hls := buildHlsPipeline("rtmp://x/live/s", "/tmp/index.m3u8", "/tmp/seg_%06d.ts", 2, 6, common.EffectsConfig{OverlayText: "T"}, false)
	if !bytes.Contains([]byte(hls), []byte("hlssink2")) {
		t.Fatalf("expected hlssink2 in pipeline: %s", hls)
	}
	rec := buildMp4RemuxPipeline("rtmp://x/live/s", "/tmp/rec.mp4")
	if !bytes.Contains([]byte(rec), []byte("mp4mux")) {
		t.Fatalf("expected mp4mux in pipeline: %s", rec)
	}
}
