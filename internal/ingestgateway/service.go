package ingestgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"local-streaming/internal/bus/kafkarest"
	"local-streaming/internal/common"
	"local-streaming/internal/metrics"
)

type Config struct {
	OutputRoot      string
	RTMPBase        string // e.g. rtmp://rtmp:1935
	App             string // e.g. live
	WebRTCRTMPBase  string // e.g. rtmp://srs:1935 (where workers publish processed stream for WebRTC)
	WebRTCApp       string // e.g. live
	FFmpegWorkerURL string // e.g. http://ffmpeg-worker:8091
	GstWorkerURL    string // e.g. http://gstreamer-worker:8092
	DefaultEngine   string // ffmpeg|gstreamer

	// If KafkaRestURL is set, ingest-gateway publishes stream requests to Kafka
	// (topic KafkaTopicRequests) instead of directly calling workers.
	KafkaRestURL       string
	KafkaTopicRequests string

	// Optional Prometheus metrics registry.
	Metrics *metrics.Registry
}

type Service struct {
	cfg    Config
	log    *log.Logger
	client *http.Client

	bus *kafkarest.Client

	metrics struct {
		hooksTotal        *metrics.CounterVec
		sessionsActive    *metrics.GaugeVec
		switchTotal       *metrics.CounterVec
		kafkaProduceTotal *metrics.CounterVec
	}

	mu       sync.Mutex
	sessions map[string]*Session
}

type Session struct {
	ID         string               `json:"id"`
	StreamName string               `json:"stream_name"`
	App        string               `json:"app"`
	InputURL   string               `json:"input_url"`
	CreatedAt  time.Time            `json:"created_at"`
	Active     common.Engine        `json:"active"`
	Jobs       map[string]EngineJob `json:"jobs"` // engine -> job info
	Meta       map[string]string    `json:"meta,omitempty"`
}

type EngineJob struct {
	Engine  common.Engine   `json:"engine"`
	JobID   string          `json:"job_id"`
	Worker  string          `json:"worker"`
	Status  string          `json:"status"`
	Output  string          `json:"output"`
	Details *common.JobInfo `json:"details,omitempty"`
}

func New(cfg Config, logger *log.Logger) *Service {
	if logger == nil {
		logger = log.New(os.Stdout, "[ingest-gateway] ", log.LstdFlags|log.Lmicroseconds)
	}
	if cfg.OutputRoot == "" {
		cfg.OutputRoot = "./out"
	}
	if cfg.App == "" {
		cfg.App = "live"
	}
	if cfg.WebRTCApp == "" {
		cfg.WebRTCApp = "live"
	}
	if cfg.DefaultEngine == "" {
		cfg.DefaultEngine = "gstreamer"
	}

	svc := &Service{
		cfg:      cfg,
		log:      logger,
		client:   &http.Client{Timeout: 10 * time.Second},
		sessions: make(map[string]*Session),
	}
	if strings.TrimSpace(cfg.KafkaRestURL) != "" {
		svc.bus = kafkarest.New(cfg.KafkaRestURL)
		if strings.TrimSpace(cfg.KafkaTopicRequests) == "" {
			svc.cfg.KafkaTopicRequests = "stream.requests"
		}
	}
	// Metrics (optional)
	if cfg.Metrics != nil {
		svc.metrics.hooksTotal = metrics.NewCounterVec("ingest_hooks_total", "Total RTMP hook calls")
		svc.metrics.sessionsActive = metrics.NewGaugeVec("ingest_sessions_active", "Number of active stream sessions")
		svc.metrics.switchTotal = metrics.NewCounterVec("ingest_switch_total", "Total active engine switches")
		svc.metrics.kafkaProduceTotal = metrics.NewCounterVec("ingest_kafka_produce_total", "Kafka REST produce attempts")
		cfg.Metrics.MustRegister(svc.metrics.hooksTotal)
		cfg.Metrics.MustRegister(svc.metrics.sessionsActive)
		cfg.Metrics.MustRegister(svc.metrics.switchTotal)
		cfg.Metrics.MustRegister(svc.metrics.kafkaProduceTotal)
	}
	return svc
}

func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", s.handleHealth)

	// NGINX-RTMP hooks:
	mux.HandleFunc("/v1/hooks/on_publish", s.handleOnPublish)
	mux.HandleFunc("/v1/hooks/on_publish_done", s.handleOnPublishDone)

	// Control API:
	mux.HandleFunc("/v1/sessions", s.handleSessions)     // GET list
	mux.HandleFunc("/v1/sessions/", s.handleSessionByID) // GET /{id}, POST /{id}/switch
}

func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Service) handleOnPublish(w http.ResponseWriter, r *http.Request) {
	// NGINX-RTMP will call this as:
	//  POST /v1/hooks/on_publish?app=live&name=STREAM_KEY&addr=...&clientid=...
	// It can also send form body, but query is the common case.
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	q := r.URL.Query()
	app := q.Get("app")
	name := q.Get("name")
	if app == "" {
		app = s.cfg.App
	}
	if strings.TrimSpace(name) == "" {
		http.Error(w, "missing name", http.StatusBadRequest)
		return
	}

	// Create session and start both workers.
	sess, err := s.startSession(app, name)
	if err != nil {
		if s.metrics.hooksTotal != nil {
			s.metrics.hooksTotal.Inc(map[string]string{"hook": "on_publish", "result": "error"})
		}
		s.log.Printf("on_publish failed name=%s err=%v", name, err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if s.metrics.hooksTotal != nil {
		s.metrics.hooksTotal.Inc(map[string]string{"hook": "on_publish", "result": "ok"})
	}

	// NGINX-RTMP expects 2xx to accept the publish.
	writeJSON(w, sess, http.StatusOK)
}

func (s *Service) handleOnPublishDone(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	name := q.Get("name")
	app := q.Get("app")
	if app == "" {
		app = s.cfg.App
	}
	if strings.TrimSpace(name) == "" {
		http.Error(w, "missing name", http.StatusBadRequest)
		return
	}

	if err := s.stopSession(name); err != nil {
		s.log.Printf("on_publish_done failed name=%s err=%v", name, err)
		// Still return 200 to not confuse nginx.
		if s.metrics.hooksTotal != nil {
			s.metrics.hooksTotal.Inc(map[string]string{"hook": "on_publish_done", "result": "error"})
		}
	} else if s.metrics.hooksTotal != nil {
		s.metrics.hooksTotal.Inc(map[string]string{"hook": "on_publish_done", "result": "ok"})
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Service) handleSessions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	s.mu.Lock()
	items := make([]*Session, 0, len(s.sessions))
	for _, v := range s.sessions {
		copy := *v
		items = append(items, &copy)
	}
	s.mu.Unlock()
	sort.Slice(items, func(i, j int) bool { return items[i].CreatedAt.Before(items[j].CreatedAt) })
	writeJSON(w, items, http.StatusOK)
}

func (s *Service) handleSessionByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/sessions/")
	path = strings.TrimSuffix(path, "/")
	parts := strings.Split(path, "/")
	if len(parts) < 1 || parts[0] == "" {
		http.Error(w, "missing session id", http.StatusBadRequest)
		return
	}
	sid := parts[0]

	if len(parts) == 1 {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.mu.Lock()
		sess, ok := s.sessions[sid]
		s.mu.Unlock()
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		writeJSON(w, sess, http.StatusOK)
		return
	}

	if len(parts) == 2 && parts[1] == "switch" {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			Engine string `json:"engine"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		e := common.Engine(strings.ToLower(strings.TrimSpace(body.Engine)))
		if e != common.EngineFFmpeg && e != common.EngineGStreamer {
			http.Error(w, "engine must be ffmpeg or gstreamer", http.StatusBadRequest)
			return
		}
		sess, err := s.switchActive(sid, e)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, sess, http.StatusOK)
		return
	}

	http.Error(w, "not found", http.StatusNotFound)
}

func (s *Service) startSession(app, name string) (*Session, error) {
	inputURL := fmt.Sprintf("%s/%s/%s", strings.TrimSuffix(s.cfg.RTMPBase, "/"), app, name)

	outRoot := filepath.Join(s.cfg.OutputRoot, name)
	if err := os.MkdirAll(outRoot, 0o755); err != nil {
		return nil, err
	}

	defaultEngine := common.Engine(strings.ToLower(strings.TrimSpace(s.cfg.DefaultEngine)))
	if defaultEngine != common.EngineFFmpeg && defaultEngine != common.EngineGStreamer {
		defaultEngine = common.EngineGStreamer
	}

	ffOut := filepath.Join(outRoot, "ffmpeg")
	gstOut := filepath.Join(outRoot, "gstreamer")

	sess := &Session{
		ID:         name,
		StreamName: name,
		App:        app,
		InputURL:   inputURL,
		CreatedAt:  time.Now().UTC(),
		Active:     defaultEngine,
		Jobs:       map[string]EngineJob{},
		Meta: map[string]string{
			"out_root": outRoot,
		},
	}

	// WebRTC metadata (SRS). Workers will typically publish to these stream names.
	if strings.TrimSpace(s.cfg.WebRTCRTMPBase) != "" {
		sess.Meta["webrtc_rtmp_base"] = strings.TrimRight(s.cfg.WebRTCRTMPBase, "/")
		sess.Meta["webrtc_app"] = s.cfg.WebRTCApp
		sess.Meta["webrtc_stream_ffmpeg"] = fmt.Sprintf("%s_%s", name, string(common.EngineFFmpeg))
		sess.Meta["webrtc_stream_gstreamer"] = fmt.Sprintf("%s_%s", name, string(common.EngineGStreamer))
	}

	// If Kafka is configured, publish a stream request and return quickly.
	if s.bus != nil {
		req := common.StreamRequest{
			Type:          common.StreamRequestStart,
			StreamID:      name,
			App:           app,
			InputURL:      inputURL,
			DesiredEngine: defaultEngine,
			Timestamp:     time.Now().UTC(),
		}
		payload, _ := json.Marshal(req)
		err := s.bus.ProduceJSON(context.Background(), s.cfg.KafkaTopicRequests, name, payload)
		if s.metrics.kafkaProduceTotal != nil {
			lbl := map[string]string{"topic": s.cfg.KafkaTopicRequests, "result": "ok"}
			if err != nil {
				lbl["result"] = "error"
			}
			s.metrics.kafkaProduceTotal.Inc(lbl)
		}
		if err != nil {
			return nil, fmt.Errorf("publish kafka stream request: %w", err)
		}

		// Record job placeholders.
		sess.Jobs[string(common.EngineFFmpeg)] = EngineJob{Engine: common.EngineFFmpeg, JobID: name, Worker: "kafka", Status: "requested", Output: ffOut}
		sess.Jobs[string(common.EngineGStreamer)] = EngineJob{Engine: common.EngineGStreamer, JobID: name, Worker: "kafka", Status: "requested", Output: gstOut}

		// Symlink to expected HLS dir for local debugging.
		if err := s.setActiveSymlink(outRoot, defaultEngine); err != nil {
			s.log.Printf("warning: setActiveSymlink failed: %v", err)
		}
		s.mu.Lock()
		s.sessions[name] = sess
		if s.metrics.sessionsActive != nil {
			s.metrics.sessionsActive.Set(nil, int64(len(s.sessions)))
		}
		s.mu.Unlock()
		return sess, nil
	}

	// Legacy mode: direct HTTP calls to workers.
	// Start both workers (variant B).
	ffReq := defaultJobStart(name, inputURL, ffOut, common.EngineFFmpeg)
	gstReq := defaultJobStart(name, inputURL, gstOut, common.EngineGStreamer)

	// Optional publish of processed stream to a local RTMP server (typically SRS) for WebRTC playback.
	if strings.TrimSpace(s.cfg.WebRTCRTMPBase) != "" {
		ffReq.RTMPOut = common.RTMPOutConfig{
			Enabled: true,
			BaseURL: s.cfg.WebRTCRTMPBase,
			App:     s.cfg.WebRTCApp,
			Stream:  fmt.Sprintf("%s_%s", name, string(common.EngineFFmpeg)),
		}
		gstReq.RTMPOut = common.RTMPOutConfig{
			Enabled: true,
			BaseURL: s.cfg.WebRTCRTMPBase,
			App:     s.cfg.WebRTCApp,
			Stream:  fmt.Sprintf("%s_%s", name, string(common.EngineGStreamer)),
		}
	}

	ffRes, ffErr := s.callStart(s.cfg.FFmpegWorkerURL, ffReq)
	gstRes, gstErr := s.callStart(s.cfg.GstWorkerURL, gstReq)

	if ffReq.RTMPOut.Enabled {
		sess.Meta["webrtc_publish_ffmpeg"] = ffReq.RTMPOut.PublishURL()
		sess.Meta["webrtc_publish_gstreamer"] = gstReq.RTMPOut.PublishURL()
		// Clients can build a playback URL depending on the chosen server implementation.
		// For example, with SRS: webrtc://<host>/<app>/<stream> or WHEP endpoint /rtc/v1/whep.
	}

	if ffErr != nil {
		sess.Jobs[string(common.EngineFFmpeg)] = EngineJob{Engine: common.EngineFFmpeg, JobID: name, Worker: s.cfg.FFmpegWorkerURL, Status: "start_failed", Output: ffOut, Details: &ffRes}
	} else {
		sess.Jobs[string(common.EngineFFmpeg)] = EngineJob{Engine: common.EngineFFmpeg, JobID: name, Worker: s.cfg.FFmpegWorkerURL, Status: "running", Output: ffOut, Details: &ffRes}
	}
	if gstErr != nil {
		sess.Jobs[string(common.EngineGStreamer)] = EngineJob{Engine: common.EngineGStreamer, JobID: name, Worker: s.cfg.GstWorkerURL, Status: "start_failed", Output: gstOut, Details: &gstRes}
	} else {
		sess.Jobs[string(common.EngineGStreamer)] = EngineJob{Engine: common.EngineGStreamer, JobID: name, Worker: s.cfg.GstWorkerURL, Status: "running", Output: gstOut, Details: &gstRes}
	}

	// If both failed — reject.
	if ffErr != nil && gstErr != nil {
		return nil, fmt.Errorf("both workers failed: ffmpeg=%v; gstreamer=%v", ffErr, gstErr)
	}

	// Create/point active symlink to chosen engine HLS directory.
	if err := s.setActiveSymlink(outRoot, defaultEngine); err != nil {
		s.log.Printf("warning: setActiveSymlink failed: %v", err)
	}

	s.mu.Lock()
	s.sessions[name] = sess
	if s.metrics.sessionsActive != nil {
		s.metrics.sessionsActive.Set(nil, int64(len(s.sessions)))
	}
	s.mu.Unlock()

	return sess, nil
}

func defaultJobStart(jobID, inputURL, outDir string, engine common.Engine) common.JobStartRequest {
	recPath := filepath.Join(outDir, "record.mp4")
	return common.JobStartRequest{
		JobID:     jobID,
		InputURL:  inputURL,
		OutputDir: outDir,
		PreferGPU: true,
		HLS: common.HLSConfig{
			Enabled:      true,
			PlaylistName: "index.m3u8",
			SegmentName:  "seg_%06d.ts",
			SegmentTimeS: 2,
			ListSize:     6,
			DeleteOld:    true,
		},
		Record: common.RecordConfig{
			Enabled: true,
			Path:    recPath,
			Mode:    "copy",
		},
		Effects: common.EffectsConfig{
			OverlayText: fmt.Sprintf("ENGINE=%s", engine),
			TextX:       16,
			TextY:       16,
			FontSize:    28,
		},
	}
}

func (s *Service) stopSession(id string) error {
	s.mu.Lock()
	sess, ok := s.sessions[id]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("session %q not found", id)
	}
	// Kafka mode: publish stop request.
	if s.bus != nil {
		req := common.StreamRequest{
			Type:      common.StreamRequestStop,
			StreamID:  id,
			App:       sess.App,
			InputURL:  sess.InputURL,
			Timestamp: time.Now().UTC(),
		}
		payload, _ := json.Marshal(req)
		err := s.bus.ProduceJSON(context.Background(), s.cfg.KafkaTopicRequests, id, payload)
		if s.metrics.kafkaProduceTotal != nil {
			lbl := map[string]string{"topic": s.cfg.KafkaTopicRequests, "result": "ok"}
			if err != nil {
				lbl["result"] = "error"
			}
			s.metrics.kafkaProduceTotal.Inc(lbl)
		}
		if err != nil {
			return fmt.Errorf("publish kafka stream stop: %w", err)
		}
		// Remove from local map.
		s.mu.Lock()
		delete(s.sessions, id)
		if s.metrics.sessionsActive != nil {
			s.metrics.sessionsActive.Set(nil, int64(len(s.sessions)))
		}
		s.mu.Unlock()
		return nil
	}

	// Legacy mode: direct HTTP stop (best effort).
	_ = s.callStop(s.cfg.FFmpegWorkerURL, id)
	_ = s.callStop(s.cfg.GstWorkerURL, id)
	s.mu.Lock()
	delete(s.sessions, id)
	if s.metrics.sessionsActive != nil {
		s.metrics.sessionsActive.Set(nil, int64(len(s.sessions)))
	}
	s.mu.Unlock()
	return nil
}

func (s *Service) switchActive(id string, engine common.Engine) (*Session, error) {
	s.mu.Lock()
	sess, ok := s.sessions[id]
	s.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("session %q not found", id)
	}

	outRoot := filepath.Join(s.cfg.OutputRoot, id)
	if err := s.setActiveSymlink(outRoot, engine); err != nil {
		return nil, err
	}

	s.mu.Lock()
	sess.Active = engine
	s.mu.Unlock()

	if s.metrics.switchTotal != nil {
		s.metrics.switchTotal.Inc(map[string]string{"to": string(engine)})
	}

	// Publish switch request to orchestrator (AWS MediaLive input switching, etc).
	if s.bus != nil {
		req := common.StreamRequest{
			Type:          common.StreamRequestSwitch,
			StreamID:      id,
			App:           sess.App,
			InputURL:      sess.InputURL,
			DesiredEngine: engine,
			Timestamp:     time.Now().UTC(),
		}
		payload, _ := json.Marshal(req)
		err := s.bus.ProduceJSON(context.Background(), s.cfg.KafkaTopicRequests, id, payload)
		if s.metrics.kafkaProduceTotal != nil {
			lbl := map[string]string{"topic": s.cfg.KafkaTopicRequests, "result": "ok"}
			if err != nil {
				lbl["result"] = "error"
			}
			s.metrics.kafkaProduceTotal.Inc(lbl)
		}
		if err != nil {
			// Do not fail the switch; local symlink has already been updated.
			s.log.Printf("warning: publish kafka switch failed: %v", err)
		}
	}
	return sess, nil
}

func (s *Service) setActiveSymlink(outRoot string, engine common.Engine) error {
	active := filepath.Join(outRoot, "active")
	target := filepath.Join(outRoot, string(engine), "hls")

	if engine == common.EngineFFmpeg {
		target = filepath.Join(outRoot, "ffmpeg", "hls")
	}
	if engine == common.EngineGStreamer {
		target = filepath.Join(outRoot, "gstreamer", "hls")
	}

	if err := os.MkdirAll(target, 0o755); err != nil {
		return err
	}

	// Remove old symlink/file if exists.
	_ = os.Remove(active)
	return os.Symlink(target, active)
}

func (s *Service) callStart(baseURL string, req common.JobStartRequest) (common.JobInfo, error) {
	u, err := url.JoinPath(baseURL, "/v1/jobs/start")
	if err != nil {
		return common.JobInfo{}, err
	}
	payload, _ := json.Marshal(req)
	hreq, _ := http.NewRequest(http.MethodPost, u, bytes.NewReader(payload))
	hreq.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(hreq)
	if err != nil {
		return common.JobInfo{}, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return common.JobInfo{}, fmt.Errorf("worker %s start failed: status=%d body=%s", baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var info common.JobInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return common.JobInfo{}, err
	}
	return info, nil
}

func (s *Service) callStop(baseURL, jobID string) error {
	u, err := url.JoinPath(baseURL, "/v1/jobs/", jobID, "stop")
	if err != nil {
		return err
	}
	hreq, _ := http.NewRequest(http.MethodPost, u, nil)
	resp, err := s.client.Do(hreq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return errors.New(strings.TrimSpace(string(b)))
	}
	return nil
}

func writeJSON(w http.ResponseWriter, v any, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
