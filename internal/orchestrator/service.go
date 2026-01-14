package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"local-streaming/internal/bus/kafkarest"
	"local-streaming/internal/common"
	"local-streaming/internal/metrics"
)

type Config struct {
	KafkaRestURL      string
	TopicRequests     string
	TopicCmdFFmpeg    string
	TopicCmdGstreamer string
	TopicStatus       string

	OutputRoot string

	WebRTCRTMPBase string
	WebRTCApp      string

	MediaLiveRTMPTemplateFFmpeg    string
	MediaLiveRTMPTemplateGstreamer string

	AWSEnabled                        bool
	MediaLiveChannelID                string
	MediaLiveInputAttachmentFFmpeg    string
	MediaLiveInputAttachmentGstreamer string

	Metrics *metrics.Registry
}

type Service struct {
	cfg Config
	log *log.Logger
	bus *kafkarest.Client

	metrics struct {
		requestsTotal  *metrics.CounterVec
		commandsTotal  *metrics.CounterVec
		awsSwitchTotal *metrics.CounterVec
		awsErrorsTotal *metrics.CounterVec
	}
}

func New(cfg Config, logger *log.Logger) *Service {
	if logger == nil {
		logger = log.New(os.Stdout, "[orchestrator] ", log.LstdFlags|log.Lmicroseconds)
	}
	if cfg.TopicRequests == "" {
		cfg.TopicRequests = "stream.requests"
	}
	if cfg.TopicCmdFFmpeg == "" {
		cfg.TopicCmdFFmpeg = "worker.commands.ffmpeg"
	}
	if cfg.TopicCmdGstreamer == "" {
		cfg.TopicCmdGstreamer = "worker.commands.gstreamer"
	}
	if cfg.TopicStatus == "" {
		cfg.TopicStatus = "worker.status"
	}
	if cfg.OutputRoot == "" {
		cfg.OutputRoot = "./out"
	}
	if cfg.WebRTCApp == "" {
		cfg.WebRTCApp = "live"
	}
	s := &Service{cfg: cfg, log: logger}
	if strings.TrimSpace(cfg.KafkaRestURL) != "" {
		s.bus = kafkarest.New(cfg.KafkaRestURL)
	}

	if cfg.Metrics != nil {
		s.metrics.requestsTotal = metrics.NewCounterVec("orchestrator_stream_requests_total", "Total stream requests consumed")
		s.metrics.commandsTotal = metrics.NewCounterVec("orchestrator_worker_commands_total", "Total worker commands produced")
		s.metrics.awsSwitchTotal = metrics.NewCounterVec("orchestrator_medialive_switch_total", "Total MediaLive input switches")
		s.metrics.awsErrorsTotal = metrics.NewCounterVec("orchestrator_aws_errors_total", "Total AWS CLI errors")
		cfg.Metrics.MustRegister(s.metrics.requestsTotal)
		cfg.Metrics.MustRegister(s.metrics.commandsTotal)
		cfg.Metrics.MustRegister(s.metrics.awsSwitchTotal)
		cfg.Metrics.MustRegister(s.metrics.awsErrorsTotal)
	}

	return s
}

func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// Manual control endpoints (optional):
	mux.HandleFunc("/v1/switch", s.handleSwitch)
}

func (s *Service) handleSwitch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		StreamID string        `json:"stream_id"`
		Engine   common.Engine `json:"engine"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if body.StreamID == "" || (body.Engine != common.EngineFFmpeg && body.Engine != common.EngineGStreamer) {
		http.Error(w, "stream_id and engine(ffmpeg|gstreamer) are required", http.StatusBadRequest)
		return
	}
	if err := s.switchMediaLiveInput(r.Context(), body.StreamID, body.Engine); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// Run starts the Kafka consume loop (blocking).
func (s *Service) Run() error {
	if s.bus == nil {
		return errors.New("orchestrator: KafkaRestURL is required")
	}
	ctx := context.Background()
	cons, err := s.bus.CreateConsumer(ctx, kafkarest.ConsumerConfig{
		Group:      "orchestrator",
		Instance:   fmt.Sprintf("orchestrator-%d", time.Now().UnixNano()),
		AutoOffset: "latest",
		Format:     "json",
		Topics:     []string{s.cfg.TopicRequests},
	})
	if err != nil {
		return err
	}
	defer func() { _ = cons.Close(context.Background()) }()

	s.log.Printf("kafka consumer ready group=orchestrator topic=%s", s.cfg.TopicRequests)
	for {
		recs, err := cons.Poll(ctx, 0)
		if err != nil {
			s.log.Printf("poll error: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if len(recs) == 0 {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		for _, r := range recs {
			var req common.StreamRequest
			if err := json.Unmarshal(r.Value, &req); err != nil {
				s.log.Printf("bad stream request json: %v", err)
				continue
			}
			s.handleRequest(ctx, req)
		}
	}
}

func (s *Service) handleRequest(ctx context.Context, req common.StreamRequest) {
	if s.metrics.requestsTotal != nil {
		s.metrics.requestsTotal.Inc(map[string]string{"type": string(req.Type)})
	}
	switch req.Type {
	case common.StreamRequestStart:
		s.onStart(ctx, req)
	case common.StreamRequestStop:
		s.onStop(ctx, req)
	case common.StreamRequestSwitch:
		if err := s.switchMediaLiveInput(ctx, req.StreamID, req.DesiredEngine); err != nil {
			s.log.Printf("switch failed stream=%s engine=%s err=%v", req.StreamID, req.DesiredEngine, err)
		}
	default:
		// ignore
	}
}

func (s *Service) onStart(ctx context.Context, req common.StreamRequest) {
	// Build & publish worker commands for both engines.
	s.publishStart(ctx, req.StreamID, req.InputURL, common.EngineFFmpeg)
	s.publishStart(ctx, req.StreamID, req.InputURL, common.EngineGStreamer)
}

func (s *Service) onStop(ctx context.Context, req common.StreamRequest) {
	s.publishStop(ctx, req.StreamID, common.EngineFFmpeg)
	s.publishStop(ctx, req.StreamID, common.EngineGStreamer)
}

func (s *Service) publishStart(ctx context.Context, streamID, inputURL string, engine common.Engine) {
	outDir := filepath.Join(s.cfg.OutputRoot, streamID, string(engine))
	cmd := common.WorkerCommand{
		Type:         common.WorkerCommandStart,
		Engine:       engine,
		JobID:        streamID,
		InputURL:     inputURL,
		OutputDir:    outDir,
		EnableHLS:    true,
		EnableRecord: true,
		Timestamp:    time.Now().UTC(),
	}
	// RTMP out #1: WebRTC gateway (SRS)
	if strings.TrimSpace(s.cfg.WebRTCRTMPBase) != "" {
		cmd.WebRTCRTMPOut = strings.TrimRight(s.cfg.WebRTCRTMPBase, "/") + "/" + strings.Trim(s.cfg.WebRTCApp, "/") + "/" + streamID + "_" + string(engine)
	}
	// RTMP out #2: AWS MediaLive contribution (optional template)
	if engine == common.EngineFFmpeg {
		cmd.MediaLiveRTMPOut = renderTemplate(s.cfg.MediaLiveRTMPTemplateFFmpeg, streamID, engine)
	} else {
		cmd.MediaLiveRTMPOut = renderTemplate(s.cfg.MediaLiveRTMPTemplateGstreamer, streamID, engine)
	}

	b, _ := json.Marshal(cmd)
	topic := s.cfg.TopicCmdFFmpeg
	if engine == common.EngineGStreamer {
		topic = s.cfg.TopicCmdGstreamer
	}
	if err := s.bus.ProduceJSON(ctx, topic, streamID, b); err != nil {
		s.log.Printf("produce start command failed topic=%s stream=%s engine=%s err=%v", topic, streamID, engine, err)
		return
	}
	if s.metrics.commandsTotal != nil {
		s.metrics.commandsTotal.Inc(map[string]string{"type": "start", "engine": string(engine)})
	}
}

func (s *Service) publishStop(ctx context.Context, streamID string, engine common.Engine) {
	cmd := common.WorkerCommand{Type: common.WorkerCommandStop, Engine: engine, JobID: streamID, Timestamp: time.Now().UTC()}
	b, _ := json.Marshal(cmd)
	topic := s.cfg.TopicCmdFFmpeg
	if engine == common.EngineGStreamer {
		topic = s.cfg.TopicCmdGstreamer
	}
	if err := s.bus.ProduceJSON(ctx, topic, streamID, b); err != nil {
		s.log.Printf("produce stop command failed topic=%s stream=%s engine=%s err=%v", topic, streamID, engine, err)
		return
	}
	if s.metrics.commandsTotal != nil {
		s.metrics.commandsTotal.Inc(map[string]string{"type": "stop", "engine": string(engine)})
	}
}

func renderTemplate(tpl, streamID string, engine common.Engine) string {
	tpl = strings.TrimSpace(tpl)
	if tpl == "" {
		return ""
	}
	out := strings.ReplaceAll(tpl, "{stream}", streamID)
	out = strings.ReplaceAll(out, "{engine}", string(engine))
	return out
}

func (s *Service) switchMediaLiveInput(ctx context.Context, streamID string, engine common.Engine) error {
	if !s.cfg.AWSEnabled {
		// In local mode we just log the intent.
		s.log.Printf("switch requested (AWS disabled) stream=%s engine=%s", streamID, engine)
		return nil
	}
	if strings.TrimSpace(s.cfg.MediaLiveChannelID) == "" {
		return errors.New("missing medialive-channel-id")
	}
	attach := ""
	if engine == common.EngineFFmpeg {
		attach = s.cfg.MediaLiveInputAttachmentFFmpeg
	} else if engine == common.EngineGStreamer {
		attach = s.cfg.MediaLiveInputAttachmentGstreamer
	}
	if strings.TrimSpace(attach) == "" {
		return errors.New("missing input attachment name for engine")
	}

	// Build a minimal BatchUpdateSchedule payload with an immediate InputSwitch.
	actionName := fmt.Sprintf("switch_%s_%s", streamID, time.Now().UTC().Format("20060102T150405Z"))
	payload := map[string]any{
		"Creates": map[string]any{
			"ScheduleActions": []any{
				map[string]any{
					"ActionName": actionName,
					"ScheduleActionStartSettings": map[string]any{
						"ImmediateModeScheduleActionStartSettings": map[string]any{},
					},
					"ScheduleActionSettings": map[string]any{
						"InputSwitchSettings": map[string]any{
							"InputAttachmentNameReference": attach,
						},
					},
				},
			},
		},
	}
	b, _ := json.Marshal(payload)
	tmpDir := os.TempDir()
	f := filepath.Join(tmpDir, "medialive_switch_"+actionName+".json")
	if err := os.WriteFile(f, b, 0o600); err != nil {
		return err
	}
	defer os.Remove(f)

	// Call AWS CLI. Requires AWS_REGION / credentials in env.
	cmd := exec.CommandContext(ctx, "aws", "medialive", "batch-update-schedule", "--channel-id", s.cfg.MediaLiveChannelID, "--cli-input-json", "file://"+f)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if s.metrics.awsErrorsTotal != nil {
			s.metrics.awsErrorsTotal.Inc(map[string]string{"op": "batch-update-schedule"})
		}
		return fmt.Errorf("aws medialive batch-update-schedule failed: %w; out=%s", err, strings.TrimSpace(string(out)))
	}
	if s.metrics.awsSwitchTotal != nil {
		s.metrics.awsSwitchTotal.Inc(map[string]string{"engine": string(engine)})
	}
	s.log.Printf("medialive switched stream=%s engine=%s attach=%s", streamID, engine, attach)
	return nil
}

// helper for best-effort debug read.
func readBody(resp *http.Response) string {
	if resp == nil || resp.Body == nil {
		return ""
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return strings.TrimSpace(string(b))
}
