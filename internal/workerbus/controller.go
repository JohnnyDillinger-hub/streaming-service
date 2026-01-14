package workerbus

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"local-streaming/internal/bus/kafkarest"
	"local-streaming/internal/common"
)

type Runner interface {
	Start(req common.JobStartRequest) (common.JobInfo, error)
	Stop(jobID string) (common.JobInfo, error)
}

type Config struct {
	Engine        common.Engine
	KafkaRestURL  string
	TopicCommands string
	TopicStatus   string
	Group         string
	Instance      string

	DefaultOutRoot string // e.g. /srv/out

	WebRTCRTMPBase string // optional for fallback
	WebRTCApp      string
}

type Controller struct {
	cfg    Config
	log    *log.Logger
	bus    *kafkarest.Client
	runner Runner
}

func New(cfg Config, runner Runner, logger *log.Logger) *Controller {
	if logger == nil {
		logger = log.New(os.Stdout, "[workerbus] ", log.LstdFlags|log.Lmicroseconds)
	}
	if cfg.TopicCommands == "" {
		cfg.TopicCommands = "worker.commands." + string(cfg.Engine)
	}
	if cfg.TopicStatus == "" {
		cfg.TopicStatus = "worker.status"
	}
	if cfg.Group == "" {
		cfg.Group = "workers-" + string(cfg.Engine)
	}
	if cfg.Instance == "" {
		cfg.Instance = fmt.Sprintf("%s-%d", hostname(), time.Now().UnixNano())
	}
	return &Controller{cfg: cfg, runner: runner, log: logger, bus: kafkarest.New(cfg.KafkaRestURL)}
}

func (c *Controller) Run(ctx context.Context) error {
	if strings.TrimSpace(c.cfg.KafkaRestURL) == "" {
		return fmt.Errorf("workerbus: missing KafkaRestURL")
	}
	cons, err := c.bus.CreateConsumer(ctx, kafkarest.ConsumerConfig{
		Group:      c.cfg.Group,
		Instance:   c.cfg.Instance,
		AutoOffset: "latest",
		Format:     "json",
		Topics:     []string{c.cfg.TopicCommands},
	})
	if err != nil {
		return err
	}
	defer func() { _ = cons.Close(context.Background()) }()

	c.log.Printf("kafka consumer ready engine=%s group=%s instance=%s topic=%s", c.cfg.Engine, c.cfg.Group, c.cfg.Instance, c.cfg.TopicCommands)

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		recs, err := cons.Poll(ctx, 0)
		if err != nil {
			// transient network issues
			c.log.Printf("poll error: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if len(recs) == 0 {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		for _, r := range recs {
			var cmd common.WorkerCommand
			if err := json.Unmarshal(r.Value, &cmd); err != nil {
				c.log.Printf("bad command json: %v", err)
				continue
			}
			if cmd.Engine != "" && cmd.Engine != c.cfg.Engine {
				// Shouldn't happen if topic is engine-specific, but keep safe.
				continue
			}
			c.handle(ctx, cmd)
		}
	}
}

func (c *Controller) handle(ctx context.Context, cmd common.WorkerCommand) {
	switch cmd.Type {
	case common.WorkerCommandStart:
		req := common.JobStartRequest{
			JobID:     cmd.JobID,
			InputURL:  cmd.InputURL,
			OutputDir: cmd.OutputDir,
			PreferGPU: true,
			HLS: common.HLSConfig{
				Enabled:      cmd.EnableHLS,
				PlaylistName: "index.m3u8",
				SegmentName:  "seg_%06d.ts",
				SegmentTimeS: 2,
				ListSize:     6,
				DeleteOld:    true,
			},
			Record: common.RecordConfig{
				Enabled: cmd.EnableRecord,
				Path:    fmt.Sprintf("%s/record.mp4", strings.TrimRight(cmd.OutputDir, "/")),
				Mode:    "copy",
			},
			Effects: common.EffectsConfig{OverlayText: fmt.Sprintf("ENGINE=%s", c.cfg.Engine), TextX: 16, TextY: 16, FontSize: 28},
		}
		outs := make([]common.RTMPOutConfig, 0, 2)
		if strings.TrimSpace(cmd.WebRTCRTMPOut) != "" {
			if o, err := common.ParseRTMPPublishURL(cmd.WebRTCRTMPOut); err == nil {
				outs = append(outs, o)
			} else {
				c.log.Printf("invalid webrtc rtmp url: %v", err)
			}
		}
		if strings.TrimSpace(cmd.MediaLiveRTMPOut) != "" {
			if o, err := common.ParseRTMPPublishURL(cmd.MediaLiveRTMPOut); err == nil {
				outs = append(outs, o)
			} else {
				c.log.Printf("invalid medialive rtmp url: %v", err)
			}
		}
		if len(outs) > 0 {
			req.RTMPOuts = outs
		}

		_, err := c.runner.Start(req)
		if err != nil {
			c.publishStatus(ctx, common.WorkerStatus{Type: common.WorkerStatusError, Engine: c.cfg.Engine, JobID: cmd.JobID, StreamID: cmd.JobID, Message: err.Error(), Timestamp: time.Now().UTC()})
			c.log.Printf("start failed job=%s: %v", cmd.JobID, err)
			return
		}
		c.publishStatus(ctx, common.WorkerStatus{Type: common.WorkerStatusStarted, Engine: c.cfg.Engine, JobID: cmd.JobID, StreamID: cmd.JobID, Timestamp: time.Now().UTC()})
		c.log.Printf("started job=%s", cmd.JobID)
	case common.WorkerCommandStop:
		_, err := c.runner.Stop(cmd.JobID)
		if err != nil {
			c.publishStatus(ctx, common.WorkerStatus{Type: common.WorkerStatusError, Engine: c.cfg.Engine, JobID: cmd.JobID, StreamID: cmd.JobID, Message: err.Error(), Timestamp: time.Now().UTC()})
			c.log.Printf("stop failed job=%s: %v", cmd.JobID, err)
			return
		}
		c.publishStatus(ctx, common.WorkerStatus{Type: common.WorkerStatusStopped, Engine: c.cfg.Engine, JobID: cmd.JobID, StreamID: cmd.JobID, Timestamp: time.Now().UTC()})
		c.log.Printf("stopped job=%s", cmd.JobID)
	default:
		// ignore
	}
}

func (c *Controller) publishStatus(ctx context.Context, st common.WorkerStatus) {
	b, _ := json.Marshal(st)
	_ = c.bus.ProduceJSON(ctx, c.cfg.TopicStatus, st.StreamID, b)
}

func hostname() string {
	h, _ := os.Hostname()
	if h == "" {
		return "worker"
	}
	return h
}
