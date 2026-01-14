package common

import (
	"fmt"
	"net/url"
	"strings"
	"time"
)

type Engine string

const (
	EngineFFmpeg    Engine = "ffmpeg"
	EngineGStreamer Engine = "gstreamer"
)

type JobStartRequest struct {
	JobID      string            `json:"job_id"`
	InputURL   string            `json:"input_url"`
	OutputDir  string            `json:"output_dir"`
	HLS        HLSConfig         `json:"hls"`
	Record     RecordConfig      `json:"record"`
	RTMPOut    RTMPOutConfig     `json:"rtmp_out"`
	RTMPOuts   []RTMPOutConfig   `json:"rtmp_outs,omitempty"` // optional multiple RTMP outputs
	Effects    EffectsConfig     `json:"effects"`
	Env        map[string]string `json:"env,omitempty"` // optional extra env for subprocess
	Labels     map[string]string `json:"labels,omitempty"`
	PreferGPU  bool              `json:"prefer_gpu"`
	VideoCodec string            `json:"video_codec,omitempty"` // optional override, e.g. h264_nvenc, libx264
	AudioCodec string            `json:"audio_codec,omitempty"` // optional override
}

type HLSConfig struct {
	Enabled      bool   `json:"enabled"`
	PlaylistName string `json:"playlist_name"`  // index.m3u8
	SegmentName  string `json:"segment_name"`   // seg_%06d.ts
	SegmentTimeS int    `json:"segment_time_s"` // 1-6 typical
	ListSize     int    `json:"list_size"`      // how many segments keep in live playlist
	DeleteOld    bool   `json:"delete_old"`
	BaseURL      string `json:"base_url,omitempty"` // optional EXT-X-BASE-URL
}

type RecordConfig struct {
	Enabled bool   `json:"enabled"`
	Path    string `json:"path"` // output mp4 path (within OutputDir ideally)
	Mode    string `json:"mode"` // "copy" (raw) or "encoded" (processed) - workers may support subset
}

// RTMPOutConfig enables publishing a processed stream to an RTMP server.
// Typical use: publish to an SRS instance that converts RTMP->WebRTC for players.
type RTMPOutConfig struct {
	Enabled bool   `json:"enabled"`
	BaseURL string `json:"base_url,omitempty"` // e.g. rtmp://srs:1935
	App     string `json:"app,omitempty"`      // e.g. live
	Stream  string `json:"stream,omitempty"`   // e.g. game1_ffmpeg
}

func (c RTMPOutConfig) PublishURL() string {
	if !c.Enabled {
		return ""
	}
	base := strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	app := strings.Trim(strings.TrimSpace(c.App), "/")
	stream := strings.TrimSpace(c.Stream)
	if base == "" || app == "" || stream == "" {
		return ""
	}
	return base + "/" + app + "/" + stream
}

// ParseRTMPPublishURL parses a full RTMP publish URL into RTMPOutConfig.
// Expected form: rtmp://host:1935/<app>/<stream>
func ParseRTMPPublishURL(publishURL string) (RTMPOutConfig, error) {
	u, err := url.Parse(strings.TrimSpace(publishURL))
	if err != nil {
		return RTMPOutConfig{}, err
	}
	if u.Scheme == "" || u.Host == "" {
		return RTMPOutConfig{}, fmt.Errorf("invalid rtmp url: %q", publishURL)
	}
	path := strings.Trim(u.Path, "/")
	parts := strings.Split(path, "/")
	if len(parts) < 2 {
		return RTMPOutConfig{}, fmt.Errorf("rtmp url must include /app/stream: %q", publishURL)
	}
	app := parts[0]
	stream := strings.Join(parts[1:], "/")
	base := u.Scheme + "://" + u.Host
	return RTMPOutConfig{Enabled: true, BaseURL: base, App: app, Stream: stream}, nil
}

type EffectsConfig struct {
	OverlayText string `json:"overlay_text,omitempty"`
	TextX       int    `json:"text_x,omitempty"`
	TextY       int    `json:"text_y,omitempty"`
	FontSize    int    `json:"font_size,omitempty"`
}

type JobStatus string

const (
	JobStatusStarting JobStatus = "starting"
	JobStatusRunning  JobStatus = "running"
	JobStatusStopped  JobStatus = "stopped"
	JobStatusFailed   JobStatus = "failed"
)

type JobInfo struct {
	JobID     string            `json:"job_id"`
	Engine    Engine            `json:"engine"`
	Status    JobStatus         `json:"status"`
	InputURL  string            `json:"input_url"`
	OutputDir string            `json:"output_dir"`
	StartedAt time.Time         `json:"started_at"`
	StoppedAt *time.Time        `json:"stopped_at,omitempty"`
	ExitCode  *int              `json:"exit_code,omitempty"`
	Error     string            `json:"error,omitempty"`
	Meta      map[string]string `json:"meta,omitempty"`
}
