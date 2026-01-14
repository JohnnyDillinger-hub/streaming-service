package common

import "time"

// StreamRequest is produced by ingest-gateway (from RTMP server hooks) and consumed by orchestrator.
// Orchestrator then produces WorkerCommand(s) for processing workers.

type StreamRequestType string

const (
	StreamRequestStart  StreamRequestType = "stream.start"
	StreamRequestStop   StreamRequestType = "stream.stop"
	StreamRequestSwitch StreamRequestType = "stream.switch"
)

type StreamRequest struct {
	Type          StreamRequestType `json:"type"`
	StreamID      string            `json:"stream_id"`
	App           string            `json:"app,omitempty"`
	InputURL      string            `json:"input_url,omitempty"`
	DesiredEngine Engine            `json:"desired_engine,omitempty"`
	Timestamp     time.Time         `json:"ts"`
}

type WorkerCommandType string

const (
	WorkerCommandStart WorkerCommandType = "worker.start"
	WorkerCommandStop  WorkerCommandType = "worker.stop"
)

type WorkerCommand struct {
	Type      WorkerCommandType `json:"type"`
	Engine    Engine            `json:"engine"`
	JobID     string            `json:"job_id"`
	InputURL  string            `json:"input_url,omitempty"`
	OutputDir string            `json:"output_dir,omitempty"`

	// Optional outputs.
	WebRTCRTMPOut    string `json:"webrtc_rtmp_out,omitempty"`
	MediaLiveRTMPOut string `json:"medialive_rtmp_out,omitempty"`

	// Feature flags.
	EnableHLS    bool `json:"enable_hls"`
	EnableRecord bool `json:"enable_record"`

	Timestamp time.Time `json:"ts"`
}

type WorkerStatusType string

const (
	WorkerStatusStarted WorkerStatusType = "worker.started"
	WorkerStatusStopped WorkerStatusType = "worker.stopped"
	WorkerStatusError   WorkerStatusType = "worker.error"
)

type WorkerStatus struct {
	Type      WorkerStatusType `json:"type"`
	Engine    Engine           `json:"engine"`
	JobID     string           `json:"job_id"`
	StreamID  string           `json:"stream_id"`
	Message   string           `json:"message,omitempty"`
	Timestamp time.Time        `json:"ts"`
}
