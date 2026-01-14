package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"local-streaming/internal/ingestgateway"
	"local-streaming/internal/metrics"
)

func main() {
	var (
		addr           = flag.String("addr", ":8080", "HTTP listen address")
		outRoot        = flag.String("out", "./out", "Output root directory (shared with workers & HLS server)")
		rtmpBase       = flag.String("rtmp-base", "rtmp://rtmp:1935", "RTMP base URL visible from workers (e.g. rtmp://rtmp:1935)")
		app            = flag.String("app", "live", "RTMP application name (nginx-rtmp 'application')")
		webrtcRTMPBase = flag.String("webrtc-rtmp-base", "rtmp://srs:1935", "RTMP base URL of WebRTC gateway (SRS) for processed streams; set empty to disable")
		webrtcApp      = flag.String("webrtc-app", "live", "RTMP application name on WebRTC gateway (SRS)")
		ffURL          = flag.String("ffmpeg-worker", "http://ffmpeg-worker:8091", "FFmpeg worker base URL")
		gstURL         = flag.String("gstreamer-worker", "http://gstreamer-worker:8092", "GStreamer worker base URL")
		defaultEg      = flag.String("default-engine", "gstreamer", "Default active engine: ffmpeg|gstreamer")
		kafkaRest      = flag.String("kafka-rest", "", "Kafka REST Proxy base URL (e.g. http://kafka-rest:8082). If set, ingest-gateway will publish stream requests to Kafka")
		topicReq       = flag.String("kafka-topic-requests", "stream.requests", "Kafka topic for stream requests (ingest -> orchestrator)")
	)
	flag.Parse()

	logger := log.New(os.Stdout, "[ingest-gateway] ", log.LstdFlags|log.Lmicroseconds)

	reg := metrics.NewRegistry()

	cfg := ingestgateway.Config{
		OutputRoot:         *outRoot,
		RTMPBase:           *rtmpBase,
		App:                *app,
		WebRTCRTMPBase:     *webrtcRTMPBase,
		WebRTCApp:          *webrtcApp,
		FFmpegWorkerURL:    *ffURL,
		GstWorkerURL:       *gstURL,
		DefaultEngine:      *defaultEg,
		KafkaRestURL:       *kafkaRest,
		KafkaTopicRequests: *topicReq,
		Metrics:            reg,
	}

	svc := ingestgateway.New(cfg, logger)

	mux := http.NewServeMux()
	svc.Register(mux)
	mux.Handle("/metrics", reg.Handler())

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	logger.Printf("listening on %s", *addr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Fatalf("server error: %v", err)
	}
}
