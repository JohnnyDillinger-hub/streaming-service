package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"local-streaming/internal/metrics"
	"local-streaming/internal/orchestrator"
)

func main() {
	var (
		addr = flag.String("addr", ":8099", "HTTP listen address")

		kafkaRest     = flag.String("kafka-rest", "", "Kafka REST Proxy base URL (e.g. http://kafka-rest:8082)")
		topicRequests = flag.String("kafka-topic-requests", "stream.requests", "Kafka topic with stream requests")
		topicCmdFF    = flag.String("kafka-topic-cmd-ffmpeg", "worker.commands.ffmpeg", "Kafka topic for FFmpeg worker commands")
		topicCmdGst   = flag.String("kafka-topic-cmd-gstreamer", "worker.commands.gstreamer", "Kafka topic for GStreamer worker commands")
		topicStatus   = flag.String("kafka-topic-status", "worker.status", "Kafka topic for worker status")

		outRoot = flag.String("out", "./out", "Output root directory (shared volume)")

		webrtcRTMPBase = flag.String("webrtc-rtmp-base", "rtmp://srs:1935", "RTMP base URL of WebRTC gateway (SRS) for processed streams")
		webrtcApp      = flag.String("webrtc-app", "live", "RTMP app on WebRTC gateway")

		medialiveFFTemplate  = flag.String("medialive-rtmp-template-ffmpeg", "", "Optional RTMP publish URL template for MediaLive contribution from FFmpeg worker, e.g. rtmp://host:1935/app/{stream}")
		medialiveGstTemplate = flag.String("medialive-rtmp-template-gstreamer", "", "Optional RTMP publish URL template for MediaLive contribution from GStreamer worker")

		awsEnabled         = flag.Bool("aws-enabled", false, "If true, orchestrator will attempt to control MediaLive via AWS CLI (input switching)")
		medialiveChannelID = flag.String("medialive-channel-id", "", "MediaLive ChannelId (single-channel dev mode)")
		inputAttachFF      = flag.String("medialive-input-attachment-ffmpeg", "", "MediaLive input attachment name for FFmpeg contribution")
		inputAttachGst     = flag.String("medialive-input-attachment-gstreamer", "", "MediaLive input attachment name for GStreamer contribution")
	)
	flag.Parse()

	logger := log.New(os.Stdout, "[orchestrator] ", log.LstdFlags|log.Lmicroseconds)
	reg := metrics.NewRegistry()

	cfg := orchestrator.Config{
		KafkaRestURL:                      *kafkaRest,
		TopicRequests:                     *topicRequests,
		TopicCmdFFmpeg:                    *topicCmdFF,
		TopicCmdGstreamer:                 *topicCmdGst,
		TopicStatus:                       *topicStatus,
		OutputRoot:                        *outRoot,
		WebRTCRTMPBase:                    *webrtcRTMPBase,
		WebRTCApp:                         *webrtcApp,
		MediaLiveRTMPTemplateFFmpeg:       *medialiveFFTemplate,
		MediaLiveRTMPTemplateGstreamer:    *medialiveGstTemplate,
		AWSEnabled:                        *awsEnabled,
		MediaLiveChannelID:                *medialiveChannelID,
		MediaLiveInputAttachmentFFmpeg:    *inputAttachFF,
		MediaLiveInputAttachmentGstreamer: *inputAttachGst,
		Metrics:                           reg,
	}

	svc := orchestrator.New(cfg, logger)
	mux := http.NewServeMux()
	svc.Register(mux)
	mux.Handle("/metrics", reg.Handler())

	go func() {
		if err := svc.Run(); err != nil {
			logger.Printf("orchestrator loop exited: %v", err)
		}
	}()

	httpSrv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	logger.Printf("listening on %s", *addr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Fatalf("server error: %v", err)
	}
}
