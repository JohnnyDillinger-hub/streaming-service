package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"local-streaming/internal/ffmpegworker"
	"local-streaming/internal/metrics"
	"local-streaming/internal/workerapi"
	"local-streaming/internal/workerbus"
)

func main() {
	var (
		addr = flag.String("addr", ":8091", "HTTP listen address")
	)
	flag.Parse()

	logger := log.New(os.Stdout, "[processing-worker-ffmpeg] ", log.LstdFlags|log.Lmicroseconds)
	runner := ffmpegworker.New(logger)

	reg := metrics.NewRegistry()
	// Basic metrics per worker.
	jobsRunning := metrics.NewGaugeVec("worker_jobs_running", "Number of running jobs")
	jobsStarted := metrics.NewCounterVec("worker_jobs_started_total", "Total jobs started")
	jobsStopped := metrics.NewCounterVec("worker_jobs_stopped_total", "Total jobs stopped")
	jobsErrors := metrics.NewCounterVec("worker_job_errors_total", "Total job errors")
	reg.MustRegister(jobsRunning)
	reg.MustRegister(jobsStarted)
	reg.MustRegister(jobsStopped)
	reg.MustRegister(jobsErrors)

	inst := &workerapi.InstrumentRunner{Next: runner, Engine: runner.Engine, JobsRunning: jobsRunning, JobsStarted: jobsStarted, JobsStopped: jobsStopped, JobsErrors: jobsErrors}

	mux := http.NewServeMux()
	srv := &workerapi.Server{Runner: inst, Logger: logger}
	srv.Register(mux)
	mux.Handle("/metrics", reg.Handler())

	// Kafka control plane (optional). Uses Kafka REST Proxy so we keep stdlib-only deps.
	if kr := os.Getenv("KAFKA_REST_URL"); kr != "" {
		ctrl := workerbus.New(workerbus.Config{
			Engine:        runner.Engine,
			KafkaRestURL:  kr,
			TopicCommands: getenv("KAFKA_TOPIC_COMMANDS", "worker.commands.ffmpeg"),
			TopicStatus:   getenv("KAFKA_TOPIC_STATUS", "worker.status"),
		}, inst, logger)
		go func() {
			if err := ctrl.Run(context.Background()); err != nil {
				logger.Printf("workerbus stopped: %v", err)
			}
		}()
	}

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

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
