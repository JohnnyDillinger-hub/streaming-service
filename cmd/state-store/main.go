package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"local-streaming/internal/metrics"
	"local-streaming/internal/statestore"
)

func main() {
	var (
		addr = flag.String("addr", ":8100", "HTTP listen address")

		kafkaRest     = flag.String("kafka-rest", "", "Kafka REST Proxy base URL (e.g. http://kafka-rest:8082)")
		topicRequests = flag.String("kafka-topic-requests", "stream.requests", "Kafka topic with stream requests")
		topicStatus   = flag.String("kafka-topic-status", "worker.status", "Kafka topic with worker status")

		postgresDSN = flag.String("postgres-dsn", "postgres://streaming:streaming@postgres:5432/streaming?sslmode=disable", "PostgreSQL DSN")
		redisAddr   = flag.String("redis-addr", "redis:6379", "Redis address")
		redisPass   = flag.String("redis-pass", "", "Redis password (optional)")
		redisDB     = flag.Int("redis-db", 0, "Redis DB index")

		clickhouseURL = flag.String("clickhouse-url", "http://clickhouse:8123", "ClickHouse HTTP base URL")
		chDB          = flag.String("clickhouse-db", "streaming", "ClickHouse database")
		chTable       = flag.String("clickhouse-table", "events", "ClickHouse events table")
	)
	flag.Parse()

	logger := log.New(os.Stdout, "[state-store] ", log.LstdFlags|log.Lmicroseconds)
	reg := metrics.NewRegistry()

	svc, err := statestore.New(statestore.Config{
		KafkaRestURL:    *kafkaRest,
		TopicRequests:   *topicRequests,
		TopicStatus:     *topicStatus,
		PostgresDSN:     *postgresDSN,
		RedisAddr:       *redisAddr,
		RedisPassword:   *redisPass,
		RedisDB:         *redisDB,
		ClickHouseURL:   *clickhouseURL,
		ClickHouseDB:    *chDB,
		ClickHouseTable: *chTable,
		Metrics:         reg,
	}, logger)
	if err != nil {
		logger.Fatalf("init error: %v", err)
	}

	mux := http.NewServeMux()
	svc.Register(mux)
	mux.Handle("/metrics", reg.Handler())

	go func() {
		if err := svc.Run(); err != nil {
			logger.Printf("consumer loop exited: %v", err)
		}
	}()

	httpSrv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	logger.Printf("listening on %s", *addr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Fatalf("server error: %v", err)
	}
}
