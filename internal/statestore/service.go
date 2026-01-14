package statestore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"local-streaming/internal/bus/kafkarest"
	"local-streaming/internal/common"
	"local-streaming/internal/metrics"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
)

// Service consumes Kafka control-plane events and persists state:
// - PostgreSQL: durable stream sessions & worker jobs
// - Redis: fast ephemeral state (active_engine/status) with TTL
// - ClickHouse: append-only analytics/event log
//
// It also exposes a small HTTP API to query session state.

type Config struct {
	KafkaRestURL  string
	TopicRequests string
	TopicStatus   string

	PostgresDSN   string
	RedisAddr     string
	RedisPassword string
	RedisDB       int

	ClickHouseURL   string
	ClickHouseDB    string
	ClickHouseTable string

	RedisTTL time.Duration

	Metrics *metrics.Registry
}

type Service struct {
	cfg Config
	log *log.Logger

	bus *kafkarest.Client
	db  *sql.DB
	rdb *redis.Client
	ch  *chClient

	metrics struct {
		kafkaConsumedTotal *metrics.CounterVec
		dbWritesTotal      *metrics.CounterVec
		redisWritesTotal   *metrics.CounterVec
		chWritesTotal      *metrics.CounterVec
		errorsTotal        *metrics.CounterVec
	}
}

func New(cfg Config, logger *log.Logger) (*Service, error) {
	if logger == nil {
		logger = log.New(os.Stdout, "[state-store] ", log.LstdFlags|log.Lmicroseconds)
	}
	if cfg.TopicRequests == "" {
		cfg.TopicRequests = "stream.requests"
	}
	if cfg.TopicStatus == "" {
		cfg.TopicStatus = "worker.status"
	}
	if cfg.RedisTTL == 0 {
		cfg.RedisTTL = 26 * time.Hour // 24h DVR window + buffer
	}
	if strings.TrimSpace(cfg.ClickHouseDB) == "" {
		cfg.ClickHouseDB = "streaming"
	}
	if strings.TrimSpace(cfg.ClickHouseTable) == "" {
		cfg.ClickHouseTable = "events"
	}

	s := &Service{cfg: cfg, log: logger}

	if strings.TrimSpace(cfg.KafkaRestURL) != "" {
		s.bus = kafkarest.New(cfg.KafkaRestURL)
	}

	// Postgres
	if strings.TrimSpace(cfg.PostgresDSN) != "" {
		db, err := sql.Open("pgx", cfg.PostgresDSN)
		if err != nil {
			return nil, fmt.Errorf("postgres open: %w", err)
		}
		// conservative defaults
		db.SetMaxOpenConns(10)
		db.SetMaxIdleConns(10)
		db.SetConnMaxLifetime(30 * time.Minute)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := db.PingContext(ctx); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("postgres ping: %w", err)
		}
		s.db = db
	}

	// Redis
	if strings.TrimSpace(cfg.RedisAddr) != "" {
		rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword, DB: cfg.RedisDB})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := rdb.Ping(ctx).Err(); err != nil {
			_ = rdb.Close()
			return nil, fmt.Errorf("redis ping: %w", err)
		}
		s.rdb = rdb
	}

	// ClickHouse
	if strings.TrimSpace(cfg.ClickHouseURL) != "" {
		s.ch = newCHClient(cfg.ClickHouseURL, cfg.ClickHouseDB, cfg.ClickHouseTable)
	}

	// Metrics
	if cfg.Metrics != nil {
		s.metrics.kafkaConsumedTotal = metrics.NewCounterVec("statestore_kafka_consumed_total", "Total Kafka records consumed")
		s.metrics.dbWritesTotal = metrics.NewCounterVec("statestore_db_writes_total", "Total PostgreSQL writes")
		s.metrics.redisWritesTotal = metrics.NewCounterVec("statestore_redis_writes_total", "Total Redis writes")
		s.metrics.chWritesTotal = metrics.NewCounterVec("statestore_clickhouse_writes_total", "Total ClickHouse inserts")
		s.metrics.errorsTotal = metrics.NewCounterVec("statestore_errors_total", "Total errors")
		cfg.Metrics.MustRegister(s.metrics.kafkaConsumedTotal)
		cfg.Metrics.MustRegister(s.metrics.dbWritesTotal)
		cfg.Metrics.MustRegister(s.metrics.redisWritesTotal)
		cfg.Metrics.MustRegister(s.metrics.chWritesTotal)
		cfg.Metrics.MustRegister(s.metrics.errorsTotal)
	}

	return s, nil
}

func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("/v1/sessions", s.handleSessions)
	mux.HandleFunc("/v1/sessions/", s.handleSessionByID)
}

func (s *Service) Run() error {
	if s.bus == nil {
		return errors.New("state-store: KafkaRestURL is required")
	}
	if s.db == nil {
		return errors.New("state-store: PostgresDSN is required")
	}
	ctx := context.Background()
	cons, err := s.bus.CreateConsumer(ctx, kafkarest.ConsumerConfig{
		Group:      "state-store",
		Instance:   fmt.Sprintf("state-store-%d", time.Now().UnixNano()),
		AutoOffset: "latest",
		Format:     "json",
		Topics:     []string{s.cfg.TopicRequests, s.cfg.TopicStatus},
	})
	if err != nil {
		return err
	}
	defer func() { _ = cons.Close(context.Background()) }()

	s.log.Printf("kafka consumer ready group=state-store topics=%s,%s", s.cfg.TopicRequests, s.cfg.TopicStatus)

	for {
		recs, err := cons.Poll(ctx, 0)
		if err != nil {
			s.onError("kafka_poll", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if len(recs) == 0 {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		for _, r := range recs {
			if s.metrics.kafkaConsumedTotal != nil {
				s.metrics.kafkaConsumedTotal.Inc(map[string]string{"topic": r.Topic})
			}
			s.handleRecord(ctx, r)
		}
	}
}

func (s *Service) handleRecord(ctx context.Context, r kafkarest.Record) {
	switch r.Topic {
	case s.cfg.TopicRequests:
		var req common.StreamRequest
		if err := json.Unmarshal(r.Value, &req); err != nil {
			s.onError("bad_stream_request_json", err)
			return
		}
		s.handleStreamRequest(ctx, req, r.Value)
	case s.cfg.TopicStatus:
		var st common.WorkerStatus
		if err := json.Unmarshal(r.Value, &st); err != nil {
			s.onError("bad_worker_status_json", err)
			return
		}
		s.handleWorkerStatus(ctx, st, r.Value)
	default:
		// ignore unknown topics
	}
}

func (s *Service) handleStreamRequest(ctx context.Context, req common.StreamRequest, raw json.RawMessage) {
	// 1) PostgreSQL
	if err := upsertStreamSession(ctx, s.db, req); err != nil {
		s.onError("postgres_upsert_session", err)
	} else if s.metrics.dbWritesTotal != nil {
		s.metrics.dbWritesTotal.Inc(map[string]string{"op": "upsert_session", "type": string(req.Type)})
	}

	// 2) Redis ephemeral state
	if s.rdb != nil {
		if err := writeRedisStreamState(ctx, s.rdb, req.StreamID, req.Type, req.DesiredEngine, s.cfg.RedisTTL); err != nil {
			s.onError("redis_write", err)
		} else if s.metrics.redisWritesTotal != nil {
			s.metrics.redisWritesTotal.Inc(map[string]string{"op": "write_stream_state", "type": string(req.Type)})
		}
	}

	// 3) ClickHouse analytics/event log
	if s.ch != nil {
		engine := string(req.DesiredEngine)
		if err := s.ch.insertEvent(ctx, req.Timestamp, req.StreamID, string(req.Type), engine, string(raw)); err != nil {
			s.onError("clickhouse_insert", err)
		} else if s.metrics.chWritesTotal != nil {
			s.metrics.chWritesTotal.Inc(map[string]string{"table": s.cfg.ClickHouseTable, "type": string(req.Type)})
		}
	}
}

func (s *Service) handleWorkerStatus(ctx context.Context, st common.WorkerStatus, raw json.RawMessage) {
	if err := upsertWorkerJob(ctx, s.db, st); err != nil {
		s.onError("postgres_upsert_worker_job", err)
	} else if s.metrics.dbWritesTotal != nil {
		s.metrics.dbWritesTotal.Inc(map[string]string{"op": "upsert_worker_job", "type": string(st.Type), "engine": string(st.Engine)})
	}

	// Redis: store last worker status for quick inspection (optional)
	if s.rdb != nil {
		key := fmt.Sprintf("stream:%s:worker:%s:last_status", st.StreamID, st.Engine)
		val := string(st.Type)
		err := s.rdb.Set(ctx, key, val, s.cfg.RedisTTL).Err()
		if err != nil {
			s.onError("redis_write_worker_status", err)
		} else if s.metrics.redisWritesTotal != nil {
			s.metrics.redisWritesTotal.Inc(map[string]string{"op": "write_worker_status", "engine": string(st.Engine), "type": string(st.Type)})
		}
	}

	if s.ch != nil {
		if err := s.ch.insertEvent(ctx, st.Timestamp, st.StreamID, string(st.Type), string(st.Engine), string(raw)); err != nil {
			s.onError("clickhouse_insert", err)
		} else if s.metrics.chWritesTotal != nil {
			s.metrics.chWritesTotal.Inc(map[string]string{"table": s.cfg.ClickHouseTable, "type": string(st.Type)})
		}
	}
}

func (s *Service) onError(kind string, err error) {
	if err == nil {
		return
	}
	s.log.Printf("%s: %v", kind, err)
	if s.metrics.errorsTotal != nil {
		s.metrics.errorsTotal.Inc(map[string]string{"kind": kind})
	}
}

// ---- HTTP API ----

type sessionView struct {
	StreamID     string         `json:"stream_id"`
	App          string         `json:"app"`
	InputURL     string         `json:"input_url,omitempty"`
	Status       string         `json:"status"`
	ActiveEngine string         `json:"active_engine"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
	StartedAt    *time.Time     `json:"started_at,omitempty"`
	EndedAt      *time.Time     `json:"ended_at,omitempty"`
	Meta         map[string]any `json:"meta,omitempty"`

	Redis map[string]string `json:"redis,omitempty"`
}

func (s *Service) handleSessions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	limit := 50
	q := r.URL.Query().Get("limit")
	if q != "" {
		if n, err := fmt.Sscanf(q, "%d", &limit); n == 0 || err != nil {
			limit = 50
		}
		if limit < 1 {
			limit = 1
		}
		if limit > 200 {
			limit = 200
		}
	}

	items, err := listSessions(r.Context(), s.db, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, items, http.StatusOK)
}

func (s *Service) handleSessionByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/sessions/")
	id = strings.TrimSuffix(id, "/")
	if id == "" {
		http.Error(w, "missing stream id", http.StatusBadRequest)
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	item, err := getSession(r.Context(), s.db, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Enrich with Redis ephemeral state
	if s.rdb != nil {
		keys := []string{
			fmt.Sprintf("stream:%s:active_engine", id),
			fmt.Sprintf("stream:%s:status", id),
			fmt.Sprintf("stream:%s:worker:%s:last_status", id, common.EngineFFmpeg),
			fmt.Sprintf("stream:%s:worker:%s:last_status", id, common.EngineGStreamer),
		}
		vals, err := s.rdb.MGet(r.Context(), keys...).Result()
		if err == nil {
			m := map[string]string{}
			for i, v := range vals {
				if v == nil {
					continue
				}
				m[keys[i]] = fmt.Sprint(v)
			}
			if len(m) > 0 {
				item.Redis = m
			}
		}
	}

	writeJSON(w, item, http.StatusOK)
}

func writeJSON(w http.ResponseWriter, v any, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
