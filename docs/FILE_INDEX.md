# Индекс файлов (что где лежит)

Ниже — “карта репозитория” на уровне файлов, чтобы быстро понимать “где править”.

## 1) Корень репозитория

- `docker-compose.yml` — основной локальный стенд (все сервисы).
- `docker-compose.gpu.yml` (если есть) — overlay для включения GPU воркерам.
- `README_RU.md` — точка входа, quick start.
- `./out/` — runtime артефакты (HLS сегменты, записи); обычно в `.gitignore`.

## 2) Go код

Обычно структура Go проекта такая:

- `cmd/<service>/main.go` — точки входа бинарников:
  - `cmd/ingest-gateway`
  - `cmd/orchestrator`
  - `cmd/state-store`
  - `cmd/processing-worker-ffmpeg`
  - `cmd/processing-worker-gstreamer`
- `internal/` — бизнес‑логика, пакеты и общие типы:
  - `internal/common` — общие структуры сообщений/конфигов
  - `internal/kafkarest` — клиент Kafka REST
  - `internal/workerapi` — HTTP API воркеров
  - и т.д.

> Имена пакетов могут отличаться — ориентируйтесь на фактическую структуру `internal/`.

## 3) docker/

### 3.1 Dockerfile'ы сервисов

- `docker/ingest-gateway/Dockerfile`
- `docker/orchestrator/Dockerfile`
- `docker/state-store/Dockerfile`
- `docker/ffmpeg-worker/Dockerfile`
- `docker/gstreamer-worker/Dockerfile`

### 3.2 Протоколы и edge

- `docker/rtmp/nginx.conf` — конфиг nginx-rtmp (RTMP ingest + webhooks).
- `docker/turn/turnserver.conf` — конфиг coturn (TURN/STUN).
- `docker/srs/srs.conf` — конфиг SRS (WebRTC).
- `docker/hls-server/nginx.conf` — nginx для раздачи HLS.

### 3.3 Базы данных

- `docker/db/postgres/init.sql` — схема Postgres.
- `docker/db/clickhouse/init.sql` — схема ClickHouse.

### 3.4 Observability

- `docker/monitoring/prometheus/prometheus.yml`
- `docker/monitoring/loki/loki-config.yml`
- `docker/monitoring/promtail/promtail-config.yml`
- `docker/monitoring/grafana/provisioning/...`

## 4) k8s/ (если используется)

В k8s обычно лежат манифесты:
- namespaces
- deployments/statefulsets
- services/ingress
- configmaps/secrets
- hpa

Смотрите `docs/KUBERNETES.md` — там описано, как разложить и что где менять.

