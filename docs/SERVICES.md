# Сервисы

Ниже — “паспорт” каждого сервиса: зачем он, как взаимодействует, что конфигурировать, где править.

---

## 0) Таблица сервисов и портов (локально)

| Service (compose) | Роль | Порт(ы) наружу |
|---|---|---|
| `rtmp` | RTMP ingest (nginx-rtmp) + webhooks + stats | `1935/tcp`, `8083/tcp` (stats) |
| `ingest-gateway` | принимает RTMP webhooks, пишет `stream.requests` | `8080/tcp` |
| `orchestrator` | читает `stream.requests`, шлёт команды воркерам | `8099/tcp` |
| `ffmpeg-worker` | обработка/транскодирование на FFmpeg | `8091/tcp` |
| `gstreamer-worker` | обработка/транскодирование на GStreamer | `8092/tcp` |
| `state-store` | сохраняет состояние/аудит, отдаёт API | `8100/tcp` |
| `hls-server` | раздача HLS файлов из `./out` | `8088/tcp` |
| `srs` | WebRTC edge (SRS) | `1985/tcp`, `8084/tcp`, `8000/tcp+udp` |
| `turn` | TURN/STUN (coturn) | `3478/tcp+udp` |
| `kafka` | Kafka broker | `29092/tcp` (host listener) |
| `kafka-rest` | HTTP API к Kafka | `8082/tcp` |
| `kafka-ui` | UI для Kafka | `8089/tcp` |
| `postgres` | транзакционная БД | `5432/tcp` |
| `redis` | cache/state | `6379/tcp` |
| `clickhouse` | аналитика/ивенты | `8123/tcp`, `9000/tcp` |
| `prometheus` | метрики | `9090/tcp` |
| `grafana` | дашборды | `3000/tcp` |
| `loki` | логи | `3100/tcp` |
| `promtail` | агент логов | — |
| `zookeeper` | метаданные Kafka (dev) | — |

---

## 1) Core приложения (ваша логика)

### 1.1 ingest-gateway

**Зачем нужен:** принять события “OBS начал стримить / закончил стримить” от RTMP‑сервера и превратить их в событие для control plane.

#### Входы
- HTTP webhooks от nginx-rtmp:
  - `/v1/hooks/on_publish`
  - `/v1/hooks/on_publish_done`

#### Выходы
- Сообщение в Kafka topic `stream.requests` (через Kafka REST).

#### Конфигурация (по docker-compose)

Типичные параметры:
- `--addr=:8080` — адрес HTTP сервера.
- `--out=/srv/out` — общий каталог для output (HLS/record/logs).
- `--rtmp-base=rtmp://rtmp:1935` и `--app=live` — где лежит входящий RTMP.
- `--webrtc-rtmp-base=rtmp://srs:1935` и `--webrtc-app=live` — куда публиковать RTMP для WebRTC‑пути.
- `--kafka-rest=http://kafka-rest:8082` — адрес Kafka REST.
- `--kafka-topic-requests=stream.requests` — топик событий.
- `--default-engine=gstreamer` — движок по умолчанию (ffmpeg/gstreamer).

#### Где править
- Меняете пути hook’ов — правьте `docker/rtmp/nginx.conf`.
- Меняете имена топиков — правьте compose + параметры ingest/orchestrator/workers/state-store.

---

### 1.2 orchestrator

**Зачем:** из “request” сделать конкретные команды на запуск/остановку воркеров и управлять выбором движка.

#### Входы
- Kafka topic `stream.requests` (через Kafka REST).

#### Выходы
- Kafka topic `worker.commands.ffmpeg`
- Kafka topic `worker.commands.gstreamer`

#### Конфигурация
- `--addr=:8099` — HTTP API оркестратора.
- `--out=/srv/out` — общий каталог.
- `--kafka-rest=...` + имена топиков.
- `--kafka-topic-requests=stream.requests`
- `--kafka-topic-cmd-ffmpeg=worker.commands.ffmpeg`
- `--kafka-topic-cmd-gstreamer=worker.commands.gstreamer`
- `--webrtc-rtmp-base=rtmp://srs:1935` + `--webrtc-app=live`.

#### Где править
- Логика выбора движка:
  - по умолчанию “как в запросе” или fallback на дефолт.
  - расширение: выбор по нагрузке, наличию GPU, “профилю” стрима (турнир/обычный).
- Оркестратор — хорошее место для:
  - rate limiting (не стартовать слишком много воркеров),
  - планирования ресурсов (GPU узлы только для турниров),
  - “anti‑stampede”.

---

### 1.3 ffmpeg-worker

**Зачем:** обработка потока на FFmpeg.

#### Конфигурация (env)
- `KAFKA_REST_URL` — Kafka REST.
- `KAFKA_TOPIC_CMD` — топик команд.
- `KAFKA_TOPIC_STATUS` — топик статусов.
- `WORKER_ENGINE=ffmpeg`
- `WORKER_ID=ffmpeg-worker-1`
- `LISTEN_ADDR=:8091`

#### Где править
- Эффекты: FFmpeg filtergraph.
- HLS параметры: `-hls_time`, `-hls_list_size`, `-hls_flags ...`.
- GPU: NVENC/CUDA (если собран ffmpeg с поддержкой).

---

### 1.4 gstreamer-worker

**Зачем:** обработка потока на GStreamer (эффекты как “граф” элементов).

#### Конфигурация (env)
- `KAFKA_REST_URL` — Kafka REST.
- `KAFKA_TOPIC_CMD` — топик команд.
- `KAFKA_TOPIC_STATUS` — топик статусов.
- `WORKER_ENGINE=gstreamer`
- `WORKER_ID=gstreamer-worker-1`
- `LISTEN_ADDR=:8092`

#### Как устроен пайплайн (концептуально)

- вход: `rtmpsrc location=<input_rtmp> ! flvdemux name=d ...`
- видео: `h264parse ! avdec_h264 ! videoconvert ! (effects...) ! x264enc|nvh264enc ! ...`
- аудио: `aacparse ! avdec_aac ! audioconvert ! voaacenc ! ...`
- выход HLS: `mpegtsmux ! hlssink2 ...`

Где править:
- сборка пайплайна (код),
- набор эффектов (вставка элементов),
- GPU: `nvh264enc` и т.п. (если плагины доступны).

---

### 1.5 state-store

**Зачем:** единый “источник правды” о том:
- какие стримы стартовали/остановились,
- какой движок/воркер обрабатывает,
- где лежат записи/плейлисты,
- какие были ошибки (аудит/апелляции).

#### Входы
- Kafka topic `stream.requests`
- Kafka topic `worker.status`

#### Выходы
- PostgreSQL (история и транзакционная модель).
- Redis (оперативное состояние).
- ClickHouse (аналитика/ивенты).

#### Конфигурация (flags)
- `--addr=:8100`
- `--kafka-rest=http://kafka-rest:8082`
- `--kafka-topic-requests=stream.requests`
- `--kafka-topic-status=worker.status`
- `--postgres-dsn=postgres://streaming:streaming@postgres:5432/streaming?sslmode=disable`
- `--redis-addr=redis:6379`
- `--clickhouse-url=http://clickhouse:8123`
- `--clickhouse-db=streaming`
- `--clickhouse-table=events`

#### Где править
- Схемы БД: `docker/db/postgres/init.sql`, `docker/db/clickhouse/init.sql`.
- Модель state в Redis.
- API выдачи истории/статусов.

---

## 2) Media edge / протоколы

### 2.1 rtmp (nginx-rtmp)

**Зачем:** принять RTMP из OBS, вызвать webhooks, отдать stats.

- RTMP: `1935/tcp`
- Stats: `8080/tcp` внутри контейнера, наружу проброшен как `8083`

Точки правки:
- `docker/rtmp/nginx.conf`:
  - `application live { ... }`
  - `on_publish`, `on_publish_done`
  - `rtmp_stat`/`rtmp_control`

---

### 2.2 hls-server

**Зачем:** просто раздавать статические HLS файлы из `./out`.

- Наружу: `8088/tcp`
- Внутри: nginx, который смотрит в `/srv/out` (volume).

Точки правки:
- `docker/hls-server/nginx.conf` (кеширование, CORS, mime types).
- если хотите CDN/кеш — это делается снаружи (CloudFront/Ingress).

---

### 2.3 srs

**Зачем:** WebRTC edge (PoC вариант).

- принимает RTMP publish от воркера,
- раздаёт WebRTC play игрокам,
- использует ICE + TURN.

Порты:
- `1985/tcp` — API
- `8080/tcp` внутри контейнера, наружу `8084`
- `8000/tcp+udp` — WebRTC media

Точки правки:
- `docker/srs/srs.conf`
- env `CANDIDATE` (должен соответствовать публичному IP/DNS в проде).

---

### 2.4 turn (coturn)

**Зачем:** TURN relay для ICE (NAT traversal).

- `3478/udp` и `3478/tcp`

Точки правки:
- `docker/turn/turnserver.conf` (realm/users/secret/TLS/логирование).

---

## 3) Kafka stack (control plane)

### 3.1 zookeeper

Dev зависимость Kafka (ZK mode).

### 3.2 kafka

Kafka broker (один брокер для dev).

Ключевые настройки в compose:
- `KAFKA_BROKER_ID=1`
- `KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181`
- `KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,PLAINTEXT_HOST://0.0.0.0:29092`
- `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092`
- репликации в dev выставлены в 1 (`*_REPLICATION_FACTOR=1`)

Точки правки:
- порт `29092` (если конфликтует),
- listeners/advertised listeners (особенно если запускаете не на localhost),
- volumes (чтобы не ловить “NodeExists” в ZK).

### 3.3 kafka-rest

HTTP API к Kafka (используется сервисами вместо “нативного” Kafka клиента).

Точки правки:
- `KAFKA_REST_BOOTSTRAP_SERVERS=PLAINTEXT://kafka:9092`

### 3.4 kafka-ui

UI для просмотра топиков, consumer lag и т.п.

---

## 4) Storage

### 4.1 postgres

- образ: `postgres:16-alpine`
- DB: `streaming`
- user/password: `streaming/streaming`
- init: `docker/db/postgres/init.sql` монтируется в `/docker-entrypoint-initdb.d/`

> Для продакшена пароли так хранить нельзя, используйте Secrets.

### 4.2 redis

- включён AOF (`--appendonly yes`) — переживает рестарты.

### 4.3 clickhouse

- хранит событийные данные и аналитику (обычно).
- init SQL: `docker/db/clickhouse/init.sql`

---

## 5) Observability

### 5.1 prometheus

- конфиг монтируется в `/etc/prometheus/prometheus.yml`

### 5.2 loki + promtail

- `promtail` обычно подключается к docker socket и читает логи контейнеров.

### 5.3 grafana

- включён anonymous viewer (dev режим),
- provisioning для datasource/dashboards монтируется.

