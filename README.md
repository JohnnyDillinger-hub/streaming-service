
# Локальный стенд: ingest-gateway + processing-worker (FFmpeg/GStreamer) + WebRTC

Это минимальный **локальный** (Docker Compose) стенд для проверки:
- OBS -> RTMP ingest
- автозапуск **двух** processing-worker'ов (FFmpeg + GStreamer) при старте публикации (вариант **B**: оба работают параллельно)
- генерация HLS (для просмотра) + MP4 запись (для апелляций/истории)
- переключение "активного" движка (симуляция input switch) через **symlink** `out/<stream>/active`
- WebRTC просмотр (для "игроков" с суб-секундной задержкой) через **SRS**

## Компоненты
- `rtmp` — NGINX-RTMP сервер (принимает RTMP от OBS, вызывает вебхуки ingest-gateway)
- `ingest-gateway` — Go сервис: принимает `on_publish`/`on_publish_done`, создаёт/закрывает сессию и **публикует команды в Kafka**
- `orchestrator` — Go сервис (control-plane): читает команды из Kafka, запускает worker'ы, а в AWS режиме — дёргает MediaLive input-switch
- `ffmpeg-worker` — Go сервис: по API запускает ffmpeg для HLS + mp4 (remux)
- `gstreamer-worker` — Go сервис: по API запускает gst-launch для HLS + mp4 (remux)
- `srs` — **SRS** (open-source): RTMP<- от worker'ов и WebRTC egress (WHEP/RTC player)
- `turn` — **coturn** (open-source): STUN/TURN (ICE) для клиентов WebRTC, когда прямой UDP недоступен
- `hls-server` — NGINX: раздаёт папку `./out` по HTTP

### State / DB слой
- `state-store` — Go сервис: читает события из Kafka (`stream.requests`, `worker.status`) и **пишет состояние**:
  - **PostgreSQL** — долговременное состояние сессий (кто стримит, какой движок активен, статусы воркеров)
  - **Redis** — быстрые ephemeral-ключи (активный движок, статус) с TTL (удобно для API/дашбордов)
  - **ClickHouse** — append-only журнал событий (для аналитики, разборов инцидентов, метрик по стримам)
- `postgres` — Postgres 16
- `redis` — Redis 7
- `clickhouse` — ClickHouse (HTTP 8123)

### Control-plane (Kafka)
- `kafka` + `zookeeper` — брокер сообщений
- `kafka-rest` — Kafka REST Proxy (сервисы общаются с Kafka через HTTP, без внешних Go-зависимостей)
- `kafka-ui` — UI для топиков/сообщений

### Мониторинг
- `prometheus` — сбор метрик с `/metrics` каждого Go-сервиса
- `loki` + `promtail` — сбор логов контейнеров
- `grafana` — дашборды/Explore (Prometheus + Loki)

## Быстрый запуск
Требования:
- Docker + Docker Compose
- `ffmpeg` на хосте (нужен только для скрипта публикации тестового потока)

```bash
docker compose up -d --build
```

После запуска:
- Grafana: `http://localhost:3000` (anonymous Viewer)
- Prometheus: `http://localhost:9090`
- Loki: `http://localhost:3100`
- Kafka UI: `http://localhost:8089`

Дополнительно:
- State-store API: `http://localhost:8100`
- PostgreSQL: `localhost:5432` (user/pass/db: `streaming`)
- Redis: `localhost:6379`
- ClickHouse HTTP: `http://localhost:8123`

Примеры запросов к state-store:
```bash
curl -s http://localhost:8100/v1/sessions | jq
curl -s http://localhost:8100/v1/sessions/test | jq
```

### Запуск с GPU (NVIDIA)
Если у вас есть NVIDIA GPU и установлен NVIDIA Container Toolkit:

```bash
docker compose -f docker-compose.gpu.yml up -d --build
```

В GPU варианте worker'ы собираются из Dockerfile'ов:
- `docker/ffmpeg-worker-gpu/Dockerfile` (FFmpeg + NVENC)
- `docker/gstreamer-worker-gpu/Dockerfile` (GStreamer + nvcodec plugin)

> Для GStreamer важно запускать контейнеры с `NVIDIA_DRIVER_CAPABILITIES` включая `video`.

### OBS настройки
- Server: `rtmp://localhost/live`
- Stream Key: `test` (или любой другой)

После старта стрима:
- HLS активного движка: `http://localhost:8088/hls/test/active/index.m3u8`
- HLS FFmpeg: `http://localhost:8088/hls/test/ffmpeg/hls/index.m3u8`
- HLS GStreamer: `http://localhost:8088/hls/test/gstreamer/hls/index.m3u8`

### WebRTC для игроков (sub-second)
Worker'ы (по умолчанию) **публикуют обработанный RTMP** в SRS, чтобы игроки могли смотреть через WebRTC.

Имена стримов (по умолчанию):
- FFmpeg: `<key>_ffmpeg` (например, `test_ffmpeg`)
- GStreamer: `<key>_gstreamer` (например, `test_gstreamer`)

#### Проверка через встроенный WHEP player
Откройте в браузере (SRS web UI):
- `http://localhost:8084/players/whep.html`

И вставьте WHEP URL:
- `http://localhost:1985/rtc/v1/whep/?app=live&stream=test_ffmpeg`

Также можно (в демо SRS) использовать WebRTC URL:
- `webrtc://localhost/live/test_ffmpeg`

> В конфиге SRS включён `rtmp_to_rtc`, поэтому аудио AAC (из RTMP) будет транскодировано в Opus для браузеров.

#### Важно про ICE
Для просмотра **с других устройств** (не с того же хоста) нужно:
- выставить переменную `SRS_CANDIDATE=<LAN_IP_или_Public_IP>`
- открыть/пробросить порт `8000/udp` (и при желании `8000/tcp`)
- если UDP в сети блокируется — используйте `turn` (coturn) и настройте TURN в клиенте

### Переключение движка на лету (вариант B)
```bash
curl -X POST http://localhost:8080/v1/sessions/test/switch \
  -H "Content-Type: application/json" \
  -d '{"engine":"ffmpeg"}'
```

или обратно:
```bash
curl -X POST http://localhost:8080/v1/sessions/test/switch \
  -H "Content-Type: application/json" \
  -d '{"engine":"gstreamer"}'
```

## Записи
Каждый worker пишет MP4 (remux) в:
- `out/<stream>/ffmpeg/record.mp4`
- `out/<stream>/gstreamer/record.mp4`

> Сейчас запись делается в режиме `copy` (без наложения эффектов), чтобы не удваивать энкодинг.
> Для записи именно "процессед" (с эффектами) нужно либо второй выход из того же encode, либо отдельный recorder worker на выходе активного движка.

## Тесты
### Unit-тесты (по сервисам)
```bash
go test ./...
```

### Интеграционный тест (в связке)
Запустит docker compose, опубликует тестовый стрим (lavfi testsrc), дождётся HLS+MP4 и сделает switch.

```bash
./scripts/integration_test.sh test 15
```

## Важно про GStreamer
GStreamer HLS пайплайн использует `rtmpsrc` + `hlssink2` (plugins-bad).
Если в вашей системе/образе нет нужных плагинов — gstreamer-worker будет падать, это будет видно в логах.
