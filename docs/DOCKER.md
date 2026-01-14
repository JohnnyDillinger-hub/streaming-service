# Docker: docker-compose, Dockerfile'ы, GPU

## 1) docker-compose.yml — роль и принципы

`docker-compose.yml` описывает локальный стенд: какие контейнеры поднять, как они соединяются, какие порты пробросить, какие volume’ы подключить.

### 1.1 Как контейнеры находят друг друга

Docker Compose создаёт сеть и DNS по именам сервисов.

Пример:
- `kafka-rest` может обратиться к Kafka по `kafka:9092` (а не по `localhost`).
- nginx-rtmp вызывает `http://ingest-gateway:8080/...` — это тоже DNS имя сервиса.

### 1.2 Почему Kafka имеет два listener’а (внутренний и host)

Типичная схема для dev:

- внутри docker network:
  - `PLAINTEXT://kafka:9092`
- с хоста:
  - `PLAINTEXT_HOST://localhost:29092`

Так проще:
- контейнеры общаются по `kafka:9092`,
- вы (на хосте) подключаетесь по `localhost:29092`.

### 1.3 Зачем `extra_hosts: host.docker.internal:host-gateway`

Некоторые инструменты (или ваши локальные процессы вне Docker) обращаются в контейнеры по `host.docker.internal`.
Для Linux это иногда нужно “добавить руками” через `extra_hosts`.

---

## 2) Общая папка output: `./out:/srv/out`

Папка `./out` на хосте монтируется во многие сервисы как `/srv/out`.

Зачем:
- воркеры пишут HLS сегменты и записи в `/srv/out/...`
- `hls-server` раздаёт их из `/srv/out`
- (опционально) state-store может хранить ссылки на эти артефакты.

Если вы меняете путь — меняйте синхронно у всех сервисов.

---

## 3) Named volumes (данные баз)

В compose определены volumes (примерно):

- `pg_data` — данные Postgres (`/var/lib/postgresql/data`)
- `redis_data` — данные Redis (`/data`)
- `ch_data` — данные ClickHouse (`/var/lib/clickhouse`)

Это позволяет:
- перезапускать контейнеры без потери данных
- но также означает: “сломанное состояние” иногда лечится `docker compose down -v`.

---

## 4) Healthcheck и порядок запуска

### 4.1 Postgres

У Postgres есть `healthcheck` на `pg_isready`.
State-store зависит от него через `depends_on: condition: service_healthy`.

Это критично: иначе state-store может стартовать раньше базы и падать с connection refused.

---

## 5) Dockerfile'ы Go сервисов (паттерн)

Большинство ваших сервисов собраны multi-stage:

1) builder stage на `golang:<версия>`
2) runtime stage:
   - `alpine` для лёгких сервисов (ingest/orchestrator/state-store),
   - `debian` для воркеров (нужны ffmpeg/gstreamer),
   - `amazon/aws-cli` (если оркестратор вызывает AWS CLI).

Что обычно меняют:
- версию Go,
- набор системных пакетов (шрифты/кодеки),
- timezone/locale.

---

## 6) GPU режим

### 6.1 Что нужно

- хостовые драйверы NVIDIA
- runtime для контейнеров (nvidia-container-toolkit или WSL2 GPU)
- сборки FFmpeg/GStreamer с поддержкой NVENC/NVDEC

### 6.2 Как включать (рекомендовано)

Использовать overlay compose:

```bash
docker compose -f docker-compose.yml -f docker-compose.gpu.yml up -d --build
```

`docker-compose.gpu.yml` обычно добавляет воркерам:
- `runtime: nvidia`
- `environment: NVIDIA_VISIBLE_DEVICES=all`

---

## 7) Частые места правок в compose

- Порты (если конфликтуют).
- `CANDIDATE` у `srs` (в проде обязателен корректный public IP/DNS).
- `TURN` креды/realm в `turnserver.conf`.
- Топики Kafka (имена должны совпадать во всех сервисах).
- Retention для Loki/ClickHouse.
- `restart:` политики (в dev не критично, в prod обязательно).

