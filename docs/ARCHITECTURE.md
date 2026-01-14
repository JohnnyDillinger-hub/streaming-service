# Архитектура

## 1) Большая картинка

Система разделена на два “плана”:

- **Data plane (медиа‑потоки)** — видео/аудио как RTMP/HLS/WebRTC.
- **Control plane (управление)** — события (начать/остановить), выбор движка (FFmpeg/GStreamer), статусы, метрики.

Это важно: **Kafka не передаёт видео**. Kafka передаёт только **команды и события**.

---

## 2) Data plane: как течёт видео

### 2.1 RTMP ingest (OBS → rtmp)

1) OBS пушит RTMP в контейнер `rtmp`:
   - `rtmp://rtmp:1935/live/<stream_key>`

2) Nginx‑RTMP принимает входящий поток и вызывает HTTP webhooks:
   - `on_publish` → `ingest-gateway`
   - `on_publish_done` → `ingest-gateway`

3) Далее **воркеры** читают входящий RTMP (как источник) и создают выходы:

- **HLS**: сегменты `.ts` + `index.m3u8` в shared volume `./out`, которые потом отдаёт `hls-server`.
- **WebRTC**: воркер публикует RTMP в `srs`, а SRS раздаёт это уже по WebRTC (для игроков).

> Почему не раздавать игрокам RTMP/HLS?
> - RTMP — не клиентский протокол.
> - HLS — задержка обычно секунды/десятки секунд, не годится для интерактива.
> - WebRTC — стандарт для суб‑секундной задержки и двусторонней связи.

### 2.2 HLS viewer path (массовые зрители)

```
OBS -> RTMP (nginx-rtmp) -> processing-worker -> HLS segments -> hls-server -> viewers
```

- Для ABR (adaptive bitrate) локально можно делать несколько вариантов (multi‑rendition HLS),
  но в AWS‑проде вы будете делать ABR через MediaLive/MediaPackage.

### 2.3 Игроки (WebRTC) и ICE

Игроки подключаются к WebRTC через:

- **SRS** (WebRTC endpoint / demo UI)
- **TURN** (coturn) для сложных NAT’ов, когда прямое соединение не получается

ICE (Interactive Connectivity Establishment) — это процесс, когда клиент и сервер:

1) собирают кандидатов (host/srflx/relay),
2) пробуют варианты,
3) выбирают рабочий маршрут (часто UDP),
4) держат его alive.

В локалке всё обычно работает на host‑candidates.
В проде вам почти наверняка нужен TURN, иначе часть игроков “за NAT’ом” не подключится.

---

## 3) Control plane: Kafka и события

### 3.1 Зачем Kafka тут

Kafka нужна не “потому что модно”, а потому что у вас:

- **сотни параллельных игр** (много событий start/stop/health),
- воркеры масштабируются горизонтально,
- вам нужен **буфер** между ingest и обработкой (backpressure),
- и нужна **надёжная доставка** команд.

Kafka даёт:

- очередь команд (начать обработку/остановить/переключить движок),
- журналы событий (audit trail),
- возможность подключить новые потребители (например, биллинг/анти‑фрод/анализ качества) без изменения продюсеров.

### 3.2 Какие темы (topics) обычно используются

Примерный набор (смотрите фактические имена в `docker-compose.yml`):

- `stream.requests` — события от ingest (publish/start/stop).
- `worker.commands.ffmpeg` — команды воркеру на FFmpeg.
- `worker.commands.gstreamer` — команды воркеру на GStreamer.
- `worker.status` — статусы воркеров (RUNNING/FAILED/STOPPED) + метаданные.

Оркестратор:

- читает `stream.requests`,
- решает какой движок запустить,
- пишет команду в соответствующий topic.

State-store:

- читает `stream.requests` и `worker.status`,
- сохраняет в БД,
- отдаёт API для UI/админки/аудита.

---

## 4) Записи и DVR

### 4.1 Локальные записи

В PoC режиме воркер может писать:
- “mezzanine” запись (одна дорожка, одно качество) в MP4.

Это удобно для апелляций и хранения.

### 4.2 ABR + DVR “до 24 часов” в AWS

В AWS‑режиме (прод):

- **MediaLive** делает транскодирование в несколько качеств (ABR ladder).
- **MediaPackage** упаковывает HLS/DASH и даёт DVR (startover window).
- **S3** хранит записи (Live-to-VOD / archiving).
- **CloudFront** раздаёт зрителям.

> Важно: “DVR до 24 часов” и “весь стрим” — это UX поверх ограничений MediaPackage/manifest window.
> Нужно аккуратно проектировать UI перемотки.

---

## 5) Точки расширения

- Добавление эффектов:
  - FFmpeg: filtergraph
  - GStreamer: элементы (textoverlay, videobalance, gaussianblur, glshader и т.д.)
- GPU:
  - FFmpeg NVENC / CUDA filters
  - GStreamer nvh264enc / nvvidconv / gl* элементы
- WebRTC:
  - сегодня: SRS + coturn (PoC)
  - потом: можно заменить на managed (Kinesis WebRTC) или на отдельный SFU (mediasoup/janus) — не ломая ingest/HLS путь.

