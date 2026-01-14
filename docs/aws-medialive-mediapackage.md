# AWS MediaLive + MediaPackage + S3 (поток и турниры)

Ниже — **практическая** схема, как использовать AWS Elemental MediaLive/MediaPackage + S3
и где в неё «встраиваются» наши микросервисы.

## 1) Что делает каждый сервис

### OBS / ведущий
Пушит **один** RTMP ingest в наш `rtmp` (NGINX-RTMP) либо сразу в MediaLive (если вы уйдёте от локального ingest).

### ingest-gateway
Получает хуки `on_publish`/`on_publish_done` и публикует **StreamRequest** в Kafka (`stream.requests`).

### orchestrator
Читает `stream.requests` и:
1) эмитит **WorkerCommand** в `worker.commands.ffmpeg`/`worker.commands.gstreamer` (запуск обеих веток),
2) в AWS-режиме может выполнять **input switch** в MediaLive (вариант B) через AWS CLI (`aws medialive batch-update-schedule`).

### processing-workers (FFmpeg/GStreamer)
Делают обработку/эффекты и публикуют выход:
* в WebRTC gateway (SRS) — для игроков (sub-second),
* **и/или** в RTMP push input MediaLive — для массовых зрителей с ABR/DVR.

> В этом репозитории worker уже умеет делать **несколько RTMP outputs** (`rtmp_outs`).

## 2) MediaLive -> MediaPackage -> CloudFront

**MediaLive**:
* вход: RTMP push inputs (A/B) — под оба движка (FFmpeg и GStreamer) для «переключения на лету» без пересоздания канала,
* выход: output group в **MediaPackage** (HLS/DASH),
* опционально: output group «Archive» на **S3** (постоянная запись).

**MediaPackage**:
* создаёт HLS/DASH endpoint,
* включает DVR/time-shift (Startover window до 24 часов — то, что вам нужно для перемотки внутри live).

**CloudFront**:
* CDN для сотен тысяч зрителей.

## 3) Переключение входа (вариант B)

В MediaLive переключение делается через **Schedule Action** с `InputSwitchSettings` (Immediate mode).
В `orchestrator` это включается переменными:

```bash
AWS_ENABLED=true
AWS_REGION=eu-central-1

# Один канал на стрим (упрощение). Для масштабирования — маппинг stream_id -> channel_id.
MEDIALIVE_CHANNEL_ID=1234567
MEDIALIVE_INPUT_ATTACHMENT_FFMPEG=ffmpeg_input
MEDIALIVE_INPUT_ATTACHMENT_GSTREAMER=gstreamer_input
```

После этого вызов:

```bash
curl -X POST http://<ingest-gateway>/v1/sessions/<stream>/switch \
  -H 'Content-Type: application/json' \
  -d '{"engine":"ffmpeg"}'
```

приведёт к `stream.switch` в Kafka, а `orchestrator` выполнит `aws medialive batch-update-schedule ...`.

## 4) Запись в S3

Самый простой вариант — на стороне MediaLive добавить Archive output group в S3.
Тогда **всегда** пишется «официальная» запись трансляции (для апелляций и турниров).

## 5) Где ABR и где DVR

* ABR — делается в MediaLive (ladder битрейтов/разрешений) + выдаётся MediaPackage как HLS/DASH.
* DVR (перемотка назад) — делается в MediaPackage (Startover window).

## 6) Что дальше (для production)

* Хранить маппинги `stream_id -> mediaLive/mediaPackage IDs` в DynamoDB / Postgres.
* Provisioning каналов — Terraform/CloudFormation.
* Для сотен параллельных игр: подумать про квоты/стоимость, «пулы» каналов или мультиплексирование.
