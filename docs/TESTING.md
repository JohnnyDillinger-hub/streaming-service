# Тестирование и smoke-check

## 1) Юнит‑тесты Go

```bash
go test ./...
```

Если проект использует линтеры:

```bash
golangci-lint run
```

---

## 2) Smoke‑check: поднять стенд и проверить “с конца в конец”

### 2.1 Поднять

```bash
docker compose up -d --build
```

### 2.2 Проверить сервисы

```bash
docker compose ps
docker compose logs --tail 200 ingest-gateway
docker compose logs --tail 200 orchestrator
docker compose logs --tail 200 state-store
```

### 2.3 Проверить Kafka UI

Откройте `http://localhost:8089` и убедитесь, что:
- топики создались,
- появляются сообщения при старте/остановке стрима.

### 2.4 Запустить RTMP из OBS

- Server: `rtmp://localhost:1935/live`
- Stream key: `game-001`

### 2.5 Проверить, что HLS появился

- Посмотреть файлы на хосте: `./out/hls/game-001/index.m3u8`
- Открыть URL: `http://localhost:8088/hls/game-001/index.m3u8`

### 2.6 Проверить WebRTC

Открыть `http://localhost:8084` (SRS demo) и проверить “play” на stream `live/game-001` (или ваш stream key).

> Точное имя stream зависит от того, как оркестратор формирует RTMP out URL.
> Смотрите логи воркера (он печатает publish URL).

---

## 3) Нагрузочное тестирование (минимально)

### 3.1 Сгенерировать тестовый RTMP без OBS

Можно пушить тестовый RTMP через FFmpeg (если установлен локально):

```bash
ffmpeg -re -f lavfi -i testsrc=size=1280x720:rate=30 \
       -f lavfi -i sine=frequency=1000 \
       -c:v libx264 -preset veryfast -tune zerolatency -pix_fmt yuv420p \
       -c:a aac -b:a 128k \
       -f flv rtmp://localhost:1935/live/game-001
```

### 3.2 Несколько потоков

Запустите 3–10 таких процессов с разными stream key и смотрите:
- CPU/RAM воркеров
- задержку HLS
- стабильность Kafka/state-store.

