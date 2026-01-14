# Конфиги инфраструктуры: RTMP (nginx-rtmp) и TURN (coturn)

Этот документ объясняет **зачем** в проекте нужны конфиги `docker/rtmp/nginx.conf` и `docker/turn/turnserver.conf`, **как они участвуют** в потоке данных, и **что означает** монтирование вида:

```yaml
- ./docker/rtmp/nginx.conf:/etc/nginx/nginx.conf.template:ro
```

Цель: чтобы вы могли открыть этот файл через полгода и быстро понять, **что за сервис**, **какая роль**, **что можно менять**, и **какие типовые проблемы** бывают.

---

## Картина целиком: кто за что отвечает

В этом проекте есть два “пласта”:

### Media plane (данные видео/аудио)
- **OBS** публикует поток (RTMP).
- **RTMP ingest** (nginx-rtmp) принимает поток и *триггерит* события начала/конца.
- **Processing workers** (FFmpeg/GStreamer) забирают RTMP вход, делают эффекты и выпускают:
  - HLS (для массовых зрителей / HTTP-игроков),
  - RTMP out (например, в SRS/WebRTC gateway или в MediaLive),
  - запись (MP4) и т.д.
- **HLS server** отдаёт HLS плейлисты/сегменты.

### Control plane (управление/события)
- **ingest-gateway** принимает webhook от RTMP ingest: «публикация началась/закончилась».
- дальше (в зависимости от архитектуры) события идут в Kafka, orchestrator запускает/останавливает воркеры, state-store пишет в БД.

**Важно:** RTMP и TURN — это “инфраструктурные” сервисы. Их поведение почти полностью определяется конфигом.

---

# 1) `docker/rtmp/nginx.conf` — RTMP ingest + webhooks в ingest-gateway

Файл: `docker/rtmp/nginx.conf`

Роль: принять RTMP от OBS и уведомить ваш control-plane о событиях публикации.

### Что даёт этот конфиг
1) **OBS/внешний энкодер может публиковать RTMP** на `rtmp://<host>:1935/live/<stream_key>`.
2) Nginx-rtmp при старте/остановке стрима делает HTTP callback в `ingest-gateway`:
   - `on_publish  http://ingest-gateway:8080/v1/hooks/on_publish`
   - `on_publish_done http://ingest-gateway:8080/v1/hooks/on_publish_done`
3) Есть HTTP-страница статистики `/stat` (удобно для отладки).

---

## 1.1. Разбор конфига по блокам

### Блок 1: процессы/соединения

```nginx
worker_processes  auto;
events { worker_connections  1024; }
```

- `worker_processes auto;` — nginx сам выбирает число worker-процессов по CPU.
- `worker_connections 1024` — лимит соединений на worker. Для dev достаточно.

### Блок 2: RTMP сервер

```nginx
rtmp {
  server {
    listen 1935;
    chunk_size 4096;
    ...
  }
}
```

- `listen 1935;` — стандартный RTMP порт.
- `chunk_size 4096;` — размер RTMP chunks. Влияет на overhead/буферизацию. 4096 — типичное dev значение.

### Блок 3: приложение `live`

```nginx
application live {
  live on;
  record off;
  on_publish http://ingest-gateway:8080/v1/hooks/on_publish;
  on_publish_done http://ingest-gateway:8080/v1/hooks/on_publish_done;
}
```

- `application live` — имя RTMP “приложения” (часть URL).  
  Т.е. OBS публикует в `rtmp://HOST/live/STREAMKEY`.
- `live on` — включить live-режим (nginx будет принимать и раздавать поток).
- `record off` — отключить встроенную запись nginx-rtmp. Запись делает worker.
- `on_publish` — webhook “стрим стартовал”.
- `on_publish_done` — webhook “стрим завершился”.

### Как работают webhooks `on_publish / on_publish_done`

Nginx-rtmp делает HTTP запрос (обычно POST) в указанный URL и передаёт параметры (app, name/stream, addr, clientid и т.п.).  
Ключевой смысл:

- если ваш endpoint возвращает **2xx** → публикация разрешается
- если возвращает **не 2xx** → nginx-rtmp **может запретить публикацию**

Поэтому `on_publish` — удобная точка для:
- проверки stream key,
- проверки прав ведущего,
- rate limit,
- антифрода.

### Блок 4: HTTP статистика

```nginx
http {
  server {
    listen 8080;
    location /stat {
      rtmp_stat all;
      rtmp_stat_stylesheet stat.xsl;
    }
    location /stat.xsl {
      root /usr/share/nginx/html;
    }
  }
}
```

- `listen 8080;` — HTTP порт внутри контейнера RTMP.
- `/stat` — выдаёт XML/HTML статистику nginx-rtmp (кто публикует, какие потоки активны).
- `stat.xsl` — XSL stylesheet, чтобы красиво рендерить XML. Некоторые образы кладут `stat.xsl` в `/usr/share/nginx/html`.

**Важно для Docker:** если на хосте 8080 уже занят (а у вас занят ingest-gateway), пробрасывайте наружу, например:
- `8081:8080` (хост 8081 → контейнер 8080)

---

## 1.2. Почему иногда монтируют `nginx.conf.template`, а не `nginx.conf`

В некоторых docker-образах `nginx-rtmp` entrypoint-скрипт делает:

1) читает `/etc/nginx/nginx.conf.template`
2) выполняет `envsubst` (подстановка переменных окружения)
3) пишет итог в `/etc/nginx/nginx.conf`
4) запускает nginx

Если вы примонтируете **read-only** файл прямо в `/etc/nginx/nginx.conf`, то шаг (3) не сможет перезаписать файл → получите ошибку:

```
can't create /etc/nginx/nginx.conf: Read-only file system
```

Поэтому монтирование в `.template` позволяет:
- держать ваш конфиг **read-only**
- но дать контейнеру возможность сгенерировать конечный `nginx.conf` внутри FS контейнера.

---

## 1.3. Что обычно меняют в RTMP конфиге

### A) Безопасность publish
- валидировать stream key через `on_publish`
- ограничивать по IP, по пользователю, по rate

### B) Несколько “приложений” (например `live` и `tournament`)
Можно завести 2 application-блока, если удобнее разделять.

### C) Встроенная запись nginx-rtmp
Обычно **не надо**, раз запись делает worker. Но можно включить как fallback.

---

## 1.4. Типовые проблемы RTMP и их диагностика

### “unknown directive rtmp”
Вы используете образ nginx **без** nginx-rtmp-module. Нужно брать образ с модулем.

### Ошибка “Read-only file system” при записи `/etc/nginx/nginx.conf`
Значит образ пытается генерировать конфиг. Решение: монтировать template или менять entrypoint.

### OBS не может подключиться
Проверьте:
- порт 1935 проброшен наружу
- контейнер `rtmp` RUNNING
- firewall Windows не блокирует 1935

---

# 2) `docker/turn/turnserver.conf` — TURN/STUN (ICE) для WebRTC

Файл: `docker/turn/turnserver.conf`

Роль: помочь WebRTC соединениям “пробить” NAT/фаерволы.

### Что даёт этот конфиг
- Клиенты (browser/mobile/desktop) получают **ICE server**:
  - STUN — чтобы узнать публичный адрес/порт
  - TURN — чтобы “прорелеить” трафик, если прямой путь невозможен

Без TURN часть пользователей за NAT (особенно корпоративные сети, CGNAT, симметричный NAT) не сможет подключиться к WebRTC стабильно.

---

## 2.1. Разбор `turnserver.conf` по строкам

```ini
listening-port=3478
```
TURN/STUN будет слушать порт 3478 (UDP/TCP — зависит от docker ports).

```ini
fingerprint
```
Добавляет fingerprint в STUN/TURN сообщения (обычно рекомендуется).

```ini
lt-cred-mech
```
Включает **long-term credentials mechanism** (логин/пароль). Это более правильная схема, чем анонимный доступ.

```ini
user=webrtc:webrtc
realm=local
```
Dev-учётка:
- username = `webrtc`
- password = `webrtc`
- realm = `local` (часть механизма аутентификации)

⚠️ В проде так делать нельзя: пароль будет “утекать” в клиенты.
В проде обычно используют TURN REST API (shared secret) и выдают краткоживущие креды.

```ini
no-cli
no-multicast-peers
no-loopback-peers
```
Снижение поверхности атаки:
- выключаем CLI
- запрещаем multicast peers
- запрещаем loopback peers

```ini
verbose
log-file=stdout
```
Подробные логи и вывод в stdout (в docker logs).

Если увидите странности, можно заменить на:
```ini
log-file=/dev/stdout
```

---

## 2.2. Как клиент использует TURN/STUN (пример)

Для браузера/desktop:

```js
const pc = new RTCPeerConnection({
  iceServers: [
    { urls: ["stun:YOUR_HOST:3478"] },
    {
      urls: ["turn:YOUR_HOST:3478?transport=udp", "turn:YOUR_HOST:3478?transport=tcp"],
      username: "webrtc",
      credential: "webrtc"
    }
  ]
});
```

Для SRS/WebRTC gateway вы обычно не создаёте RTCPeerConnection вручную (если используете готовый плеер),
но смысл тот же — клиенту нужны ICE servers, чтобы соединение “сошлось”.

---

## 2.3. Что обязательно сделать для production

1) **TLS/DTLS** (обычно порт 5349) + реальные сертификаты.
2) **TURN REST API / auth-secret** вместо статического user/password.
3) Ограничить сети, allowed peers, quotas.
4) Мониторинг (и возможно отдельная метрика coturn на 9641, если включить).

---

## 2.4. Типовые проблемы TURN и диагностика

### TURN контейнер печатает “help”
Обычно значит, что turnserver запустился с неверной командой (не теми аргументами или конфиг не найден).

### WebRTC работает на локалке, но не работает “с телефона”
Чаще всего проблемы не в TURN, а в ICE candidate (публичный/локальный IP).
Но TURN помогает, когда direct path невозможен.

---

# 3) `docker/state-store/Dockerfile` — зачем он нужен и что в нём важно

`state-store` — это ваш Go сервис, он не существует как готовый image → нужен Dockerfile.

Ключевые идеи типового Dockerfile для Go сервиса:

1) **multi-stage build**:
   - стадия builder на `golang:<ver>` собирает бинарник
   - runtime стадия на `alpine` (или `distroless`) содержит только бинарник

2) **кэширование модулей**:
   - сначала `COPY go.mod go.sum ./` + `RUN go mod download`
   - потом `COPY internal cmd ...` и `go build`
   Это резко ускоряет повторные сборки.

3) **CA certificates** в runtime:
   - нужны для HTTPS запросов и некоторых клиентов (AWS SDK/HTTP, и т.п.)

4) `CGO_ENABLED=0`:
   - делает бинарник проще и переносимее (статичнее)
   - но если библиотека требует CGO — придётся включить

---

# 4) Мини-словарь: что значит `host:container:ro`

Пример:

```yaml
- ./docker/turn/turnserver.conf:/etc/coturn/turnserver.conf:ro
```

- `./docker/turn/turnserver.conf` — файл на вашей машине (рядом с compose)
- `/etc/coturn/turnserver.conf` — путь внутри контейнера
- `:ro` — read-only (контейнер не может изменять файл)

---

# 5) Рекомендация по структуре документации в репозитории

Чтобы проект был “самодокументируемый”, обычно удобно держать:

```
docs/
  architecture.md
  configs/
    rtmp-nginx-rtmp.md
    coturn-turn.md
    srs-webrtc.md
  runbooks/
    local-dev.md
    troubleshooting.md
```

И в корневом README ссылку на эти файлы.

---

Если хотите, я могу:
- помочь оформить `docs/architecture.md` (с диаграммой потоков и портов),
- добавить “runbook” под Windows (PowerShell команды, типовые грабли),
- и дать чек-лист production-hardening для RTMP/TURN.
