# Конфиги и что они дают

В этом проекте часть поведения определяется “внешними” конфигами (nginx-rtmp, TURN и т.д.).
Ниже — подробный разбор того, что именно делает каждый конфиг и где обычно правят.

---

## 1) `docker/rtmp/nginx.conf` — nginx-rtmp (RTMP ingest + webhooks + stats)

### 1.1 Полный файл

```nginx

worker_processes  auto;
events { worker_connections  1024; }

rtmp {
    server {
        listen 1935;
        chunk_size 4096;

        application live {
            live on;
            record off;

            # Notify ingest-gateway when publishing starts/stops.
            on_publish http://ingest-gateway:8080/v1/hooks/on_publish;
            on_publish_done http://ingest-gateway:8080/v1/hooks/on_publish_done;

            # Optional: allow players to pull RTMP if needed
            # (rtmp play is enabled by default when live on)
        }
    }
}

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

### 1.2 Разбор по блокам

#### `worker_processes  auto;`

- Автоматически выбирает количество worker’ов nginx (обычно = количеству CPU).
- Для dev можно оставить так. Для прод‑тюнинга иногда фиксируют значение.

#### `events { worker_connections  1024; }`

- Максимальное количество одновременных соединений на один worker.
- Для RTMP ingest обычно не является узким местом в dev.

#### Блок `rtmp { ... }`

Это конфигурация **RTMP модуля**.

##### `server { listen 1935; chunk_size 4096; ... }`

- `listen 1935;` — RTMP порт (стандартный для RTMP ingest).
- `chunk_size 4096;` — размер RTMP chunk’ов. Влияет на latency/накладные расходы.
  - 4096 — распространённое значение по умолчанию.

##### `application live { ... }`

**app name** = `live`. Это часть URL, в который пушит OBS:

- OBS Server: `rtmp://localhost:1935/live`
- OBS Stream Key: `game-001`
- Итоговый RTMP publish URL: `rtmp://localhost:1935/live/game-001`

Внутри приложения:

- `live on;`
  - включает режим live стрима (публикация/подписка).

- `record off;`
  - выключает встроенную запись nginx-rtmp.
  - В этом проекте запись (если нужна) делается воркерами (FFmpeg/GStreamer), а не nginx’ом.

- `on_publish http://ingest-gateway:8080/v1/hooks/on_publish;`
  - **webhook**: вызывается, когда кто-то публикует стрим (OBS начал стримить).
  - Здесь мы зовём сервис `ingest-gateway`, чтобы он:
    - валидировал событие,
    - сформировал message в Kafka `stream.requests`,
    - инициировал дальнейшую обработку.

- `on_publish_done http://ingest-gateway:8080/v1/hooks/on_publish_done;`
  - webhook: вызывается, когда публикация закончилась (OBS остановил стрим / отвалился).

> Если вы меняете порты/пути ingest-gateway — не забудьте обновить URL здесь.

#### Блок `http { server { listen 8080; ... }}`

Это отдельный **HTTP сервер** nginx внутри контейнера, используемый для stats/control.

##### `listen 8080;`

- внутри контейнера stats доступны на 8080
- наружу в compose обычно пробрасывают на другой порт (например 8083), чтобы не конфликтовать.

##### `location /stat { rtmp_stat all; rtmp_stat_stylesheet stat.xsl; }`

- `rtmp_stat all;` — генерирует XML со статусом RTMP:
  - какие streams публикуются,
  - есть ли подписчики,
  - какие bitrate/bytes и т.п.
- `rtmp_stat_stylesheet stat.xsl;` — прикручивает XSL, чтобы удобно смотреть в браузере.

Открывается так:
- `http://localhost:8083/stat` (если `8083:8080` в compose)

##### `location /stat.xsl { root /usr/share/nginx/html; }`

- отдаёт XSL файл, который уже лежит внутри образа.

##### `location /control { rtmp_control all; }`

- `rtmp_control` даёт возможность “управлять” RTMP через HTTP:
  - например, принудительно закрыть стрим/клиента.
- **В продакшене обязательно ограничить доступ** (basic auth / allowlist / вообще выключить),
  иначе это потенциальная дырка.

---

## 2) `docker/turn/turnserver.conf` — coturn (TURN/STUN)

### 2.1 Полный файл

```conf
# coturn (TURN/STUN) - local dev config
#
# Exposes STUN/TURN at 3478 (UDP/TCP).
# For production:
#  - Use TLS (5349) + proper certs
#  - Prefer long-term credentials with auth-secret
#  - Restrict peers / networks

listening-port=3478
fingerprint
lt-cred-mech

# Static dev credentials (DO NOT use in production)
user=webrtc:webrtc
realm=local

# Reduce attack surface
no-cli
no-multicast-peers
no-loopback-peers

# Logging
verbose
log-file=stdout
```

### 2.2 Разбор директив

- `listening-port=3478`
  - стандартный порт TURN/STUN.

- `fingerprint`
  - добавляет fingerprint атрибут в STUN сообщениях.
  - обычно включают (совместимость/безопасность).

- `lt-cred-mech`
  - включает long-term credentials механизм.
  - это режим “логин/пароль”, где сервер выдаёт nonce/realm и ожидает корректный digest.

- `user=webrtc:webrtc`
  - статический пользователь для dev.
  - **в проде** так нельзя: используйте динамические креды или секрет.

- `realm=local`
  - realm участвует в механизме nonce/digest.
  - в проде ставьте доменное имя (например `turn.example.com`) или “смысловой” realm.

- `no-cli`
  - отключает CLI интерфейс в контейнере.
  - уменьшает поверхность атаки.

### 2.3 Как правильно делать credentials в проде

В продакшене часто используют TURN REST API схему:
- серверу задают `static-auth-secret`
- клиент получает временные креды (username = timestamp, password = HMAC(secret, username))

Плюсы:
- не нужно хранить постоянные логины/пароли,
- креды живут ограниченное время,
- проще интегрировать в backend.

---

## 3) `docker/srs/srs.conf` — SRS (WebRTC edge)

Файл не приведён целиком в этой документации, потому что его содержимое может сильно отличаться,
но основные точки правки:

- какие приложения RTMP/WebRTC разрешены,
- какие порты слушать,
- ICE candidate (часто задаётся env переменной `CANDIDATE` в compose),
- включение/выключение demo UI.

**Частая ошибка:** неверный `CANDIDATE` → WebRTC не соединяется у клиентов из внешней сети.

---

## 4) `docker/hls-server/nginx.conf` — раздача HLS

Это “обычный” nginx, который:

- отдаёт статические файлы из `/srv/out`,
- правильно выставляет `Content-Type` для `.m3u8` и `.ts`,
- в dev обычно выключают кеширование (или ставят маленький TTL).

Точки правки:
- CORS (если проигрывание из другого домена),
- кеширование (для CDN),
- gzip/brotli (обычно не для ts, но для m3u8 может).

---

## 5) monitoring конфиги

### 5.1 `docker/monitoring/prometheus/prometheus.yml`

Обычно в нём задаются:
- targets на `ingest-gateway`, `orchestrator`, `state-store`, воркеров
- targets на инфраструктуру (Kafka/JVM exporter, Postgres exporter) — если добавлены.

Если вы меняете порт/путь `/metrics`, обновляйте этот файл.

### 5.2 `docker/monitoring/loki/loki-config.yml`

Настройки хранения логов и retention.

### 5.3 `docker/monitoring/promtail/promtail-config.yml`

Promtail должен видеть docker logs (часто через `/var/run/docker.sock`).

### 5.4 Grafana provisioning

В dev обычно:
- datasource Prometheus
- datasource Loki
- дашборды

---

## 6) DB init конфиги

### 6.1 `docker/db/postgres/init.sql`

Содержит DDL (таблицы/индексы). Точки правки:
- добавление таблиц под турниры/игры/пользователей,
- миграции (в проде лучше через миграционный тул, а не init.sql).

### 6.2 `docker/db/clickhouse/init.sql`

DDL для событий/аналитики. Точки правки:
- retention,
- партиционирование,
- материализованные представления для агрегаций.

---

## 7) Что означает volume mount вида `./file:/path/in/container:ro`

Пример из compose:

```yaml
- ./docker/rtmp/nginx.conf:/etc/nginx/nginx.conf.template:ro
```

Это значит:
- берём файл **на хосте** `./docker/rtmp/nginx.conf`
- монтируем его **в контейнер** по пути `/etc/nginx/nginx.conf.template`
- `:ro` = read-only (контейнер может только читать)

### 7.1 Почему иногда монтируют именно `nginx.conf.template`

Некоторые образы (например `alfg/nginx-rtmp`) на старте делают:

1) берут `/etc/nginx/nginx.conf.template`
2) подставляют переменные окружения (`envsubst`)
3) генерируют `/etc/nginx/nginx.conf`

Если вы примонтировали файл сразу в `/etc/nginx/nginx.conf:ro`,
а entrypoint пытается его перезаписать — получите ошибку “Read-only file system”.

Решения:
- монтировать как `nginx.conf.template` (как в примере),
- или переопределить `command/entrypoint`, чтобы nginx не пытался генерировать конфиг.

