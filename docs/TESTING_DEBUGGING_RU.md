# Тестирование и дебаг local_streaming (Docker)

> Этот документ дополняет общую документацию по сервисам/конфигам и отвечает на вопросы:
> - как проверить развернутый стек целиком (smoke / E2E);
> - как тестировать узлы по отдельности;
> - как запускать и проверять поток из OBS;
> - где искать логи/артефакты и как отлаживать проблемы.

## 0) Базовые адреса (по умолчанию из docker-compose)

- RTMP ingest (для OBS/FFmpeg): `rtmp://localhost:1935/live/<stream_key>`
- RTMP stats (nginx-rtmp): `http://localhost:8083/stat`  
- Ingest Gateway (хуки): `http://localhost:8080/v1/hooks/...`
- HLS server (раздача сегментов): `http://localhost:8088/`
- Kafka REST Proxy: `http://localhost:8082/`
- Kafka UI: `http://localhost:8089/`
- Orchestrator: `http://localhost:8099/`
- FFmpeg worker: `http://localhost:8091/`
- GStreamer worker: `http://localhost:8092/`
- State-store: `http://localhost:8100/`
- Grafana: `http://localhost:3000/`
- Prometheus: `http://localhost:9090/`
- Loki: `http://localhost:3100/`
- SRS (WebRTC/RTMP): `http://localhost:8084/` (demo/console), API: `http://localhost:1985/`
- TURN (coturn): `turn:localhost:3478` (UDP/TCP)

## 1) Smoke test (проверка, что “всё живо”)

### 1.1 Поднять стек
CPU вариант:
```powershell
docker compose up -d --build
docker compose ps
```

GPU вариант (если у вас NVIDIA + настроен Docker GPU runtime):
```powershell
docker compose -f docker-compose.gpu.yml up -d --build
docker compose -f docker-compose.gpu.yml ps
```

### 1.2 Проверить, что UI и базовые сервисы доступны
Открыть в браузере:
- Kafka UI: http://localhost:8089/
- Grafana: http://localhost:3000/
- Prometheus: http://localhost:9090/
- RTMP stats: http://localhost:8083/stat

Проверить “быстрыми” запросами:
```powershell
curl.exe -sS http://localhost:3100/ready
curl.exe -sS http://localhost:8123/ping
```

> Если какой-то контейнер в `Exited`, сразу смотрите логи:
```powershell
docker compose logs --tail 200 <service>
```

## 2) E2E тест с OBS (RTMP -> обработка -> HLS/WebRTC)

### 2.1 Настройка OBS
1) **Settings → Stream**
2) Service: **Custom**
3) Server: `rtmp://localhost:1935/live`
4) Stream Key: например `test` или `camera1`

Нажмите **Start Streaming**.

### 2.2 Проверка, что RTMP поток реально опубликован
Откройте страницу stats: `http://localhost:8083/stat`  
Там должен появиться `application=live` и `stream=test` (или ваш ключ).

### 2.3 Проверка, что дальше пошла оркестрация
В параллельных терминалах:
```powershell
docker compose logs -f ingest-gateway
docker compose logs -f orchestrator
docker compose logs -f gstreamer-worker
docker compose logs -f ffmpeg-worker
```

Ожидаемый признак: ingest-gateway должен получить on_publish, orchestrator — создать job, worker — стартовать pipeline.

### 2.4 Где искать HLS
На хосте ищите плейлист:
```powershell
Get-ChildItem -Recurse -Filter index.m3u8 .\out
Get-ChildItem -Recurse -Filter *.m3u8 .\out
```

Дальше:
- если `hls-server` настроен как `root /srv/out`, то URL соответствует относительному пути от `./out`.
  Например, файл `./out/<jobId>/hls/index.m3u8` будет доступен как:  
  `http://localhost:8088/<jobId>/hls/index.m3u8`

Если не уверены, как именно настроен nginx:
```powershell
docker compose exec hls-server sh -lc "nginx -T | sed -n '1,200p'"
docker compose exec hls-server sh -lc "ls -R /srv/out | head"
```

### 2.5 Проигрывание HLS
- VLC → Media → Open Network Stream → вставьте URL `.m3u8`
- или Chrome/Firefox через тестовую html-страницу с hls.js (для dev).

### 2.6 Проверка записи (record.mp4)
Остановите стрим в OBS → подождите 2–5 секунд → проверьте:
```powershell
Get-ChildItem -Recurse -Filter record.mp4 .\out
```

## 3) Тестирование по отдельности (по компонентам)

Ниже “минимальные” проверки, которые быстро говорят “оно вообще работает”.

### 3.1 Postgres
```powershell
docker compose exec postgres psql -U streaming -d streaming -c "select 1;"
```

### 3.2 Redis
```powershell
docker compose exec redis redis-cli ping
```

### 3.3 ClickHouse
```powershell
curl.exe -sS "http://localhost:8123/?query=SELECT%201"
```

### 3.4 Kafka / Kafka REST / Kafka UI
- Kafka UI: http://localhost:8089/ — проверьте, что кластер виден.
- Kafka REST: попробуйте получить список топиков (зависит от конфигурации REST Proxy).

Если Kafka падает с `NodeExistsException` (ZK `/brokers/ids/1`), в dev проще всего:
```powershell
docker compose down -v
docker compose up -d
```
(сотрёт данные kafka/zookeeper и снимет “залипшие” сессии).

### 3.5 RTMP (без OBS)
Можно сгенерировать тестовый поток FFmpeg-ом из контейнера (если ffmpeg есть внутри):
```powershell
docker compose exec -T ffmpeg-worker sh -lc "ffmpeg -re -f lavfi -i testsrc2=size=1280x720:rate=30 -f lavfi -i sine=frequency=1000:sample_rate=48000 -c:v libx264 -preset veryfast -tune zerolatency -g 60 -c:a aac -b:a 128k -f flv rtmp://rtmp:1935/live/test"
```

### 3.6 Ingest Gateway (хуки) без RTMP
Так как nginx-rtmp настроен на `notify_method get`, хуки — это GET запросы.
Можно имитировать:
```powershell
curl.exe -v "http://localhost:8080/v1/hooks/on_publish?app=live&name=test"
curl.exe -v "http://localhost:8080/v1/hooks/on_publish_done?app=live&name=test"
```

### 3.7 Workers (ffmpeg-worker / gstreamer-worker)
Workers поднимают HTTP порт (8091/8092). Даже если вы не знаете маршруты — это быстро покажет, “живой” ли процесс:
```powershell
curl.exe -v http://localhost:8091/
curl.exe -v http://localhost:8092/
```

Если воркер “вроде жив”, но артефактов HLS нет — смотрите job-логи в `./out/...` (см. раздел 4).

### 3.8 SRS + TURN (WebRTC)
SRS обычно имеет demo UI на 8084 — проверьте страницу и логи контейнера:
```powershell
docker compose logs --tail 200 srs
docker compose logs --tail 200 turn
```

Если WebRTC не работает между разными машинами/сети — первым делом проверьте значение `CANDIDATE` (оно должно быть реальным IP/hostname, доступным клиенту).

## 4) Дебаг: где искать правду, если “не работает”

### 4.1 Быстрый чек-лист по цепочке
1) **OBS/FFmpeg → RTMP**  
   - есть ли поток на `http://localhost:8083/stat`?
   - логи `rtmp`

2) **RTMP → ingest-gateway (hooks)**  
   - логи `ingest-gateway` (должен быть запрос на on_publish)
   - nginx.conf: on_publish/on_publish_done

3) **ingest-gateway → Kafka REST → topic stream.requests**  
   - Kafka UI: топик `stream.requests`, новые сообщения
   - логи `kafka-rest`, `kafka`

4) **orchestrator → worker.commands.* → worker**  
   - Kafka UI: команды в `worker.commands.gstreamer`/`worker.commands.ffmpeg`
   - логи orchestrator + worker

5) **worker → out/**  
   - появились ли `./out/<job>/hls/index.m3u8` и `seg_*.ts`?
   - появились ли `record.mp4` после остановки?

6) **hls-server → клиент**  
   - `docker compose exec hls-server ls -R /srv/out`
   - `curl http://localhost:8088/<path>/index.m3u8`

### 4.2 Логи pipeline (самое полезное)
Worker пишет stdout/stderr каждого pipeline в файлы внутри output-директории job’а, например:
- `.../hls/gst_hls.stdout.log`
- `.../hls/gst_hls.stderr.log`
- `.../record.stdout.log`, `.../record.stderr.log`
- `.../rtmp_out.stdout.log`, `.../rtmp_out.stderr.log`

Поэтому при проблемах “не генерится HLS/record” почти всегда надо начать с просмотра этих файлов.

### 4.3 Полезные docker-команды
- Следить за логами:
  ```powershell
  docker compose logs -f <service>
  ```
- Зайти внутрь контейнера:
  ```powershell
  docker compose exec <service> sh
  ```
- Посмотреть переменные окружения:
  ```powershell
  docker compose exec <service> sh -lc "env | sort"
  ```
- Проверить сеть/доступность другого сервиса внутри compose network:
  ```powershell
  docker compose exec ingest-gateway sh -lc "wget -qO- http://kafka-rest:8082/ || true"
  ```

## 5) Отладка “по-взрослому” (IDE / Go / Delve)
Если нужно дебажить Go-сервис пошагово:
1) Поднимите инфраструктуру (kafka, postgres, redis, clickhouse) через docker compose.
2) Остановите только нужный сервис в compose (`docker compose stop ingest-gateway`).
3) Запустите его локально из IDE/терминала, но:
   - либо поменяйте nginx.conf так, чтобы RTMP hooks ходили на `host.docker.internal:8080`
   - либо пробросьте порт/используйте `--network` и т.п.

Для полноценного remote-debug внутри контейнера обычно используют `dlv` (delve) + проброс порта (это удобно вынести в отдельный `docker-compose.debug.yml`).

---

Если хочешь — могу оформить это как `docs/TESTING_DEBUGGING_RU.md` под ваш репозиторий и добавить “troubleshooting” раздел с типовыми ошибками для каждого сервиса.
