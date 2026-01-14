# Troubleshooting (частые проблемы)

## 1) Docker Compose пишет: `the attribute version is obsolete`

Это предупреждение Docker Compose v2: поле `version:` в compose файлах больше не нужно.

Решение:
- можно просто удалить `version: "..."` из `docker-compose.yml`.

---

## 2) RTMP контейнер падает с ошибкой про read-only nginx.conf

Симптом (пример):
- `/bin/sh: can't create /etc/nginx/nginx.conf: Read-only file system`

Причина:
- образ `alfg/nginx-rtmp` при старте может пытаться сгенерировать `/etc/nginx/nginx.conf`
  из шаблона `/etc/nginx/nginx.conf.template`.
- если вы примонтировали `nginx.conf` прямо в `/etc/nginx/nginx.conf:ro`, файл становится read-only,
  а entrypoint пытается его перезаписать.

Решения:
1) Монтировать ваш конфиг как `/etc/nginx/nginx.conf.template:ro` (рекомендуется).
2) Или переопределить `command/entrypoint`, чтобы nginx не генерировал конфиг.

---

## 3) Kafka падает с `NodeExistsException` (Zookeeper: /brokers/ids/1)

Симптом:
- Kafka не стартует, в логах:
  - `node already exists and owner ... does not match current session`
  - `KeeperException$NodeExistsException`

Причина:
- в Zookeeper осталась “эпемерная” запись брокера с тем же `broker.id`,
  а новая сессия пытается создать такую же.

Решения:
- Самый простой для dev: полностью удалить volumes Kafka/ZK:

```bash
docker compose down -v
docker compose up -d
```

- Или удалить конкретный znode вручную (через zkCli внутри zookeeper контейнера),
  но в dev это обычно не стоит времени.

Профилактика:
- не меняйте `broker.id` “вокруг” одного и того же volume,
- или используйте отдельные volumes на разные окружения.

---

## 4) state-store не может подключиться к Postgres: connection refused

Симптом:
- `postgres ping ... connect: connection refused`

Причины:
- Postgres ещё не поднялся,
- неверный DSN,
- сервис стартовал раньше Postgres.

Решения:
- убедиться, что у Postgres есть `healthcheck`, а у state-store `depends_on` с условием `service_healthy`.
- посмотреть `docker compose ps` и статус Postgres: должен быть `(healthy)`.

---

## 5) WebRTC не соединяется (ICE failed)

Типовые причины:

- неверный `CANDIDATE` у SRS (он отдаёт клиенту IP, который недоступен извне)
- закрыты UDP порты (NAT/firewall)
- TURN не настроен или неправильно указан в клиенте

Диагностика:
- открыть devtools в браузере и посмотреть ICE candidates / stats
- проверить, что TURN слушает 3478 UDP/TCP

Решения:
- локально: `CANDIDATE=127.0.0.1`
- в облаке: `CANDIDATE=<public_ip_or_dns>`
- включить TURN в настройках клиента и убедиться, что порт доступен.

---

## 6) HLS “не обновляется”, плейлист завис

Причины:
- воркер не пишет сегменты (упал пайплайн),
- HLS сервер кеширует (неправильные заголовки),
- слишком большой `hls_list_size` или редкие сегменты.

Решения:
- проверить `./out/hls/<stream>/`
- посмотреть логи воркера
- уменьшить segment duration (например до 2 секунд) и list size (6–10) для dev.

---

## 7) Нехватка ресурсов

Если одновременно запускать много стримов, упрётесь в CPU.

Решения:
- масштабировать воркеры
- уменьшить разрешение/битрейт
- перейти на GPU

