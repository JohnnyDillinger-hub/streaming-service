# Production checklist (что обязательно перед продом)

## 1) Безопасность и доступ

- [ ] Включить TLS для всех HTTP API.
- [ ] Добавить авторизацию:
  - ingest API (чтобы никто не “поднял стрим” без ключа),
  - orchestrator/state-store API (админка),
  - Kafka REST (или вообще убрать наружу).
- [ ] Секреты хранить в Secret Manager (AWS Secrets Manager) или K8s Secrets + external secrets.
- [ ] Ограничить сеть (Security Groups / NetworkPolicies):
  - Kafka/ZK/DB только внутри VPC/кластера,
  - наружу только нужные edge порты (RTMP ingest, HLS CDN, WebRTC/TURN).

## 2) Надёжность

- [ ] Репликация/HA:
  - Kafka (3+ брокера) или MSK,
  - Postgres (RDS Multi-AZ),
  - Redis (ElastiCache),
  - ClickHouse кластер/репликация.
- [ ] Оркестратор и state-store в 2+ реплики (и идемпотентность обработки событий).
- [ ] Хранилище output:
  - уйти от локального диска pod’ов,
  - использовать S3/MediaPackage origin/CDN.

## 3) Наблюдаемость

- [ ] Метрики QoS/QoE (битрейт, FPS, dropped frames, buffer health).
- [ ] Алёрты (Prometheus Alertmanager):
  - stream down,
  - worker crash loop,
  - Kafka lag,
  - заполнение диска,
  - рост ошибок.

## 4) Масштабирование

- [ ] HPA/автоскейл воркеров.
- [ ] Разделение на node pools:
  - CPU pool (ingest/orchestrator/state-store),
  - GPU pool (воркеры).
- [ ] Лимиты/квоты на игру/турнир (не давать одному матчу съесть весь кластер).

## 5) WebRTC и сеть

- [ ] TURN обязательно (часть игроков иначе не подключится).
- [ ] Правильные public candidates у SRS/TURN.
- [ ] UDP LoadBalancer (NLB) или отдельная сетка.

## 6) Юридика/политики

- [ ] Политика хранения записей (retention).
- [ ] Процедура апелляций (кто, как, где смотрит запись).
- [ ] Приватность: не логировать PII, ограничивать доступ к записям.

