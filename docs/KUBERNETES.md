# Kubernetes: как переносить стенд и где масштабировать

Эта секция — **шпаргалка**, как перенести текущий docker-compose стенд в Kubernetes
(minikube/kind в dev и EKS в prod).

## 1) Мэппинг docker-compose → Kubernetes

| Docker Compose | Kubernetes аналог |
|---|---|
| service | Deployment / StatefulSet |
| volumes (bind mount) | ConfigMap / Secret / PVC / hostPath |
| ports | Service (ClusterIP/NodePort/LoadBalancer) |
| depends_on | readiness/liveness probes + initContainers (иногда) |
| restart | restartPolicy (и контроллер) |

---

## 2) Что делать с “железными” сервисами (Kafka/Postgres/ClickHouse)

### В dev (kind/minikube)

Можно поднять “как в compose”:

- Postgres → StatefulSet + PVC
- Redis → StatefulSet (или Deployment) + PVC (если нужен persistence)
- ClickHouse → StatefulSet + PVC
- Kafka/ZK → StatefulSet/Deployment + PVC

В dev это нормально, но имейте в виду:
- Kafka на одном брокере и ZK — “дев‑режим”
- при падениях возможны ручные чистки PVC

### В prod (EKS)

Рекомендуемый подход:

- Kafka → MSK (managed) или минимум 3 брокера на EKS
- Postgres → RDS
- Redis → ElastiCache
- ClickHouse → managed (или отдельный кластер)

Смысл: медиаплатформа и так сложная, лучше не тащить “тяжёлую инфраструктуру” в свой кластер.

---

## 3) Что масштабировать горизонтально

### 3.1 Воркеры

Именно воркеры — основной потребитель CPU/GPU.

- `ffmpeg-worker` и `gstreamer-worker` должны быть **Deployment**’ами.
- Каждая реплика — consumer команд из своего topic.
- Масштабирование:
  - вручную `kubectl scale deployment ...`
  - автоматически HPA (по CPU/GPU/кастомным метрикам)

### 3.2 Orchestrator / ingest-gateway / state-store

Обычно можно держать 2–3 реплики (для отказоустойчивости), но нужно:

- либо включить sticky‑logic через Redis (distributed locks),
- либо сделать идемпотентность событий.

---

## 4) Особенности сетевых протоколов (RTMP/WebRTC)

### 4.1 RTMP (TCP/1935)

В Kubernetes обычно:
- Service типа `LoadBalancer` (в облаке) или `NodePort` (в локалке),
- Ingress **не подходит** для 1935.

### 4.2 WebRTC (UDP)

SRS и TURN требуют UDP.

В Kubernetes:
- `Service` может публиковать UDP порты,
- но Ingress чаще не умеет UDP (зависит от ingress controller).

В проде обычно:
- `LoadBalancer` с UDP (например, NLB в AWS),
- отдельные IP/ports для TURN/SRS.

---

## 5) Конфиги: ConfigMap/Secret

Файлы из `docker/*/*.conf` в k8s обычно превращаются в:

- ConfigMap (если не секрет)
- Secret (если пароль/ключ)

Примеры:
- `docker/rtmp/nginx.conf` → ConfigMap → mount в `/etc/nginx/nginx.conf`
- `docker/turn/turnserver.conf` → ConfigMap/Secret
- DB пароли → Secret
- AWS ключи → Secret (в dev), а в prod лучше IRSA/roles.

---

## 6) Выходные файлы (HLS/recording)

В compose это `./out`.

В k8s варианты:
- dev: `hostPath` (на node), быстро и просто
- prod: лучше **не хранить HLS сегменты на диске pod’а**:
  - писать в S3 совместимое хранилище,
  - или использовать MediaPackage как origin,
  - или иметь shared PV (EFS) — но это тоже компромисс по стоимости/задержке.

---

## 7) Рекомендуемая структура манифестов

```
k8s/
  00-namespace.yaml
  10-configmaps/
     rtmp-nginx.conf.yaml
     turnserver.conf.yaml
     srs.conf.yaml
     ...
  20-infra/
     postgres.yaml
     redis.yaml
     clickhouse.yaml
     kafka.yaml
     ...
  30-app/
     ingest-gateway.yaml
     orchestrator.yaml
     state-store.yaml
     ffmpeg-worker.yaml
     gstreamer-worker.yaml
     rtmp.yaml
     srs.yaml
     turn.yaml
     hls-server.yaml
  40-observability/
     prometheus.yaml
     loki.yaml
     promtail.yaml
     grafana.yaml
  50-hpa/
     workers-hpa.yaml
```

---

## 8) Где чаще всего нужно править в k8s

- ресурсы (`resources.requests/limits`) воркеров
- affinity/taints для GPU‑узлов
- Service type и порты для RTMP/WebRTC/TURN
- storage (PVC/hostPath/EFS/S3)
- secrets и IAM роли (AWS)

