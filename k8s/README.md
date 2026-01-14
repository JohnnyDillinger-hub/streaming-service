# Kubernetes (local dev)

Эти манифесты — "стартовый" dev-набор, чтобы:
1) развернуть control-plane (Kafka + Kafka REST Proxy),
2) запустить ingest/orchestrator/workers,
3) подключить мониторинг (Prometheus + Grafana + Loki),
4) продемонстрировать масштабирование (HPA).

> Для production на AWS лучше перейти на EKS + managed Kafka (MSK) или Strimzi, а также хранить артефакты не на emptyDir, а в S3/EFS.

## 1) Сборка Docker-образов

Манифесты ожидают такие имена образов:

* `local-streaming/ingest-gateway:dev`
* `local-streaming/orchestrator:dev`
* `local-streaming/ffmpeg-worker:dev`
* `local-streaming/gstreamer-worker:dev`

Пример:

```bash
docker build -t local-streaming/ingest-gateway:dev -f docker/ingest-gateway/Dockerfile .
docker build -t local-streaming/orchestrator:dev -f docker/orchestrator/Dockerfile .
docker build -t local-streaming/ffmpeg-worker:dev -f docker/ffmpeg-worker/Dockerfile .
docker build -t local-streaming/gstreamer-worker:dev -f docker/gstreamer-worker/Dockerfile .
```

Если вы используете `kind`, нужно загрузить образы в кластер:

```bash
kind load docker-image local-streaming/ingest-gateway:dev
kind load docker-image local-streaming/orchestrator:dev
kind load docker-image local-streaming/ffmpeg-worker:dev
kind load docker-image local-streaming/gstreamer-worker:dev
```

## 2) Деплой

```bash
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/10-kafka.yaml
kubectl apply -f k8s/20-apps.yaml
kubectl apply -f k8s/30-monitoring.yaml
kubectl apply -f k8s/40-hpa.yaml
```

## 3) Доступ к Grafana / Prometheus

По умолчанию сервисы в манифестах — `NodePort`. Для локалки чаще всего проще:

```bash
kubectl -n streaming port-forward svc/grafana 3000:3000
kubectl -n streaming port-forward svc/prometheus 9090:9090
kubectl -n streaming port-forward svc/loki 3100:3100
```

Grafana будет на `http://localhost:3000`.

## 4) HPA

HPA на CPU требует установленного `metrics-server` в вашем кластере.
Проверить:

```bash
kubectl get apiservices | grep metrics
```

Смотреть текущее состояние:

```bash
kubectl -n streaming get hpa
kubectl -n streaming top pods
```
