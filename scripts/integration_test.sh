
#!/usr/bin/env bash
set -euo pipefail

STREAM_NAME="${1:-test}"
DURATION="${2:-15}"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${ROOT_DIR}/out/${STREAM_NAME}"

cleanup() {
  echo "Stopping docker compose..."
  (cd "${ROOT_DIR}" && docker compose down -v) >/dev/null 2>&1 || true
}
trap cleanup EXIT

rm -rf "${OUT_DIR}"

echo "Starting stack..."
(cd "${ROOT_DIR}" && docker compose up -d --build)

echo "Waiting for ingest-gateway health..."
for i in {1..30}; do
  if curl -fsS "http://localhost:8080/healthz" >/dev/null; then
    break
  fi
  sleep 1
done

echo "Waiting for state-store health..."
for i in {1..30}; do
  if curl -fsS "http://localhost:8100/healthz" >/dev/null; then
    break
  fi
  sleep 1
done

echo "Waiting for Postgres ready..."
for i in {1..30}; do
  if docker exec postgres pg_isready -U streaming >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

echo "Waiting for ClickHouse ready..."
for i in {1..30}; do
  if docker exec clickhouse clickhouse-client --query "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

echo "Publishing test stream..."
"${ROOT_DIR}/scripts/publish_test.sh" "${STREAM_NAME}" "${DURATION}" &

echo "Waiting for outputs..."
FF_PLAYLIST="${OUT_DIR}/ffmpeg/hls/index.m3u8"
GST_PLAYLIST="${OUT_DIR}/gstreamer/hls/index.m3u8"

for i in {1..40}; do
  if [[ -f "${FF_PLAYLIST}" && -f "${GST_PLAYLIST}" ]]; then
    break
  fi
  sleep 1
done

echo "Waiting for Postgres session row..."
for i in {1..30}; do
  STATUS="$(docker exec postgres psql -U streaming -d streaming -tAc "SELECT status FROM stream_sessions WHERE stream_id='${STREAM_NAME}'" 2>/dev/null | tr -d '[:space:]')"
  if [[ "${STATUS}" == "running" || "${STATUS}" == "unknown" ]]; then
    echo "Postgres session status=${STATUS}"
    break
  fi
  sleep 1
done

echo "Waiting for ClickHouse stream.start event..."
for i in {1..30}; do
  CNT="$(docker exec clickhouse clickhouse-client --query "SELECT count() FROM streaming.events WHERE stream_id='${STREAM_NAME}' AND event_type='stream.start'" 2>/dev/null | tr -d '[:space:]')"
  if [[ "${CNT}" != "" && "${CNT}" != "0" ]]; then
    echo "ClickHouse events stream.start count=${CNT}"
    break
  fi
  sleep 1
done

if [[ ! -f "${FF_PLAYLIST}" ]]; then
  echo "FFmpeg playlist not found: ${FF_PLAYLIST}" >&2
  echo "FFmpeg worker logs:" >&2
  docker logs ffmpeg-worker --tail 200 >&2 || true
  exit 1
fi
if [[ ! -f "${GST_PLAYLIST}" ]]; then
  echo "GStreamer playlist not found: ${GST_PLAYLIST}" >&2
  echo "GStreamer worker logs:" >&2
  docker logs gstreamer-worker --tail 200 >&2 || true
  exit 1
fi

echo "Checking active playlist via HLS server..."
curl -fsS "http://localhost:8088/hls/${STREAM_NAME}/active/index.m3u8" | head -n 5

echo "Checking SRS (WebRTC gateway) receives processed RTMP (smoke via HTTP-FLV)..."
# SRS also provides HTTP-FLV for quick verification that the stream is present.
FF_FLV="http://localhost:8084/live/${STREAM_NAME}_ffmpeg.flv"
GST_FLV="http://localhost:8084/live/${STREAM_NAME}_gstreamer.flv"

timeout 5s bash -c "curl -fsS '${FF_FLV}' | head -c 1024 >/dev/null" || {
  echo "SRS FFmpeg HTTP-FLV not readable: ${FF_FLV}" >&2
  docker logs srs --tail 200 >&2 || true
  exit 1
}
timeout 5s bash -c "curl -fsS '${GST_FLV}' | head -c 1024 >/dev/null" || {
  echo "SRS GStreamer HTTP-FLV not readable: ${GST_FLV}" >&2
  docker logs srs --tail 200 >&2 || true
  exit 1
}

echo "Switching active engine to FFmpeg..."
curl -fsS -X POST "http://localhost:8080/v1/sessions/${STREAM_NAME}/switch" \
  -H "Content-Type: application/json" \
  -d '{"engine":"ffmpeg"}' >/dev/null

echo "Waiting for Redis active_engine=ffmpeg..."
for i in {1..30}; do
  ENG="$(docker exec redis redis-cli GET "stream:${STREAM_NAME}:active_engine" 2>/dev/null | tr -d '\r\n')"
  if [[ "${ENG}" == "ffmpeg" ]]; then
    echo "Redis active_engine=${ENG}"
    break
  fi
  sleep 1
done

echo "Waiting for Postgres active_engine=ffmpeg..."
for i in {1..30}; do
  ENG="$(docker exec postgres psql -U streaming -d streaming -tAc "SELECT active_engine FROM stream_sessions WHERE stream_id='${STREAM_NAME}'" 2>/dev/null | tr -d '[:space:]')"
  if [[ "${ENG}" == "ffmpeg" ]]; then
    echo "Postgres active_engine=${ENG}"
    break
  fi
  sleep 1
done

ACTIVE_LINK="${OUT_DIR}/active"
if [[ ! -L "${ACTIVE_LINK}" ]]; then
  echo "Active link is not a symlink: ${ACTIVE_LINK}" >&2
  exit 1
fi

TARGET="$(readlink "${ACTIVE_LINK}")"
echo "Active symlink -> ${TARGET}"
if [[ "${TARGET}" != *"/ffmpeg/hls" ]]; then
  echo "Expected active to point to ffmpeg/hls, got ${TARGET}" >&2
  exit 1
fi

echo "Re-checking active playlist after switch..."
curl -fsS "http://localhost:8088/hls/${STREAM_NAME}/active/index.m3u8" | head -n 5

echo "Checking recording files exist..."
FF_REC="${OUT_DIR}/ffmpeg/record.mp4"
GST_REC="${OUT_DIR}/gstreamer/record.mp4"
if [[ ! -s "${FF_REC}" ]]; then
  echo "FFmpeg recording missing/empty: ${FF_REC}" >&2
  exit 1
fi
if [[ ! -s "${GST_REC}" ]]; then
  echo "GStreamer recording missing/empty: ${GST_REC}" >&2
  exit 1
fi

echo "Integration test OK."
