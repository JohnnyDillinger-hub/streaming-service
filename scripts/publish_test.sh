
#!/usr/bin/env bash
set -euo pipefail

STREAM_NAME="${1:-test}"
DURATION="${2:-15}"
RTMP_URL="${3:-rtmp://localhost:1935/live/${STREAM_NAME}}"

if ! command -v ffmpeg >/dev/null 2>&1; then
  echo "ffmpeg not found in PATH. Install ffmpeg or run publisher inside a container." >&2
  exit 1
fi

echo "Publishing ${DURATION}s test stream to ${RTMP_URL}"
ffmpeg -hide_banner -loglevel warning \
  -re -f lavfi -i "testsrc=size=1280x720:rate=30" \
  -re -f lavfi -i "sine=frequency=1000:sample_rate=48000" \
  -t "${DURATION}" \
  -c:v libx264 -preset ultrafast -tune zerolatency -pix_fmt yuv420p \
  -g 60 -keyint_min 60 -sc_threshold 0 \
  -c:a aac -b:a 128k -ar 48000 \
  -f flv "${RTMP_URL}"
echo "Publish finished."
