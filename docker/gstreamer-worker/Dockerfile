
FROM golang:1.24-bullseye AS build
WORKDIR /src
COPY go.mod ./
COPY internal ./internal
COPY cmd ./cmd
RUN go build -o /out/processing-worker-gstreamer ./cmd/processing-worker-gstreamer

FROM debian:bullseye-slim
RUN apt-get update && apt-get install -y \
    gstreamer1.0-tools \
    gstreamer1.0-plugins-base \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    libpango-1.0-0 \
    libcairo2 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=build /out/processing-worker-gstreamer /usr/local/bin/processing-worker-gstreamer
ENV GST_LAUNCH_BIN=gst-launch-1.0
EXPOSE 8092
ENTRYPOINT ["/usr/local/bin/processing-worker-gstreamer"]
