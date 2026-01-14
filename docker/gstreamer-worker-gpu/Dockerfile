# docker/gstreamer-worker-gpu/Dockerfile
#
# Processing Worker (GStreamer).
# NOTE: nvcodec elements (nvh264enc/nvh264dec) availability depends on distro packages.
# If nv* elements are not available, worker will fall back to software (x264enc).

FROM golang:1.24-bullseye AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

# IMPORTANT: build correct command path
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags "-s -w" \
    -o /out/processing-worker-gstreamer ./cmd/processing-worker-gstreamer


# -------- Runtime --------
FROM ubuntu:24.04
WORKDIR /app
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    gstreamer1.0-tools \
    gstreamer1.0-plugins-base \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    libpango-1.0-0 \
    libcairo2 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/processing-worker-gstreamer /usr/local/bin/processing-worker-gstreamer

EXPOSE 8092
ENTRYPOINT ["/usr/local/bin/processing-worker-gstreamer"]
CMD ["--addr=:8092"]
