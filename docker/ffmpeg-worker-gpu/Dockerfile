# docker/ffmpeg-worker-gpu/Dockerfile
#
# Processing Worker (FFmpeg) with NVIDIA NVENC/NVDEC.
# Runtime base image provides ffmpeg built with NVIDIA support.

FROM golang:1.24-bullseye AS build
WORKDIR /src

# deps
COPY go.mod go.sum ./
RUN go mod download

# sources
COPY cmd ./cmd
COPY internal ./internal

# IMPORTANT: build correct command path
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags "-s -w" \
    -o /out/processing-worker-ffmpeg ./cmd/processing-worker-ffmpeg


# -------- Runtime --------
FROM jrottenberg/ffmpeg:6.1-nvidia
WORKDIR /app

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata fonts-dejavu-core \
 && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/processing-worker-ffmpeg /usr/local/bin/processing-worker-ffmpeg

EXPOSE 8091
ENTRYPOINT ["/usr/local/bin/processing-worker-ffmpeg"]
CMD ["--addr=:8091"]
