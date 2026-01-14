
FROM golang:1.24-bullseye AS build
WORKDIR /src
COPY go.mod ./
COPY internal ./internal
COPY cmd ./cmd
RUN go build -o /out/processing-worker-ffmpeg ./cmd/processing-worker-ffmpeg

FROM debian:bullseye-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /out/processing-worker-ffmpeg /usr/local/bin/processing-worker-ffmpeg
ENV FFMPEG_BIN=ffmpeg
EXPOSE 8091
ENTRYPOINT ["/usr/local/bin/processing-worker-ffmpeg"]
