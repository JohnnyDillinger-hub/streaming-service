FROM golang:1.24 AS builder

WORKDIR /src
COPY go.mod ./
COPY internal ./internal
COPY cmd ./cmd

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o /out/orchestrator ./cmd/orchestrator

# Runtime image with AWS CLI already installed (for MediaLive control in AWS mode).
# If you don't need AWS control (local dev), you can replace this stage with alpine.
FROM amazon/aws-cli:2.15.0

COPY --from=builder /out/orchestrator /usr/local/bin/orchestrator

EXPOSE 8099

ENTRYPOINT ["/usr/local/bin/orchestrator"]