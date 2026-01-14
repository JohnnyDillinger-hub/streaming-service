FROM golang:1.24 AS builder

WORKDIR /src
COPY go.mod go.sum ./
COPY internal ./internal
COPY cmd ./cmd

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o /out/state-store ./cmd/state-store

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/state-store /usr/local/bin/state-store

EXPOSE 8100

ENTRYPOINT ["/usr/local/bin/state-store"]
