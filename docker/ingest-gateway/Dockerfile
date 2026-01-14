
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY internal ./internal
COPY cmd ./cmd
RUN go build -o /out/ingest-gateway ./cmd/ingest-gateway

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /out/ingest-gateway /usr/local/bin/ingest-gateway
ENTRYPOINT ["/usr/local/bin/ingest-gateway"]
