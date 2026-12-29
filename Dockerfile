# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/arr-nzb-proxy ./cmd/arr-nzb-proxy

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S -g 1000 proxy \
    && adduser -S -u 1000 -G proxy proxy \
    && mkdir -p /data /nzb-blackhole \
    && chown -R proxy:proxy /data /nzb-blackhole

COPY --from=builder /out/arr-nzb-proxy /usr/local/bin/arr-nzb-proxy

USER proxy
VOLUME ["/data", "/nzb-blackhole"]
EXPOSE 8090

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD sh -c 'PORT="${LISTEN_ADDR##*:}"; wget -qO- "http://127.0.0.1:${PORT:-8090}/healthz" >/dev/null 2>&1 || exit 1'

ENTRYPOINT ["/usr/local/bin/arr-nzb-proxy"]
