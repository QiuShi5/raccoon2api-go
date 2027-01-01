# Default image: includes Chromium, CJK fonts and Xvfb so Feihu auto-replenish
# and SMS captcha verification work out of the box (with optional VNC).
# For a minimal scratch image without a browser, use Dockerfile.slim:
#   docker build -f Dockerfile.slim -t raccoon2api-go:slim .
FROM --platform=$BUILDPLATFORM golang:1.25-bookworm AS build
ARG TARGETOS=linux
ARG TARGETARCH
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
COPY web ./web
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /gateway ./cmd/raccoon2api-go

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      chromium fonts-noto-cjk xvfb x11vnc tini ca-certificates openssl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd -r -u 65532 -m -d /data nonroot \
 && chown -R 65532:65532 /data

COPY --from=build /gateway /gateway
COPY deploy/browser-entry.sh /usr/local/bin/browser-entry.sh
RUN sed -i 's/\r$//' /usr/local/bin/browser-entry.sh && chmod 0755 /usr/local/bin/browser-entry.sh /gateway

USER 65532:65532
ENV HOME=/data \
    RACCOON_DATA_DIR=/data \
    RACCOON_HOST=0.0.0.0 \
    RACCOON_CHROMIUM_PATH=/usr/bin/chromium
EXPOSE 8788 5900
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["/gateway", "-healthcheck"]
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/browser-entry.sh"]
