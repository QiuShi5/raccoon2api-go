FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod *.go panel.html accounts.js qr.js captcha.html ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /gateway . && mkdir /store && chown 65532:65532 /store
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /gateway /gateway
COPY --from=build --chown=65532:65532 /store /data
COPY LICENSE.* /
USER 65532:65532
ENV RACCOON_DATA_DIR=/data RACCOON_HOST=0.0.0.0
EXPOSE 8788
ENTRYPOINT ["/gateway"]
