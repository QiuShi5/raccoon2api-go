FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
COPY web ./web
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /gateway ./cmd/raccoon2api-go && mkdir /store && chown 65532:65532 /store
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /gateway /gateway
COPY --from=build --chown=65532:65532 /store /data
COPY licenses/* /
USER 65532:65532
ENV RACCOON_DATA_DIR=/data RACCOON_HOST=0.0.0.0
EXPOSE 8788
ENTRYPOINT ["/gateway"]
