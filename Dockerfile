# syntax=docker/dockerfile:1
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/transcode .

FROM alpine:3.20
RUN apk add --no-cache ffmpeg \
 && adduser -D -H -u 10001 kept \
 && mkdir -p /data && chown kept:kept /data
COPY --from=build /out/transcode /usr/local/bin/transcode
USER kept
ENV PORT=8081 KEPT_DATA=/data
VOLUME /data
EXPOSE 8081
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- "http://127.0.0.1:${PORT}/healthz" >/dev/null || exit 1
ENTRYPOINT ["transcode"]
