# syntax=docker/dockerfile:1

FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w -X main.Version=${VERSION}" \
      -o /out/sparkrelay .

FROM alpine:3.20 AS certs
RUN apk add --no-cache ca-certificates

# scratch: no shell, no package manager, nothing to exploit. If you need a
# healthcheck, use an external prober against /healthz rather than a shell.
FROM scratch
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/sparkrelay /sparkrelay
USER 65534:65534
EXPOSE 18301
ENTRYPOINT ["/sparkrelay"]
