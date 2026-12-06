# syntax=docker/dockerfile:1

# Build on the BUILD platform and cross-compile to the TARGET platform. Without
# this, `--platform linux/arm64` on an x86 host runs the whole Go toolchain under
# QEMU: correct, but minutes instead of seconds, which quietly pushes a
# multi-arch CI job past its timeout and trains people to build for the runner's
# arch only. This product ships to aarch64 hardware (DGX Spark GB10), so the
# cross-compile is the normal path, not an exotic one.
FROM --platform=$BUILDPLATFORM golang:1.23-alpine AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} go build \
      -trimpath \
      -ldflags="-s -w -X main.Version=${VERSION}" \
      -o /out/sparkrelay .

# The CA bundle is a text file of certificates: identical on every
# architecture. Building it on $BUILDPLATFORM keeps the whole build free of
# QEMU, so a cross-arch image can be produced on any machine (and CI does not
# need emulation to prove the arm64 image works).
FROM --platform=$BUILDPLATFORM alpine:3.20 AS certs
RUN apk add --no-cache ca-certificates

# scratch: no shell, no package manager, nothing to exploit. If you need a
# healthcheck, use an external prober against /healthz rather than a shell.
FROM scratch
ARG TARGETARCH
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/sparkrelay /sparkrelay
USER 65534:65534
EXPOSE 18301
ENTRYPOINT ["/sparkrelay"]
