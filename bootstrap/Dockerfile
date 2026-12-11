# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

ARG GOLANG_IMAGE=docker.io/golang:1.27.4@sha256:5f1b98fa02fe396ebce2a0227a0e08309e11792915b9dd2e1f71053d7e7e6666
ARG ALPINE_IMAGE=docker.io/alpine:3.24.2@sha256:294b683cb724975bec92580e1e685676bd4b50bda910ddb8c51d4cabeaec77e6

FROM --platform=${BUILDPLATFORM} ${GOLANG_IMAGE} AS builder
ENV GOPROXY=https://proxy.golang.org|direct
ARG TARGETOS
ARG TARGETARCH
ARG BUILD_VERSION=dev

WORKDIR /workspace
COPY . .
RUN cd bootstrap && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -buildvcs=false \
      -ldflags "-X main.version=${BUILD_VERSION}" \
      -o /out/nvke-bootstrap-manager \
      ./cmd/manager

FROM --platform=${BUILDPLATFORM} ${ALPINE_IMAGE} AS certificates
RUN apk add --no-cache ca-certificates

FROM ${ALPINE_IMAGE}
RUN apk upgrade --no-cache
COPY --from=certificates /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /out/nvke-bootstrap-manager /usr/local/bin/nvke-bootstrap-manager
COPY LICENSE NOTICE /licenses/

USER 65532:65532
ENTRYPOINT ["/usr/local/bin/nvke-bootstrap-manager"]
