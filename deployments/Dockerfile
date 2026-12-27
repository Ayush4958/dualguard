FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder

ARG TARGET_PKG
ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG VERSION=dev
WORKDIR /src

COPY go.mod go.sum ./
COPY apps/go.mod apps/go.sum ./apps/
WORKDIR /src/apps
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

WORKDIR /src
COPY pkg/ ./pkg/
COPY apps/ ./apps/
WORKDIR /src/apps
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -p 2 -ldflags="-s -w -X main.version=${VERSION}" -o /app/service ./${TARGET_PKG}

FROM alpine:3.20

LABEL org.opencontainers.image.source="https://github.com/Ayush4958/dualguard" \
      org.opencontainers.image.description="DualGuard Transactional Outbox service/relay runtime" \
      org.opencontainers.image.licenses="MIT"

RUN apk add --no-cache wget ca-certificates \
    && addgroup -S dualguard \
    && adduser -S -D -H -G dualguard dualguard

COPY --from=builder /app/service /usr/local/bin/service

USER dualguard

ENTRYPOINT ["/usr/local/bin/service"]
