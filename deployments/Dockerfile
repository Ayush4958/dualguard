FROM golang:1.26-alpine AS builder

ARG TARGET_PKG
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/service ./${TARGET_PKG}

FROM alpine:3.20

RUN apk add --no-cache wget ca-certificates
COPY --from=builder /app/service /usr/local/bin/service

ENTRYPOINT ["/usr/local/bin/service"]
