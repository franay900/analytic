# syntax=docker/dockerfile:1
FROM golang:1.24-alpine AS builder

WORKDIR /app

# Cache dependencies layer separately
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/server ./cmd/server

# ── Final image ──────────────────────────────────────────────────────────────
FROM alpine:3.21

RUN apk --no-cache add ca-certificates tzdata && \
    mkdir -p /var/log/analytic

WORKDIR /app
COPY --from=builder /bin/server .

EXPOSE 8080

CMD ["./server"]
