# Build stage
FROM golang:1.25.12-alpine AS builder

ARG VERSION=dev

WORKDIR /app

# Copy the entire project
COPY . .

# Build the binary statically
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s -X github.com/xvlet/amqcli/config.Version=${VERSION}" -o build/amqcli ./cmd/amqcli

# Final stage
FROM alpine:3.21

WORKDIR /app

# Install CA certificates for potential TLS connections and create non-root user
RUN apk --no-cache add ca-certificates \
    && adduser -D -u 10001 amqcli

# Copy the binary and default config from the builder stage
COPY --from=builder /app/build/amqcli /usr/local/bin/amqcli
COPY --from=builder /app/config.yml /app/config.yml
RUN chown -R amqcli:amqcli /app

USER amqcli

# Default entrypoint
ENTRYPOINT ["amqcli"]
