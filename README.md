# Rate Limiter Service

A high-performance, configurable rate limiting service written in Go that provides flexible request throttling using algorithms such as token bucket, sliding window, and fixed window counters. It exposes a clean HTTP API and middleware layer that can be integrated into existing services or run as a standalone sidecar, with support for per-client, per-route, and global rate limit policies backed by an in-memory or distributed store.

## Project Structure

```
rate-limiter-service/
├── cmd/
│   └── server/         # Application entrypoint
├── internal/
│   ├── limiter/        # Core rate limiting logic
│   ├── middleware/     # HTTP middleware
│   └── store/          # Storage backends (in-memory, Redis, etc.)
├── pkg/
│   └── ratelimit/      # Exported client-facing types and interfaces
├── configs/            # Configuration files
└── docs/               # Documentation
```

## Getting Started

```bash
go mod tidy
go run ./cmd/server
```
