# go-event-bus

In-process and distributed event bus with Redis pub/sub adapter for Go microservices.

[![Go Version](https://img.shields.io/badge/Go-1.21+-blue)](https://golang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## Overview

Decouple services without direct HTTP calls. Publish typed events in-process or fan them out across services via Redis pub/sub.

```
Publisher → EventBus → [in-process handlers]
                    ↘ [Redis adapter] → subscriber services
```

## Features

- In-process sync and async event dispatch
- Redis pub/sub adapter for cross-service distribution
- Typed handlers using Go generics (1.21+)
- Middleware pipeline: logging, retry, dead-letter
- Graceful shutdown with configurable drain timeout
- Zero external dependencies for in-process mode

## Installation

```bash
go get github.com/kasidit-wansudon/go-event-bus
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    eventbus "github.com/kasidit-wansudon/go-event-bus"
)

type OrderCreated struct {
    OrderID string
    Amount  float64
}

func main() {
    bus := eventbus.New()

    // Subscribe to event
    eventbus.Subscribe(bus, func(ctx context.Context, e OrderCreated) error {
        fmt.Printf("Order %s: $%.2f\n", e.OrderID, e.Amount)
        return nil
    })

    // Publish event
    eventbus.Publish(bus, context.Background(), OrderCreated{
        OrderID: "ORD-001",
        Amount:  99.99,
    })
}
```

## Redis Adapter

```go
redisAdapter := eventbus.NewRedisAdapter(redisClient, "my-service")
bus := eventbus.New(eventbus.WithAdapter(redisAdapter))
```

## Middleware

```go
bus := eventbus.New(
    eventbus.WithMiddleware(
        eventbus.LoggingMiddleware(logger),
        eventbus.RetryMiddleware(3, time.Second),
        eventbus.DeadLetterMiddleware(dlqHandler),
    ),
)
```

## Project Structure

```
go-event-bus/
├── bus.go              # EventBus interface & core implementation
├── bus_inproc.go       # In-process sync/async dispatch
├── adapter.go          # Adapter interface
├── adapter_redis.go    # Redis pub/sub adapter
├── middleware.go       # Middleware pipeline (log, retry, DLQ)
├── generics.go         # Typed Subscribe[T] / Publish[T]
├── bus_test.go
└── examples/
    ├── basic/main.go
    └── redis/main.go
```

## API Reference

| Function | Signature | Description |
|----------|-----------|-------------|
| `New` | `New(...Option) *Bus` | Create new event bus |
| `Subscribe` | `Subscribe[T](bus, handler)` | Register typed handler |
| `SubscribeAsync` | `SubscribeAsync[T](bus, handler)` | Non-blocking handler |
| `Publish` | `Publish[T](bus, ctx, event) error` | Dispatch event |
| `Unsubscribe` | `Unsubscribe[T](bus, handler)` | Remove handler |
| `Shutdown` | `bus.Shutdown(ctx)` | Graceful drain |

## Use Cases

- Order created → update inventory + send notification
- User registered → send welcome email + create profile
- Audit log streaming

## Related Projects

- [go-job-queue](https://github.com/kasidit-wansudon/go-job-queue) — persistent async jobs
- [go-webhook-relay](https://github.com/kasidit-wansudon/go-webhook-relay) — inbound webhook fanout

## License

MIT
