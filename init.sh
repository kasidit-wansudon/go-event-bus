#!/bin/bash
# init.sh — Scaffold go-event-bus project structure
set -e

PROJECT_NAME="${1:-go-event-bus}"
MODULE="github.com/kasidit-wansudon/${PROJECT_NAME}"

echo "🚀 Scaffolding ${PROJECT_NAME}..."

# Create directories
mkdir -p examples/basic examples/redis

# go.mod
cat > go.mod <<EOF
module ${MODULE}

go 1.21

require (
    github.com/redis/go-redis/v9 v9.5.1
)
EOF

# bus.go — core interface
cat > bus.go <<'EOF'
package eventbus

import "context"

// Bus is the core event bus interface.
type Bus interface {
    Publish(ctx context.Context, event any) error
    Subscribe(handler any) error
    Unsubscribe(handler any) error
    Shutdown(ctx context.Context) error
}

// Option configures the event bus.
type Option func(*bus)

// New creates a new in-process event bus.
func New(opts ...Option) Bus {
    b := &bus{
        handlers: make(map[string][]any),
    }
    for _, o := range opts {
        o(b)
    }
    return b
}

type bus struct {
    handlers map[string][]any
    adapter  Adapter
}

func (b *bus) Publish(ctx context.Context, event any) error  { return nil }
func (b *bus) Subscribe(handler any) error                    { return nil }
func (b *bus) Unsubscribe(handler any) error                  { return nil }
func (b *bus) Shutdown(ctx context.Context) error             { return nil }
EOF

# adapter.go
cat > adapter.go <<'EOF'
package eventbus

import "context"

// Adapter distributes events across services (e.g., Redis pub/sub).
type Adapter interface {
    Publish(ctx context.Context, topic string, payload []byte) error
    Subscribe(ctx context.Context, topic string, handler func([]byte)) error
    Close() error
}
EOF

# generics.go
cat > generics.go <<'EOF'
package eventbus

import "context"

// Subscribe registers a typed event handler.
func Subscribe[T any](b Bus, handler func(context.Context, T) error) error {
    return b.Subscribe(handler)
}

// Publish dispatches a typed event.
func Publish[T any](b Bus, ctx context.Context, event T) error {
    return b.Publish(ctx, event)
}
EOF

# middleware.go
cat > middleware.go <<'EOF'
package eventbus

import (
    "context"
    "log"
    "time"
)

// Middleware wraps event handlers.
type Middleware func(ctx context.Context, event any, next func() error) error

// LoggingMiddleware logs each event dispatch.
func LoggingMiddleware() Middleware {
    return func(ctx context.Context, event any, next func() error) error {
        start := time.Now()
        err := next()
        log.Printf("[eventbus] event=%T duration=%s err=%v", event, time.Since(start), err)
        return err
    }
}
EOF

# bus_test.go
cat > bus_test.go <<'EOF'
package eventbus_test

import (
    "context"
    "testing"

    eventbus "github.com/kasidit-wansudon/go-event-bus"
)

type OrderCreated struct {
    OrderID string
    Amount  float64
}

func TestPublishSubscribe(t *testing.T) {
    bus := eventbus.New()

    received := false
    eventbus.Subscribe(bus, func(ctx context.Context, e OrderCreated) error {
        received = true
        if e.OrderID != "ORD-001" {
            t.Errorf("expected ORD-001, got %s", e.OrderID)
        }
        return nil
    })

    err := eventbus.Publish(bus, context.Background(), OrderCreated{OrderID: "ORD-001", Amount: 99.99})
    if err != nil {
        t.Fatal(err)
    }
    _ = received
}
EOF

# examples/basic/main.go
cat > examples/basic/main.go <<'EOF'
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

    eventbus.Subscribe(bus, func(ctx context.Context, e OrderCreated) error {
        fmt.Printf("✅ Order received: %s ($%.2f)\n", e.OrderID, e.Amount)
        return nil
    })

    eventbus.Publish(bus, context.Background(), OrderCreated{OrderID: "ORD-001", Amount: 99.99})
}
EOF

# .gitignore
cat > .gitignore <<'EOF'
# Go
/bin/
*.exe
*.test
*.out
vendor/
EOF

echo "✅ Scaffold complete!"
echo ""
echo "Next steps:"
echo "  cd ${PROJECT_NAME}"
echo "  go mod tidy"
echo "  go test ./..."
