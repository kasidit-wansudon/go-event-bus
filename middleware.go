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
