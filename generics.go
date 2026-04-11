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
