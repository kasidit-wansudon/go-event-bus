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
