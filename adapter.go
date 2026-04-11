package eventbus

import "context"

// Adapter distributes events across services (e.g., Redis pub/sub).
type Adapter interface {
    Publish(ctx context.Context, topic string, payload []byte) error
    Subscribe(ctx context.Context, topic string, handler func([]byte)) error
    Close() error
}
