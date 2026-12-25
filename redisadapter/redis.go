// Package redisadapter carries events of an eventbus.Bus over Redis pub/sub.
//
// Redis pub/sub is a loudspeaker, not a mailbox: a message reaches the
// processes that are connected at that moment and nobody else. Events
// published while a process restarts or has lost its connection never reach
// it. Use a stream or a job queue for events that must not get lost.
package redisadapter

import (
	"context"
	"errors"
	"sync"

	"github.com/redis/go-redis/v9"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
)

var _ eventbus.Adapter = (*Adapter)(nil)

// Adapter implements eventbus.Adapter.
type Adapter struct {
	client    redis.UniversalClient
	namespace string

	mu     sync.Mutex
	closed bool
	subs   []*redis.PubSub
}

// New creates an adapter. Topics become channels named "namespace:topic", so
// all processes that want to hear each other need the same namespace. The
// client stays the property of the caller, who also closes it.
func New(client redis.UniversalClient, namespace string) *Adapter {
	return &Adapter{client: client, namespace: namespace}
}

func (a *Adapter) channel(topic string) string { return a.namespace + ":" + topic }

// Publish implements eventbus.Adapter.
func (a *Adapter) Publish(ctx context.Context, topic string, payload []byte) error {
	return a.client.Publish(ctx, a.channel(topic), payload).Err()
}

// Subscribe implements eventbus.Adapter. It uses one connection per topic, so
// a slow handler holds up its own topic only. After a lost connection the
// client reconnects and subscribes again by itself.
func (a *Adapter) Subscribe(ctx context.Context, topic string, handler func([]byte)) error {
	ps := a.client.Subscribe(ctx, a.channel(topic))
	// Without waiting for the confirmation, events published right after this
	// call could be missed, and a wrong address would go unnoticed.
	if _, err := ps.Receive(ctx); err != nil {
		return errors.Join(err, ps.Close())
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return errors.Join(errors.New("redisadapter: adapter is closed"), ps.Close())
	}
	a.subs = append(a.subs, ps)
	messages := ps.Channel()
	go func() {
		for m := range messages {
			handler([]byte(m.Payload))
		}
	}()
	return nil
}

// Close implements eventbus.Adapter. It does not wait for a handler that is
// still running.
func (a *Adapter) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	var errs []error
	for _, ps := range a.subs {
		errs = append(errs, ps.Close())
	}
	a.subs = nil
	return errors.Join(errs...)
}
