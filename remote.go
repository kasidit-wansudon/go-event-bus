package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"
)

// Adapter carries events between processes. The package redisadapter has one
// for Redis.
type Adapter interface {
	// Publish sends a payload to all subscribers of the topic.
	Publish(ctx context.Context, topic string, payload []byte) error
	// Subscribe returns when the subscription is in force. From then on
	// payloads are passed to handler, one at a time per topic, until Close.
	// ctx only limits the call itself.
	Subscribe(ctx context.Context, topic string, handler func(payload []byte)) error
	// Close ends all subscriptions.
	Close() error
}

// WithAdapter connects the bus to other processes. Only event types that have
// a topic travel. The bus closes the adapter on Shutdown.
func WithAdapter(a Adapter) Option {
	return func(b *Bus) { b.remote.adapter = a }
}

// WithTopic names the event type T for other processes. Types without a topic
// stay inside the process; that is on purpose, so that nothing internal leaks
// out only because an adapter is configured.
//
// Events travel as JSON. The other side needs a type with the same topic and
// compatible fields, not the same Go type.
//
// Using a name or a type twice, or an interface type, is a programming error
// and makes New panic.
func WithTopic[T any](name string) Option {
	typ := reflect.TypeFor[T]()
	return func(b *Bus) {
		if typ.Kind() == reflect.Interface {
			panic(fmt.Sprintf("eventbus: topic %q: %v is an interface and cannot be decoded", name, typ))
		}
		for other, t := range b.remote.topics {
			if other == typ || t.name == name {
				panic(fmt.Sprintf("eventbus: topic %q for %v collides with %q for %v", name, typ, t.name, other))
			}
		}
		b.remote.topics[typ] = topic{name: name, decode: func(data []byte) (any, error) {
			var event T
			err := json.Unmarshal(data, &event)
			return event, err
		}}
	}
}

// listenTimeout limits how long Subscribe waits for the adapter.
const listenTimeout = 10 * time.Second

// remote is the side of the bus that faces other processes.
type remote struct {
	adapter Adapter
	id      string // tells this bus from others, to skip its own events
	topics  map[reflect.Type]topic

	mu        sync.Mutex
	listening map[string]bool
	closeOnce sync.Once
	closeErr  error
}

type topic struct {
	name   string
	decode func([]byte) (any, error)
}

type envelope struct {
	From  string          `json:"from"`
	Event json.RawMessage `json:"event"`
}

func (r *remote) send(ctx context.Context, event any) error {
	t, ok := r.topics[reflect.TypeOf(event)]
	if !ok {
		return nil
	}
	data, err := json.Marshal(event)
	if err == nil {
		data, err = json.Marshal(envelope{From: r.id, Event: data})
	}
	if err == nil {
		err = r.adapter.Publish(ctx, t.name, data)
	}
	if err != nil {
		return fmt.Errorf("eventbus: send to topic %q: %w", t.name, err)
	}
	return nil
}

// listen subscribes to all topics whose events a handler of the given type
// wants and that are not subscribed to yet.
func (r *remote) listen(b *Bus, handler reflect.Type) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ctx, cancel := context.WithTimeout(b.ctx, listenTimeout)
	defer cancel()
	for typ, t := range r.topics {
		if r.listening[t.name] || !accepts(handler, typ) {
			continue
		}
		if err := r.adapter.Subscribe(ctx, t.name, func(p []byte) { b.receive(t, p) }); err != nil {
			return fmt.Errorf("eventbus: subscribe to topic %q: %w", t.name, err)
		}
		r.listening[t.name] = true
	}
	return nil
}

// receive handles a payload from the adapter. It never sends anything on, so
// two buses cannot play ping-pong with an event.
func (b *Bus) receive(t topic, payload []byte) {
	var env envelope
	err := json.Unmarshal(payload, &env)
	if err == nil && env.From == b.remote.id {
		return
	}
	var event any
	if err == nil && env.Event == nil {
		err = errors.New("no event in payload")
	}
	if err == nil {
		event, err = t.decode(env.Event)
	}
	if err != nil {
		b.onError(nil, fmt.Errorf("eventbus: payload on topic %q: %w", t.name, err))
		return
	}
	subs, ok := b.enter()
	if !ok {
		return
	}
	defer b.inUse.Done()
	if err := b.dispatch(b.ctx, event, subs); err != nil {
		b.onError(event, err)
	}
}

func (r *remote) close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() { r.closeErr = r.adapter.Close() })
	return r.closeErr
}
