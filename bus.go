// Package eventbus delivers typed events to handlers in the same process and,
// through an Adapter, to other processes.
//
//	bus := eventbus.New()
//	eventbus.Subscribe(bus, func(ctx context.Context, e OrderCreated) error { ... })
//	err := eventbus.Publish(bus, ctx, OrderCreated{ID: "ORD-001"})
//
// The type of an event decides who gets it. There are no topic strings inside
// a process, so a misspelt name is a compile error and not a silent loss.
package eventbus

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sync"
)

var (
	// ErrClosed is returned by Publish and Subscribe after Shutdown was called.
	ErrClosed = errors.New("eventbus: bus is shut down")
	// ErrDropped is reported for events that were still waiting for their
	// handler when Shutdown ran out of time.
	ErrDropped = errors.New("eventbus: dropped, shutdown ran out of time")
)

// Bus routes events to handlers. Create it with New; it is safe for concurrent
// use.
type Bus struct {
	middleware []Middleware
	onError    func(event any, err error)
	queueSize  int
	remote     *remote // nil without an adapter

	// ctx ends when Shutdown runs out of time, with ErrDropped as its cause.
	ctx    context.Context
	cancel context.CancelCauseFunc

	mu      sync.RWMutex
	closed  bool
	subs    []*Subscription // replaced, never changed, so publishers can read a snapshot
	inUse   sync.WaitGroup  // publishes and remote deliveries going on
	workers sync.WaitGroup  // goroutines of asynchronous subscriptions
	drained chan struct{}   // closed when everything accepted has been handled
	drain   sync.Once
}

// Option configures a Bus.
type Option func(*Bus)

// WithMiddleware wraps every handler. The first middleware is the outermost.
func WithMiddleware(m ...Middleware) Option {
	return func(b *Bus) { b.middleware = append(b.middleware, m...) }
}

// WithErrorHandler sets who learns about errors that no publisher can receive:
// those of asynchronous handlers and those of events from other processes. The
// event is nil when it could not be decoded. By default they are logged with
// slog. The function is called from several goroutines.
func WithErrorHandler(f func(event any, err error)) Option {
	return func(b *Bus) { b.onError = f }
}

// WithQueueSize sets how many events may wait for each asynchronous handler
// before Publish blocks. The default is 64.
func WithQueueSize(n int) Option {
	return func(b *Bus) { b.queueSize = max(n, 0) }
}

// New creates a bus.
func New(opts ...Option) *Bus {
	ctx, cancel := context.WithCancelCause(context.Background())
	b := &Bus{
		queueSize: 64,
		onError: func(event any, err error) {
			slog.Error("eventbus: event not handled", "event", fmt.Sprintf("%T", event), "error", err)
		},
		ctx:     ctx,
		cancel:  cancel,
		drained: make(chan struct{}),
		remote:  &remote{id: rand.Text(), topics: map[reflect.Type]topic{}, listening: map[string]bool{}},
	}
	for _, o := range opts {
		o(b)
	}
	if b.remote.adapter == nil {
		b.remote = nil
	}
	return b
}

// Publish hands an event to all handlers subscribed to its type.
//
// Synchronous handlers run one after the other on this goroutine, in the order
// of their subscription. A failing handler does not keep the event from the
// others; all errors come back joined. For asynchronous handlers, Publish only
// puts the event in their queues, and blocks while one is full until ctx ends.
//
// If the type has a topic (see WithTopic), the event also goes to the other
// processes. A nil error then means that the adapter has sent it, not that
// anybody received it.
func Publish[T any](b *Bus, ctx context.Context, event T) error {
	return b.publish(ctx, event)
}

func (b *Bus) publish(ctx context.Context, event any) error {
	if event == nil {
		return errors.New("eventbus: cannot publish nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	subs, ok := b.enter()
	if !ok {
		return ErrClosed
	}
	defer b.inUse.Done()

	err := b.dispatch(ctx, event, subs)
	if b.remote != nil {
		err = errors.Join(err, b.remote.send(ctx, event))
	}
	return err
}

// enter registers a delivery that Shutdown has to wait for. The caller must
// call b.inUse.Done.
func (b *Bus) enter() ([]*Subscription, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, false
	}
	b.inUse.Add(1)
	return b.subs, true
}

func (b *Bus) dispatch(ctx context.Context, event any, subs []*Subscription) error {
	var errs []error
	typ := reflect.TypeOf(event)
	for _, s := range subs {
		if !accepts(s.typ, typ) {
			continue
		}
		var err error
		if s.queue != nil {
			err = s.enqueue(ctx, event)
		} else {
			err = s.handle(ctx, event)
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Shutdown refuses new events, waits until all accepted ones are handled, and
// closes the adapter.
//
// If ctx ends first, Shutdown returns its error. The context of running
// handlers is then cancelled, and events still in a queue are not given to
// their handler any more: they fail with ErrDropped, which passes through the
// middleware like any other error, so a DeadLetterMiddleware can save them.
// This happens after Shutdown has returned; call it again to wait for it.
func (b *Bus) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()

	b.drain.Do(func() {
		go func() {
			b.inUse.Wait()
			for _, s := range b.subs { // nobody changes it once closed is set
				s.stop()
			}
			b.workers.Wait()
			close(b.drained)
		}()
	})

	select {
	case <-b.drained:
	default:
		select {
		case <-b.drained:
		case <-ctx.Done():
			b.cancel(ErrDropped)
			return errors.Join(ctx.Err(), b.remote.close())
		}
	}
	b.cancel(nil)
	return b.remote.close()
}

func (b *Bus) add(s *Subscription) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	b.subs = append(slices.Clip(b.subs), s) // Clip forces a copy
	if s.queue != nil {
		b.workers.Go(s.work)
	}
	return nil
}
