package eventbus

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"slices"
	"sync"
)

// Subscription is one registered handler.
type Subscription struct {
	bus    *Bus
	typ    reflect.Type
	handle Handler

	// The rest is only used by asynchronous subscriptions.
	queue   chan delivery
	mu      sync.Mutex
	stopped bool
	quit    chan struct{} // releases publishers that wait for a place in queue
	senders sync.WaitGroup
}

type delivery struct {
	ctx   context.Context
	event any
}

// Subscribe registers a handler that runs on the goroutine of the publisher,
// which receives its error.
//
// If T is an interface, the handler gets every event that implements it;
// Subscribe with T = any sees everything, which suits audit logs.
//
// With an adapter, Subscribe returns after the adapter has confirmed the
// subscription to the topics of T.
func Subscribe[T any](b *Bus, handler func(context.Context, T) error) (*Subscription, error) {
	return subscribe(b, handler, nil)
}

// SubscribeAsync registers a handler with its own queue and goroutine. Events
// reach it one at a time, in the order in which they were published. Its
// context keeps the values of the publisher's context but not its deadline or
// cancellation, because the handler usually outlives the publisher's request.
//
// A handler must not publish, directly or through others, into its own queue
// when that may be full: it would wait for itself.
func SubscribeAsync[T any](b *Bus, handler func(context.Context, T) error) (*Subscription, error) {
	return subscribe(b, handler, make(chan delivery, b.queueSize))
}

func subscribe[T any](b *Bus, handler func(context.Context, T) error, queue chan delivery) (*Subscription, error) {
	if handler == nil {
		return nil, fmt.Errorf("eventbus: nil handler for %v", reflect.TypeFor[T]())
	}
	s := &Subscription{
		bus:   b,
		typ:   reflect.TypeFor[T](),
		queue: queue,
		quit:  make(chan struct{}),
	}
	s.handle = b.wrap(func(ctx context.Context, event any) error {
		return handler(ctx, event.(T))
	})
	if err := b.add(s); err != nil {
		return nil, err
	}
	// Only now, so that no event arrives before there is a handler for it.
	if err := b.remote.listen(b, s.typ); err != nil {
		s.Unsubscribe()
		return nil, err
	}
	return s, nil
}

// Unsubscribe removes the handler. It does not wait: a Publish that is already
// running may still call the handler, and events already in the queue of an
// asynchronous handler are still handled. It may be called from inside the
// handler and more than once.
func (s *Subscription) Unsubscribe() {
	b := s.bus
	b.mu.Lock()
	if b.closed { // Shutdown stops the subscription, after draining it
		b.mu.Unlock()
		return
	}
	if i := slices.Index(b.subs, s); i >= 0 {
		b.subs = slices.Concat(b.subs[:i], b.subs[i+1:])
	}
	b.mu.Unlock()
	s.stop()
}

// accepts tells whether a handler for one type gets events of another.
func accepts(handler, event reflect.Type) bool {
	return handler == event || handler.Kind() == reflect.Interface && event.Implements(handler)
}

func (s *Subscription) enqueue(ctx context.Context, event any) error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.senders.Add(1)
	s.mu.Unlock()
	defer s.senders.Done()

	d := delivery{context.WithoutCancel(ctx), event}
	select { // first alone: with a choice, an ended ctx could win over a free place
	case s.queue <- d:
		return nil
	default:
	}
	select {
	case s.queue <- d:
		return nil
	case <-s.quit:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("eventbus: queue of a %v handler is full: %w", s.typ, ctx.Err())
	case <-s.bus.ctx.Done():
		return ErrDropped
	}
}

// stop ends an asynchronous subscription once its queue is empty.
func (s *Subscription) stop() {
	if s.queue == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	s.stopped = true
	close(s.quit)
	s.senders.Wait() // short, quit has released them
	close(s.queue)
}

func (s *Subscription) work() {
	var d delivery
	finished := false
	defer func() {
		if !finished { // the handler has ended this goroutine
			s.bus.onError(d.event, errGoexit)
			s.bus.workers.Go(s.work)
		}
	}()
	for d = range s.queue {
		if err := s.handle(d.ctx, d.event); err != nil {
			s.bus.onError(d.event, err)
		}
	}
	finished = true
}

var errGoexit = errors.New("eventbus: handler called runtime.Goexit")

// PanicError is the error of a handler, or of its middleware, that panicked.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("eventbus: handler panicked: %v", e.Value) }

// Unwrap gives access to the cause when the handler panicked with an error.
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)
	return err
}

// recovering turns a panic of h into an error.
func recovering(h Handler) Handler {
	return func(ctx context.Context, event any) (err error) {
		defer func() {
			if v := recover(); v != nil {
				err = &PanicError{Value: v, Stack: debug.Stack()}
			}
		}()
		return h(ctx, event)
	}
}

// wrap builds the pipeline around a handler. Panics become errors on both sides
// of the middleware: inside, so that it sees those of the handler as errors, and
// outside, because it can panic as well, for example while saving a dead letter.
func (b *Bus) wrap(handler Handler) Handler {
	h := recovering(func(ctx context.Context, event any) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return handler(ctx, event)
	})
	for _, m := range slices.Backward(b.middleware) {
		h = m(h)
	}
	h = recovering(h)
	// Outermost: a shutdown that runs out of time cancels handlers and retries.
	return func(ctx context.Context, event any) error {
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		if b.ctx.Err() != nil {
			cancel(context.Cause(b.ctx)) // AfterFunc alone would come too late
		}
		defer context.AfterFunc(b.ctx, func() { cancel(context.Cause(b.ctx)) })()
		return h(ctx, event)
	}
}
