package eventbus_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
)

type orderCreated struct{ ID string }

func (o orderCreated) String() string { return o.ID }

type userDeleted struct{ ID int }

// got unwraps the pair that the subscribe functions return.
func got(t *testing.T) func(*eventbus.Subscription, error) *eventbus.Subscription {
	return func(s *eventbus.Subscription, err error) *eventbus.Subscription {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}

func publish[T any](t *testing.T, b *eventbus.Bus, event T) {
	t.Helper()
	if err := eventbus.Publish(b, t.Context(), event); err != nil {
		t.Errorf("Publish(%v) = %v", event, err)
	}
}

func shutdown(t *testing.T, b *eventbus.Bus) {
	t.Helper()
	if err := b.Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown = %v", err)
	}
}

func TestTypeDecidesWhoGetsTheEvent(t *testing.T) {
	b := eventbus.New()
	var log []string
	note := func(who string, event any) error {
		log = append(log, fmt.Sprintf("%s:%v", who, event))
		return nil
	}
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e orderCreated) error { return note("first", e) }))
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e any) error { return note("audit", e) }))
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e fmt.Stringer) error { return note("stringer", e) }))
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e userDeleted) error { return note("user", e) }))
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e orderCreated) error { return note("last", e) }))

	publish(t, b, orderCreated{"A"})
	publish(t, b, userDeleted{7})
	publish[any](t, b, orderCreated{"B"}) // the dynamic type counts

	want := []string{"first:A", "audit:A", "stringer:A", "last:A",
		"audit:{7}", "user:{7}",
		"first:B", "audit:B", "stringer:B", "last:B"}
	if !slices.Equal(log, want) {
		t.Errorf("got  %v\nwant %v", log, want)
	}
	if err := eventbus.Publish[any](b, t.Context(), nil); err == nil {
		t.Error("publishing nil was accepted")
	}
}

func TestFailingHandlersDoNotStopTheOthers(t *testing.T) {
	b := eventbus.New()
	errA, errB := errors.New("a"), errors.New("b")
	reached := false
	got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { return errA }))
	got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { panic(errB) }))
	got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { reached = true; return nil }))

	err := eventbus.Publish(b, t.Context(), orderCreated{})
	if !errors.Is(err, errA) || !errors.Is(err, errB) {
		t.Errorf("err = %v, want both errors", err)
	}
	var pe *eventbus.PanicError
	if !errors.As(err, &pe) || !strings.Contains(string(pe.Stack), "TestFailingHandlers") {
		t.Error("the panic is not reported with its stack")
	}
	if !reached {
		t.Error("the third handler was skipped")
	}
}

func TestAsyncKeepsOrderAndPublisherDoesNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := eventbus.New()
		var seen []int
		got(t)(eventbus.SubscribeAsync(b, func(_ context.Context, e userDeleted) error {
			time.Sleep(time.Second)
			seen = append(seen, e.ID)
			return nil
		}))
		start := time.Now()
		var want []int
		for i := range 20 {
			publish(t, b, userDeleted{i})
			want = append(want, i)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("publishing waited %v for an asynchronous handler", d)
		}
		shutdown(t, b)
		if !slices.Equal(seen, want) {
			t.Errorf("handled %v, want all 20 in order", seen)
		}
	})
}

func TestAsyncContextOutlivesThePublisher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type key struct{}
		b := eventbus.New()
		finished := false
		got(t)(eventbus.SubscribeAsync(b, func(ctx context.Context, _ orderCreated) error {
			time.Sleep(time.Second)
			finished = true
			if ctx.Err() != nil {
				t.Error("handler was cancelled together with the publisher")
			}
			if ctx.Value(key{}) != "trace" {
				t.Error("the values of the publisher's context are gone")
			}
			return nil
		}))
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "trace"))
		eventbus.Publish(b, ctx, orderCreated{})
		cancel()
		shutdown(t, b)
		if !finished {
			t.Error("the handler did not run")
		}
	})
}

func TestFullQueueBlocksPublisherUntilItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := eventbus.New(eventbus.WithQueueSize(1))
		var handled atomic.Int32
		got(t)(eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error {
			time.Sleep(10 * time.Second)
			handled.Add(1)
			return nil
		}))
		publish(t, b, orderCreated{"being handled"})
		synctest.Wait()
		publish(t, b, orderCreated{"in the queue"})

		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := eventbus.Publish(b, ctx, orderCreated{"too much"}); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Publish = %v, want deadline exceeded", err)
		}
		if d := time.Since(start); d != 3*time.Second {
			t.Errorf("gave up after %v, want 3s", d)
		}
		shutdown(t, b)
		if handled.Load() != 2 {
			t.Errorf("handled %d events, want 2", handled.Load())
		}
	})
}

// The publisher's context ends while an earlier handler runs. That is no reason to
// lose the event for a queue that has room.
func TestEndedContextDoesNotLoseQueuedEvents(t *testing.T) {
	b := eventbus.New(eventbus.WithQueueSize(100))
	var cancel context.CancelFunc
	handled := 0
	got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { cancel(); return nil }))
	got(t)(eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error { handled++; return nil }))
	for range 100 { // select picks at random, so ask often
		ctx, end := context.WithCancel(t.Context())
		cancel = end
		if err := eventbus.Publish(b, ctx, orderCreated{}); err != nil {
			t.Errorf("Publish = %v", err)
		}
		end()
	}
	shutdown(t, b)
	if handled != 100 {
		t.Errorf("handled %d of 100", handled)
	}
}

func TestGoexitDoesNotStopTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reported []any
		b := eventbus.New(eventbus.WithErrorHandler(func(e any, _ error) { reported = append(reported, e) }))
		var handled []int
		got(t)(eventbus.SubscribeAsync(b, func(_ context.Context, e userDeleted) error {
			if e.ID%2 == 0 {
				runtime.Goexit()
			}
			handled = append(handled, e.ID)
			return nil
		}))
		for i := range 5 { // the last one while the queue is closed
			publish(t, b, userDeleted{i})
		}
		shutdown(t, b)
		if !slices.Equal(handled, []int{1, 3}) || len(reported) != 3 || reported[2] != (userDeleted{4}) {
			t.Errorf("handled %v, reported %v; want 1 and 3 handled, 0, 2 and 4 reported", handled, reported)
		}
	})
}

func TestUnsubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := eventbus.New(eventbus.WithQueueSize(1))
		// Two subscriptions of the same function must stay distinguishable.
		var calls []string
		var subs []*eventbus.Subscription
		for _, name := range []string{"one", "two"} {
			subs = append(subs, got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error {
				calls = append(calls, name)
				return nil
			})))
		}
		subs[0].Unsubscribe()
		subs[0].Unsubscribe()
		publish(t, b, orderCreated{})
		if !slices.Equal(calls, []string{"two"}) {
			t.Errorf("called %v, want only two", calls)
		}

		// From inside the handler.
		once := 0
		var self *eventbus.Subscription
		self = got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error {
			once++
			self.Unsubscribe()
			return nil
		}))
		publish(t, b, orderCreated{})
		publish(t, b, orderCreated{})
		if once != 1 {
			t.Errorf("handler ran %d times after removing itself", once)
		}

		// Asynchronous: what is queued is handled, a waiting publisher is let go.
		handled := 0
		slow := got(t)(eventbus.SubscribeAsync(b, func(context.Context, userDeleted) error {
			time.Sleep(time.Minute)
			handled++
			return nil
		}))
		publish(t, b, userDeleted{1})
		synctest.Wait()
		publish(t, b, userDeleted{2})
		start := time.Now()
		go func() {
			time.Sleep(time.Second)
			slow.Unsubscribe()
		}()
		publish(t, b, userDeleted{3})
		if d := time.Since(start); d != time.Second {
			t.Errorf("publisher was released after %v, want 1s", d)
		}
		shutdown(t, b)
		if handled != 2 {
			t.Errorf("handled %d, want the 2 accepted before Unsubscribe", handled)
		}
	})
}

func TestShutdownRefusesNewEventsAndWaitsForOldOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := eventbus.New()
		done := false
		s := got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error {
			time.Sleep(5 * time.Second)
			done = true
			return nil
		}))
		go eventbus.Publish(b, context.Background(), orderCreated{})
		synctest.Wait()

		start := time.Now()
		shutdown(t, b)
		if !done || time.Since(start) != 5*time.Second {
			t.Errorf("Shutdown returned after %v, handler done: %v", time.Since(start), done)
		}
		if err := eventbus.Publish(b, t.Context(), orderCreated{}); err != eventbus.ErrClosed {
			t.Errorf("Publish = %v, want ErrClosed", err)
		}
		if _, err := eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error { return nil }); err != eventbus.ErrClosed {
			t.Errorf("Subscribe = %v, want ErrClosed", err)
		}
		s.Unsubscribe()
		shutdown(t, b)
	})
}

// When the time is up, an event is either handled or reported. None vanishes.
func TestShutdownDeadlineAccountsForEveryEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		saved := map[int]error{}
		b := eventbus.New(eventbus.WithMiddleware(
			eventbus.DeadLetterMiddleware(func(ctx context.Context, e any, err error) error {
				if ctx.Err() != nil {
					t.Error("dead letters cannot be stored with a cancelled context")
				}
				saved[e.(userDeleted).ID] = err
				return nil
			}),
			eventbus.RetryMiddleware(100, time.Hour),
		))
		var ran []int
		got(t)(eventbus.SubscribeAsync(b, func(ctx context.Context, e userDeleted) error {
			ran = append(ran, e.ID)
			if e.ID == 0 {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}))
		for i := range 5 {
			publish(t, b, userDeleted{i})
		}
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := b.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Shutdown = %v, want deadline exceeded", err)
		}
		shutdown(t, b) // now waits for the rest
		if !slices.Equal(ran, []int{0, 1}) {
			t.Errorf("handlers ran for %v, want 0 and 1 only", ran)
		}
		if len(saved) != 4 || !errors.Is(saved[1], context.Canceled) {
			t.Errorf("saved %v, want events 1 to 4", saved)
		}
		for i := 2; i < 5; i++ {
			if !errors.Is(saved[i], eventbus.ErrDropped) {
				t.Errorf("event %d: %v, want ErrDropped", i, saved[i])
			}
		}
	})
}

func TestShutdownDeadlineCancelsSyncHandlerAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := eventbus.New(eventbus.WithMiddleware(eventbus.RetryMiddleware(5, time.Hour)))
		cause := errors.New("no")
		got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { return cause }))
		result := make(chan error, 1)
		start := time.Now()
		go func() { result <- eventbus.Publish(b, context.Background(), orderCreated{}) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		b.Shutdown(ctx)
		if err := <-result; !errors.Is(err, cause) || time.Since(start) != time.Second {
			t.Errorf("Publish = %v after %v, want the handler's error after 1s", err, time.Since(start))
		}
	})
}

// The handler ignores its context, so its queue never gets a free place again.
func TestShutdownDeadlineReleasesBlockedPublisher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := eventbus.New(eventbus.WithQueueSize(0))
		release := make(chan struct{})
		got(t)(eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error { <-release; return nil }))
		publish(t, b, orderCreated{"stuck"})
		result := make(chan error, 1)
		go func() { result <- eventbus.Publish(b, context.Background(), orderCreated{"waiting"}) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		b.Shutdown(ctx)
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, eventbus.ErrDropped) {
				t.Errorf("Publish = %v, want ErrDropped", err)
			}
		default:
			t.Error("Publish is still blocked")
		}
		close(release)
		shutdown(t, b)
	})
}

// Real goroutines, for the race detector and for sends on closed channels.
func TestConcurrentUse(t *testing.T) {
	for round := range 200 {
		b := eventbus.New(eventbus.WithQueueSize(round % 3))
		var accepted, handled atomic.Int64
		got(t)(eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error { handled.Add(1); return nil }))
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				for range 20 {
					switch err := eventbus.Publish(b, context.Background(), orderCreated{}); err {
					case nil:
						accepted.Add(1)
					case eventbus.ErrClosed:
					default:
						t.Errorf("Publish = %v", err)
					}
				}
			})
			wg.Go(func() {
				for range 10 {
					s, err := eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error { return nil })
					if err == nil {
						s.Unsubscribe()
					}
				}
			})
		}
		for range round {
			runtime.Gosched()
		}
		shutdown(t, b)
		atShutdown := handled.Load()
		wg.Wait()
		if handled.Load() != accepted.Load() || atShutdown != accepted.Load() {
			t.Fatalf("round %d: accepted %d, handled %d, %d of them before Shutdown returned",
				round, accepted.Load(), handled.Load(), atShutdown)
		}
	}
}
