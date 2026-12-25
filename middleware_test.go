package eventbus_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
)

func TestMiddlewareOrder(t *testing.T) {
	var log []string
	tag := func(name string) eventbus.Middleware {
		return func(next eventbus.Handler) eventbus.Handler {
			return func(ctx context.Context, event any) error {
				log = append(log, name+" in")
				defer func() { log = append(log, name+" out") }()
				return next(ctx, event)
			}
		}
	}
	b := eventbus.New(eventbus.WithMiddleware(tag("a"), tag("b")), eventbus.WithMiddleware(tag("c")))
	got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { log = append(log, "handler"); return nil }))
	publish(t, b, orderCreated{})
	want := []string{"a in", "b in", "c in", "handler", "c out", "b out", "a out"}
	if !slices.Equal(log, want) {
		t.Errorf("got %v, want %v", log, want)
	}
}

func TestRetry(t *testing.T) {
	const s = time.Second
	for name, tc := range map[string]struct {
		attempts, failures int
		delay              time.Duration
		wantTries          []time.Duration // when each try happens
		wantErr            bool
	}{
		"succeeds at last":  {4, 3, s, []time.Duration{0, 1 * s, 3 * s, 7 * s}, false},
		"gives up":          {3, 99, s, []time.Duration{0, 1 * s, 3 * s}, true},
		"no need":           {3, 0, s, []time.Duration{0}, false},
		"zero is one":       {0, 99, s, []time.Duration{0}, true},
		"delay is capped":   {4, 99, 40 * s, []time.Duration{0, 40 * s, 100 * s, 160 * s}, true},
		"long delay stands": {3, 99, 90 * s, []time.Duration{0, 90 * s, 180 * s}, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := eventbus.New(eventbus.WithMiddleware(eventbus.RetryMiddleware(tc.attempts, tc.delay)))
				start := time.Now()
				var tries []time.Duration
				got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error {
					tries = append(tries, time.Since(start))
					if len(tries) <= tc.failures {
						panic("a panic is retried like an error")
					}
					return nil
				}))
				neighbour := 0
				got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { neighbour++; return nil }))

				err := eventbus.Publish(b, t.Context(), orderCreated{})
				if (err != nil) != tc.wantErr {
					t.Errorf("err = %v, want error: %v", err, tc.wantErr)
				}
				if !slices.Equal(tries, tc.wantTries) {
					t.Errorf("tries at %v, want %v", tries, tc.wantTries)
				}
				if neighbour != 1 {
					t.Errorf("the healthy handler ran %d times, want once", neighbour)
				}
			})
		})
	}
}

func TestRetryStopsWithThePublisher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := eventbus.New(eventbus.WithMiddleware(eventbus.RetryMiddleware(10, time.Minute)))
		cause := errors.New("no")
		got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { return cause }))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		if err := eventbus.Publish(b, ctx, orderCreated{}); !errors.Is(err, cause) {
			t.Errorf("err = %v, want the error of the handler", err)
		}
		if d := time.Since(start); d != 5*time.Second {
			t.Errorf("stopped after %v, want 5s", d)
		}
	})
}

func TestDeadLetterThatCannotBeSaved(t *testing.T) {
	cause, full := errors.New("handler"), errors.New("disk full")
	b := eventbus.New(eventbus.WithMiddleware(
		eventbus.DeadLetterMiddleware(func(context.Context, any, error) error { return full })))
	got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { return cause }))
	if err := eventbus.Publish(b, t.Context(), orderCreated{}); !errors.Is(err, cause) || !errors.Is(err, full) {
		t.Errorf("err = %v, want both errors", err)
	}
}

func TestPanicInMiddlewareIsAnError(t *testing.T) {
	b := eventbus.New(eventbus.WithMiddleware(
		eventbus.DeadLetterMiddleware(func(context.Context, any, error) error { panic("no database") })))
	got(t)(eventbus.Subscribe(b, func(context.Context, orderCreated) error { return errors.New("no") }))
	var pe *eventbus.PanicError
	if err := eventbus.Publish(b, t.Context(), orderCreated{}); !errors.As(err, &pe) || pe.Value != "no database" {
		t.Errorf("err = %v, want the panic", err)
	}
}

func TestAsyncErrorsReachTheErrorHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cause := errors.New("no")
		var event any
		var reported error
		b := eventbus.New(eventbus.WithErrorHandler(func(e any, err error) { event, reported = e, err }))
		got(t)(eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error { return cause }))
		publish(t, b, orderCreated{"A"})
		shutdown(t, b)
		if event != (orderCreated{"A"}) || !errors.Is(reported, cause) {
			t.Errorf("reported %v for %v", reported, event)
		}
	})
}

func TestLoggingLeavesOutTheContent(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	b := eventbus.New(eventbus.WithMiddleware(eventbus.LoggingMiddleware(logger)))
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e orderCreated) error {
		if e.ID == "secret-2" {
			return errors.New("no stock")
		}
		return nil
	}))
	eventbus.Publish(b, t.Context(), orderCreated{"secret-1"})
	eventbus.Publish(b, t.Context(), orderCreated{"secret-2"})
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "DEBUG") || !strings.Contains(lines[1], "ERROR") ||
		!strings.Contains(lines[1], "no stock") || !strings.Contains(lines[0], "eventbus_test.orderCreated") {
		t.Errorf("log:\n%s", out.String())
	}
	if strings.Contains(out.String(), "secret") {
		t.Error("the log contains the content of an event")
	}
}
