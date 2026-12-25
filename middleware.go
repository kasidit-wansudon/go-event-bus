package eventbus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Handler is a handler as middleware sees it, without its event type.
type Handler func(ctx context.Context, event any) error

// Middleware wraps a handler. It runs once per event and handler, so a retry
// repeats only the handler that failed and not its neighbours.
type Middleware func(next Handler) Handler

// LoggingMiddleware logs every handled event: failures as errors, the rest at
// debug level. It logs the type of the event, never its content.
func LoggingMiddleware(logger *slog.Logger) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, event any) error {
			start := time.Now()
			err := next(ctx, event)
			attrs := []slog.Attr{slog.String("event", fmt.Sprintf("%T", event)), slog.Duration("took", time.Since(start))}
			level := slog.LevelDebug
			if err != nil {
				level = slog.LevelError
				attrs = append(attrs, slog.Any("error", err))
			}
			logger.LogAttrs(ctx, level, "event handled", attrs...)
			return err
		}
	}
}

const maxRetryDelay = time.Minute

// RetryMiddleware calls the handler up to attempts times. It waits delay after
// the first failure and twice as long after each further one, at most a minute
// (or delay, if that is longer). It gives up early when the context ends, and
// returns the last error of the handler.
//
// For a synchronous handler the publisher waits through all of this.
func RetryMiddleware(attempts int, delay time.Duration) Middleware {
	limit := max(delay, maxRetryDelay)
	return func(next Handler) Handler {
		return func(ctx context.Context, event any) error {
			wait := delay
			for n := 1; ; n++ {
				err := next(ctx, event)
				if err == nil || n >= attempts || ctx.Err() != nil {
					return err
				}
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return err
				}
				wait = min(wait*2, limit)
			}
		}
	}
}

// DeadLetterMiddleware passes events whose handler failed to save. When save
// returns nil the error counts as dealt with; otherwise both errors are
// returned.
//
// Put it before RetryMiddleware in the list. Behind it, it would collect the
// event after the first attempt and leave nothing to retry.
//
// The context given to save is not cancelled, so that events can be stored
// while a shutdown is cutting off their handlers.
func DeadLetterMiddleware(save func(ctx context.Context, event any, err error) error) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, event any) error {
			err := next(ctx, event)
			if err == nil {
				return nil
			}
			if saveErr := save(context.WithoutCancel(ctx), event, err); saveErr != nil {
				return errors.Join(err, saveErr)
			}
			return nil
		}
	}
}
