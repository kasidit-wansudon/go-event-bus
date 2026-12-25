# go-event-bus

An event bus for Go in which the type of an event is its address. Handlers can
run in the publisher's goroutine or behind a queue of their own, and chosen
events can cross to other processes over Redis pub/sub.

```
Publish(OrderCreated) ─┬─ sync handlers    run now, errors come back to you
                       ├─ async handlers   queue + goroutine each, in order
                       └─ adapter          only types that were given a topic
```

## Install

Needs Go 1.26 or newer.

```bash
go get github.com/kasidit-wansudon/go-event-bus
```

The package itself imports nothing but the standard library. The Redis client is
only compiled into programs that import `redisadapter`.

## Quick start

```go
package main

import (
	"context"
	"fmt"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
)

type OrderCreated struct {
	OrderID string
	Amount  float64
}

func main() {
	bus := eventbus.New()

	eventbus.Subscribe(bus, func(ctx context.Context, e OrderCreated) error {
		fmt.Printf("Order %s: $%.2f\n", e.OrderID, e.Amount)
		return nil
	})

	eventbus.Publish(bus, context.Background(), OrderCreated{OrderID: "ORD-001", Amount: 99.99})
	bus.Shutdown(context.Background())
}
```

Two larger programs, which handle their errors:

```bash
go run ./examples/basic         # sync, async, retry, dead letter, audit log
go run ./examples/two-services  # two buses over Redis; starts an in-memory
                                # server unless REDIS_ADDR is set
```

## Handlers

| | `Subscribe` | `SubscribeAsync` |
|---|---|---|
| runs | inside `Publish`, one after the other | on its own goroutine, one event at a time |
| errors go to | the caller of `Publish`, joined | `WithErrorHandler` (default: `slog`) |
| context | the publisher's | its values, without its deadline and cancellation |
| when slow | the publisher waits | up to `WithQueueSize` events wait (64), then the publisher |

One failing or panicking handler does not keep the event from the others. The
same goes for middleware.

A handler for an interface type gets every event that implements it, so
`Subscribe(bus, func(ctx context.Context, e any) error {...})` is an audit log.

Both functions return a `*Subscription`; call its `Unsubscribe` to stop. There is
no `Unsubscribe(bus, handler)`, because Go cannot compare functions: two closures
made on the same line would look alike.

## Middleware

Middleware wraps each handler separately, so a retry repeats only the handler
that failed. The first in the list is the outermost:

```go
bus := eventbus.New(eventbus.WithMiddleware(
	eventbus.LoggingMiddleware(slog.Default()),
	eventbus.DeadLetterMiddleware(saveFailedEvent), // after the last attempt
	eventbus.RetryMiddleware(3, time.Second),       // waits 1s, then 2s
))
```

The order of the last two matters: a dead letter handler *inside* the retry would
take the event away after the first attempt. Your own middleware is a
`func(next eventbus.Handler) eventbus.Handler`.

## Across processes

```go
bus := eventbus.New(
	eventbus.WithAdapter(redisadapter.New(redisClient, "shop")),
	eventbus.WithTopic[OrderCreated]("order.created"),
)
```

Only types with a topic leave the process. Events travel as JSON, so the services
need to agree on topic and field names but not on Go types. A bus skips the echo
of its own events, and never forwards what it received. `"shop"` is the prefix of
the Redis channels; services that should hear each other use the same one.

Other brokers fit behind the three methods of `eventbus.Adapter`.

## Shutdown

`Shutdown(ctx)` refuses new events and waits until the queues are empty. If `ctx`
ends first, running handlers and pending retries are cancelled, and each event
still in a queue fails with `ErrDropped`. That error takes the usual way through
the middleware, so a dead letter handler can store what was not handled.

## Limits

- Everything is in memory. A crash loses what is in the queues.
- **Redis pub/sub delivers at most once.** A process that is restarting or has
  lost its connection misses the events of that time. The Redis client also
  discards messages when handlers block a topic for more than a minute with 100
  messages waiting. Use `SubscribeAsync` for slow work, and a stream or a job
  queue for events that must not get lost.
- `Publish` returns nil when nobody listens. Pointer and value types are
  different types: a handler for `OrderCreated` does not get `*OrderCreated`.
- All handlers of an event share the same value. Do not modify what its pointers,
  slices and maps lead to.
- During a shutdown, handlers that publish follow-up events get `ErrClosed`.
- A handler called with `Subscribe` must not end its goroutine with
  `runtime.Goexit`, which `t.FailNow` does: for an event from another process,
  that is the goroutine that receives the topic.

## Tests

```bash
go test -race ./...
REDIS_ADDR=127.0.0.1:6379 go test -race ./redisadapter   # against a real Redis
```

Without `REDIS_ADDR`, the adapter is tested against
[miniredis](https://github.com/alicebob/miniredis), an in-memory server that
speaks the Redis protocol; the tests that stop and restart the server always use
it. The delivery test was also run against Redis 8.2.

## License

[MIT](LICENSE)
