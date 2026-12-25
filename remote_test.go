package eventbus_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
)

// wire is a synchronous stand-in for a broker.
type wire struct {
	handlers map[string][]func([]byte)
	sent     []string
	fail     error
	closed   int
}

func (w *wire) Publish(_ context.Context, topic string, payload []byte) error {
	if w.fail != nil {
		return w.fail
	}
	w.sent = append(w.sent, topic+" "+string(payload))
	for _, h := range w.handlers[topic] {
		h(payload)
	}
	return nil
}

func (w *wire) Subscribe(_ context.Context, topic string, h func([]byte)) error {
	if w.fail != nil {
		return w.fail
	}
	if w.handlers == nil {
		w.handlers = map[string][]func([]byte){}
	}
	w.handlers[topic] = append(w.handlers[topic], h)
	return nil
}

func (w *wire) Close() error { w.closed++; return nil }

// The same event as the other service declares it.
type foreignOrder struct {
	ID   string
	Note string `json:",omitempty"`
}

func TestEventsCrossProcessesOnce(t *testing.T) {
	w := &wire{}
	a := eventbus.New(eventbus.WithAdapter(w), eventbus.WithTopic[orderCreated]("order"))
	b := eventbus.New(eventbus.WithAdapter(w), eventbus.WithTopic[foreignOrder]("order"))
	var atA, atB []string
	for range 2 { // two handlers, still one subscription on the wire
		got(t)(eventbus.Subscribe(a, func(_ context.Context, e orderCreated) error { atA = append(atA, e.ID); return nil }))
	}
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e any) error {
		atB = append(atB, e.(foreignOrder).ID)
		return nil
	}))
	got(t)(eventbus.Subscribe(b, func(context.Context, userDeleted) error { return nil }))
	if len(w.handlers) != 1 || len(w.handlers["order"]) != 2 {
		t.Fatalf("subscribed on the wire to %v, want \"order\" once per bus", w.handlers)
	}

	publish(t, a, orderCreated{"X"})
	publish(t, b, foreignOrder{ID: "Y"})
	if strings.Join(atA, "") != "XXYY" || strings.Join(atB, "") != "XY" {
		t.Errorf("a got %v, b got %v; want X X Y Y and X Y", atA, atB)
	}

	publish(t, a, userDeleted{1}) // has no topic
	if len(w.sent) != 2 {
		t.Errorf("an event without a topic left the process: %v", w.sent)
	}
	shutdown(t, a)
	shutdown(t, a)
	if w.closed != 1 {
		t.Errorf("adapter closed %d times", w.closed)
	}
}

func TestAdapterFailures(t *testing.T) {
	down := errors.New("broker down")
	w := &wire{fail: down}
	b := eventbus.New(eventbus.WithAdapter(w), eventbus.WithTopic[orderCreated]("order"))
	calls := 0
	count := func(context.Context, orderCreated) error { calls++; return nil }

	if _, err := eventbus.Subscribe(b, count); !errors.Is(err, down) {
		t.Errorf("Subscribe = %v, want the adapter's error", err)
	}
	w.fail = nil
	got(t)(eventbus.Subscribe(b, count))
	w.fail = down
	if err := eventbus.Publish(b, t.Context(), orderCreated{}); !errors.Is(err, down) {
		t.Errorf("Publish = %v, want the adapter's error", err)
	}
	if calls != 1 {
		t.Errorf("local handler ran %d times, want 1: neither lost with the broker nor left over from the failed Subscribe", calls)
	}
}

func TestBadPayloadsAreReportedNotFatal(t *testing.T) {
	w := &wire{}
	var reported []error
	b := eventbus.New(eventbus.WithAdapter(w), eventbus.WithTopic[orderCreated]("order"),
		eventbus.WithErrorHandler(func(_ any, err error) { reported = append(reported, err) }))
	got(t)(eventbus.Subscribe(b, func(_ context.Context, e orderCreated) error {
		if e.ID != "fine" {
			t.Errorf("handler got %+v", e)
		}
		return errors.New("handler error")
	}))
	receive := w.handlers["order"][0]
	for _, p := range []string{"", "garbage", "null", `{"from":"x"}`, `{"from":"x","event":{"ID":5}}`} {
		receive([]byte(p))
	}
	receive([]byte(`{"from":"x","event":{"ID":"fine","unknown":true}}`))
	if len(reported) != 6 || !strings.Contains(reported[0].Error(), `"order"`) {
		t.Errorf("%d errors reported, want 6: %v", len(reported), reported)
	}
}

func TestLateRemoteEventsAreIgnoredAfterShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &wire{}
		b := eventbus.New(eventbus.WithAdapter(w), eventbus.WithTopic[orderCreated]("order"))
		handled := 0
		got(t)(eventbus.SubscribeAsync(b, func(context.Context, orderCreated) error {
			time.Sleep(time.Second)
			handled++
			return nil
		}))
		receive := w.handlers["order"][0]
		receive([]byte(`{"from":"x","event":{"ID":"early"}}`))
		shutdown(t, b)
		receive([]byte(`{"from":"x","event":{"ID":"late"}}`))
		if handled != 1 {
			t.Errorf("handled %d, want the one before Shutdown", handled)
		}
	})
}

func TestTopicMistakesPanicEarly(t *testing.T) {
	for name, opts := range map[string][]eventbus.Option{
		"name used twice": {eventbus.WithTopic[orderCreated]("a"), eventbus.WithTopic[userDeleted]("a")},
		"type used twice": {eventbus.WithTopic[orderCreated]("a"), eventbus.WithTopic[orderCreated]("b")},
		"interface":       {eventbus.WithTopic[any]("a")},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("New accepted it")
				}
			}()
			eventbus.New(opts...)
		})
	}
}
