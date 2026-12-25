package redisadapter_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
	"github.com/kasidit-wansudon/go-event-bus/redisadapter"
)

type ping struct{ N int }

func newBus(t *testing.T, addr, namespace string) *eventbus.Bus {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	b := eventbus.New(
		eventbus.WithAdapter(redisadapter.New(client, namespace)),
		eventbus.WithTopic[ping]("ping"))
	t.Cleanup(func() {
		b.Shutdown(context.Background())
		client.Close()
	})
	return b
}

func listen(t *testing.T, b *eventbus.Bus) <-chan int {
	t.Helper()
	ch := make(chan int, 100)
	if _, err := eventbus.Subscribe(b, func(_ context.Context, p ping) error { ch <- p.N; return nil }); err != nil {
		t.Fatal(err)
	}
	return ch
}

func want(t *testing.T, ch <-chan int, n int) {
	t.Helper()
	select {
	case got := <-ch:
		if got != n {
			t.Errorf("got event %d, want %d", got, n)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("event %d did not arrive", n)
	}
}

func server(t *testing.T) string {
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		return addr
	}
	return miniredis.RunT(t).Addr()
}

func TestDelivery(t *testing.T) {
	addr := server(t)
	sender, receiver := newBus(t, addr, "test"), newBus(t, addr, "test")
	stranger := newBus(t, addr, "other")
	own, there, elsewhere := listen(t, sender), listen(t, receiver), listen(t, stranger)

	// Right after Subscribe returned, nothing may be missed any more.
	for i := range 50 {
		if err := eventbus.Publish(sender, t.Context(), ping{i}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 50 {
		want(t, there, i)
		want(t, own, i)
	}
	// The sender hears its own events back from Redis and must skip them. An
	// event from the receiver, on the same channel, proves the echo has passed.
	if err := eventbus.Publish(receiver, t.Context(), ping{100}); err != nil {
		t.Fatal(err)
	}
	want(t, own, 100)
	if len(own) != 0 || len(elsewhere) != 0 {
		t.Errorf("%d events came twice, %d crossed into another namespace", len(own), len(elsewhere))
	}
}

func TestReconnect(t *testing.T) {
	s := miniredis.RunT(t)
	sender, receiver := newBus(t, s.Addr(), "test"), newBus(t, s.Addr(), "test")
	there := listen(t, receiver)

	s.Close()
	if err := eventbus.Publish(sender, t.Context(), ping{1}); err == nil {
		t.Error("Publish without a server succeeded")
	}
	if err := s.Restart(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.PubSubNumSub("test:ping")["test:ping"] == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the adapter did not subscribe again")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := eventbus.Publish(sender, t.Context(), ping{2}); err != nil {
		t.Fatal(err)
	}
	want(t, there, 2) // and event 1 is lost, as documented
}

func TestSubscribeReportsUnreachableServer(t *testing.T) {
	s := miniredis.RunT(t)
	addr := s.Addr()
	s.Close()
	b := newBus(t, addr, "test")
	if _, err := eventbus.Subscribe(b, func(context.Context, ping) error { return nil }); err == nil {
		t.Error("Subscribe succeeded without a server")
	}
}

func TestShutdownEndsTheSubscription(t *testing.T) {
	s := miniredis.RunT(t)
	b := newBus(t, s.Addr(), "test")
	listen(t, b)
	if err := b.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for s.PubSubNumSub("test:ping")["test:ping"] != 0 {
		if time.Now().After(deadline) {
			t.Fatal("still subscribed after Shutdown")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestClosedAdapterTakesNoSubscriptions(t *testing.T) {
	s := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: s.Addr()})
	defer client.Close()
	a := redisadapter.New(client, "test")
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Subscribe(t.Context(), "ping", func([]byte) {}); err == nil {
		t.Error("a closed adapter accepted a subscription that nobody will end")
	}
}
