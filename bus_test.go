package eventbus_test

import (
    "context"
    "testing"

    eventbus "github.com/kasidit-wansudon/go-event-bus"
)

type OrderCreated struct {
    OrderID string
    Amount  float64
}

func TestPublishSubscribe(t *testing.T) {
    bus := eventbus.New()

    received := false
    eventbus.Subscribe(bus, func(ctx context.Context, e OrderCreated) error {
        received = true
        if e.OrderID != "ORD-001" {
            t.Errorf("expected ORD-001, got %s", e.OrderID)
        }
        return nil
    })

    err := eventbus.Publish(bus, context.Background(), OrderCreated{OrderID: "ORD-001", Amount: 99.99})
    if err != nil {
        t.Fatal(err)
    }
    _ = received
}
