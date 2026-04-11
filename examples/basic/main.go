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
        fmt.Printf("✅ Order received: %s ($%.2f)\n", e.OrderID, e.Amount)
        return nil
    })

    eventbus.Publish(bus, context.Background(), OrderCreated{OrderID: "ORD-001", Amount: 99.99})
}
