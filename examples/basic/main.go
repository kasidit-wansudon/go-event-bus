// Command basic shows one event reaching a synchronous handler, an
// asynchronous handler that fails for a while, and an audit log.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
)

type OrderCreated struct {
	OrderID string
	Amount  float64
}

func main() {
	bus := eventbus.New(eventbus.WithMiddleware(
		eventbus.DeadLetterMiddleware(func(ctx context.Context, event any, err error) error {
			fmt.Printf("dead letter  %+v: %v\n", event, err)
			return nil
		}),
		eventbus.RetryMiddleware(3, 20*time.Millisecond),
	))

	// Runs inside Publish; its error would be returned by Publish.
	subscribe(eventbus.Subscribe(bus, func(ctx context.Context, e OrderCreated) error {
		fmt.Printf("inventory    reserved for %s\n", e.OrderID)
		return nil
	}))

	// Runs on its own goroutine. The mail server refuses the first two tries,
	// and never accepts mail for ORD-002.
	tries := 0
	subscribe(eventbus.SubscribeAsync(bus, func(ctx context.Context, e OrderCreated) error {
		tries++
		if tries < 3 || e.OrderID == "ORD-002" {
			return errors.New("mail server is busy")
		}
		fmt.Printf("mail         %s, $%.2f, sent at try %d\n", e.OrderID, e.Amount, tries)
		return nil
	}))

	// An interface type receives every event that implements it.
	subscribe(eventbus.Subscribe(bus, func(ctx context.Context, e any) error {
		fmt.Printf("audit        %T\n", e)
		return nil
	}))

	for _, e := range []OrderCreated{{"ORD-001", 99.99}, {"ORD-002", 12.50}} {
		if err := eventbus.Publish(bus, context.Background(), e); err != nil {
			log.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := bus.Shutdown(ctx); err != nil { // waits for the mails
		log.Fatal(err)
	}
}

func subscribe(_ *eventbus.Subscription, err error) {
	if err != nil {
		log.Fatal(err)
	}
}
