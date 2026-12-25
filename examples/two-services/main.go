// Command two-services lets a shop and a warehouse talk over Redis. Both run
// in this process, but share nothing except the Redis address. Set REDIS_ADDR
// to use a real server; otherwise the example starts an in-memory stand-in.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	eventbus "github.com/kasidit-wansudon/go-event-bus"
	"github.com/kasidit-wansudon/go-event-bus/redisadapter"
)

// The two services do not share Go types, only the topic and the JSON fields.
type (
	orderCreated struct {
		ID    string `json:"id"`
		Total int    `json:"total_cents"`
	}
	incomingOrder struct {
		ID string `json:"id"`
	}
	parcelSent struct {
		Order string `json:"order"`
	}
)

func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		server, err := miniredis.Run()
		check(err)
		defer server.Close()
		addr = server.Addr()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	shop := connect(addr,
		eventbus.WithTopic[orderCreated]("order.created"),
		eventbus.WithTopic[parcelSent]("parcel.sent"))
	warehouse := connect(addr,
		eventbus.WithTopic[incomingOrder]("order.created"),
		eventbus.WithTopic[parcelSent]("parcel.sent"))

	_, err := eventbus.Subscribe(warehouse, func(ctx context.Context, o incomingOrder) error {
		fmt.Println("warehouse: packing", o.ID)
		return eventbus.Publish(warehouse, ctx, parcelSent{Order: o.ID})
	})
	check(err)

	sent := make(chan string)
	_, err = eventbus.Subscribe(shop, func(ctx context.Context, p parcelSent) error {
		sent <- p.Order
		return nil
	})
	check(err)

	fmt.Println("shop: new order ORD-001")
	check(eventbus.Publish(shop, ctx, orderCreated{ID: "ORD-001", Total: 9999}))
	select {
	case id := <-sent:
		fmt.Println("shop: parcel on its way for", id)
	case <-ctx.Done():
		log.Fatal("no answer from the warehouse")
	}
	check(shop.Shutdown(ctx))
	check(warehouse.Shutdown(ctx))
}

func connect(addr string, topics ...eventbus.Option) *eventbus.Bus {
	client := redis.NewClient(&redis.Options{Addr: addr})
	return eventbus.New(append(topics, eventbus.WithAdapter(redisadapter.New(client, "shop")))...)
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
