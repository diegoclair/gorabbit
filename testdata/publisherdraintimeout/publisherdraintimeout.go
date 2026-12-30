// Package publisherdraintimeout must not compile: only a client with a queue has
// deliveries to drain, which is what
// TestConsumerOptionsOnAPublisherDoNotCompile asserts by building this package.
package publisherdraintimeout

import (
	"time"

	"github.com/diegoclair/gorabbit/rabbitmq"
	"github.com/diegoclair/gorabbit/testdata/orders"
)

func New(amqpURL string) *rabbitmq.Setup[orders.Exchange] {
	return rabbitmq.NewSetup[orders.Exchange](amqpURL, "orders-api").
		WithDrainTimeout(time.Minute)
}
