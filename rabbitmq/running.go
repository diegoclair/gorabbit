package rabbitmq

import (
	"context"
	"sync"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
)

type runningDelivery struct {
	ctx         context.Context
	messageType string
	messageID   string
	startedAt   time.Time
}

// runningDeliveries answers which deliveries a shutdown would cut.
type runningDeliveries struct {
	mu  sync.Mutex
	all map[*runningDelivery]struct{}
}

func (r *runningDeliveries) add(ctx context.Context, msg *amqp091.Delivery) (remove func()) {
	delivery := &runningDelivery{ctx: ctx, messageType: msg.Type, messageID: msg.MessageId, startedAt: time.Now()}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.all == nil {
		r.all = map[*runningDelivery]struct{}{}
	}
	r.all[delivery] = struct{}{}

	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.all, delivery)
	}
}

func (r *runningDeliveries) list() []*runningDelivery {
	r.mu.Lock()
	defer r.mu.Unlock()

	deliveries := make([]*runningDelivery, 0, len(r.all))
	for delivery := range r.all {
		deliveries = append(deliveries, delivery)
	}

	return deliveries
}
