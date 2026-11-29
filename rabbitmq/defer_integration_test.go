package rabbitmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/diegoclair/gorabbit"
)

type deferExchange struct{}

func (deferExchange) Name() string { return "defer-events" }

type deferEvent struct {
	gorabbit.Msg[deferExchange]
	ID string `json:"id"`
}

type deferCountExchange struct{}

func (deferCountExchange) Name() string { return "defer-count-events" }

type deferCountEvent struct {
	gorabbit.Msg[deferCountExchange]
	ID string `json:"id"`
}

// A message held back more times than its retries allow is still delivered: waiting is not failing, so a deferral
// never moves it toward the dead-letter queue.
func TestIntegrationADeferralOutlastingTheRetriesIsStillDelivered(t *testing.T) {
	skipWithoutBroker(t)
	t.Parallel()

	const queue = "defer-outlasts-queue"
	ctx := context.Background()
	var attempts atomic.Int32
	delivered := make(chan string, 1)

	consumer := newConsumer[deferExchange](t, queue,
		func(s *ConsumerSetup[deferExchange]) *ConsumerSetup[deferExchange] {
			return s.WithRetry(2, 200*time.Millisecond, nil)
		})
	require.NoError(t, Subscribe(ctx, consumer, deferEvent{}, func(_ context.Context, msg deferEvent) error {
		if attempts.Add(1) <= 6 {
			return gorabbit.Defer(errors.New("the vendor's pace holds it back"))
		}
		delivered <- msg.ID
		return nil
	}))
	consumer.Start(ctx)

	producer := newProducer[deferExchange](t, gorabbit.NewMemoryCache())
	require.NoError(t, producer.Publish(ctx, deferEvent{ID: "held"}))

	require.Equal(t, "held", waitForMessageWithin(t, delivered, 20*time.Second))
	require.EqualValues(t, 7, attempts.Load())
	_, dead := consumeWithin(t, queue+".dlq", absenceWindow)
	require.False(t, dead, "a deferred message must never be dead-lettered")
}

// Deferrals between failures leave the count of real failures as it was: the message still dead-letters once its
// failures alone pass the limit.
func TestIntegrationADeferralLeavesTheRealFailuresCounting(t *testing.T) {
	skipWithoutBroker(t)
	t.Parallel()

	const queue = "defer-counts-queue"
	ctx := context.Background()
	var attempts, failures atomic.Int32

	consumer := newConsumer[deferCountExchange](t, queue,
		func(s *ConsumerSetup[deferCountExchange]) *ConsumerSetup[deferCountExchange] {
			return s.WithRetry(2, 200*time.Millisecond, nil)
		})
	require.NoError(t, Subscribe(ctx, consumer, deferCountEvent{}, func(context.Context, deferCountEvent) error {
		if attempts.Add(1)%2 == 1 {
			return gorabbit.Defer(errors.New("held back"))
		}
		failures.Add(1)
		return errors.New("a real failure")
	}))
	consumer.Start(ctx)

	producer := newProducer[deferCountExchange](t, gorabbit.NewMemoryCache())
	require.NoError(t, producer.Publish(ctx, deferCountEvent{ID: "fails"}))

	_, dead := consumeWithin(t, queue+".dlq", 20*time.Second)
	require.True(t, dead, "real failures past the limit still reach the dlq")
	require.EqualValues(t, 3, failures.Load(), "the first attempt and two retries, the deferrals counting none")
}
