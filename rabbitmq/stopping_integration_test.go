package rabbitmq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"

	"github.com/diegoclair/gorabbit"
)

type stopDeferExchange struct{}

func (stopDeferExchange) Name() string { return "stop-defer-events" }

type stopDeferEvent struct {
	gorabbit.Msg[stopDeferExchange]
	ID string `json:"id"`
}

type stopCutExchange struct{}

func (stopCutExchange) Name() string { return "stop-cut-events" }

type stopCutEvent struct {
	gorabbit.Msg[stopCutExchange]
	ID string `json:"id"`
}

type stopPrefetchExchange struct{}

func (stopPrefetchExchange) Name() string { return "stop-prefetch-events" }

type stopPrefetchEvent struct {
	gorabbit.Msg[stopPrefetchExchange]
	ID string `json:"id"`
}

type stopReconnectExchange struct{}

func (stopReconnectExchange) Name() string { return "stop-reconnect-events" }

type stopReconnectEvent struct {
	gorabbit.Msg[stopReconnectExchange]
	ID string `json:"id"`
}

type deliveryHeadersKey struct{}

// The handler never sees the delivery, so its headers reach the test this way.
type deliveryHeadersCarrier struct{}

func (deliveryHeadersCarrier) FromContext(context.Context) map[string]any { return nil }

func (deliveryHeadersCarrier) ToContext(_ context.Context, headers map[string]any) context.Context {
	return context.WithValue(context.Background(), deliveryHeadersKey{}, headers)
}

func TestIntegrationWorkDeferredAtTheStopIsFinishedByTheNextClient(t *testing.T) {
	skipWithoutBroker(t)
	t.Parallel()

	const queue = "stop-defer-queue"
	withRetry := func(s *ConsumerSetup[stopDeferExchange]) *ConsumerSetup[stopDeferExchange] {
		return s.WithRetry(3, 200*time.Millisecond, nil).WithHeaderCarrier(deliveryHeadersCarrier{})
	}

	outgoing := newConsumer(t, queue, withRetry)
	failed := false
	unitDone := make(chan string, 1)
	proceed := make(chan struct{})
	require.NoError(t, Subscribe(context.Background(), outgoing, stopDeferEvent{},
		func(ctx context.Context, msg stopDeferEvent) error {
			if !failed {
				failed = true
				return errors.New("a real failure, counted before the stop")
			}
			for {
				unitDone <- msg.ID
				<-proceed
				if gorabbit.Stopping(ctx) {
					return gorabbit.Defer(errors.New("the rest belongs to the next process"))
				}
			}
		}))

	running, stop := context.WithCancel(context.Background())
	defer stop()
	outgoing.Start(running)

	producer := newProducer[stopDeferExchange](t, gorabbit.NewMemoryCache())
	require.NoError(t, producer.Publish(context.Background(), stopDeferEvent{ID: "long"}))
	waitForMessageWithin(t, unitDone, handlerArrival)

	stop()
	close(proceed)
	outgoing.Close()
	require.Empty(t, unitDone, "the handler started another unit after the stop")

	incoming := newConsumer(t, queue, withRetry)
	retries := make(chan any, 1)
	require.NoError(t, Subscribe(context.Background(), incoming, stopDeferEvent{},
		func(ctx context.Context, _ stopDeferEvent) error {
			headers, _ := ctx.Value(deliveryHeadersKey{}).(map[string]any)
			retries <- headers[retryCountHeaderKey]
			return nil
		}))
	incoming.Start(context.Background())

	select {
	case count := <-retries:
		require.EqualValues(t, 1, count, "the deferral at the stop spent a retry")
	case <-time.After(handlerArrival):
		t.Fatal("the next client never received the deferred message")
	}
	requireQueueDrains(t, queue)
}

func TestIntegrationADeliveryTheDrainCutIsNamedAndComesBack(t *testing.T) {
	skipWithoutBroker(t)
	t.Parallel()

	const queue = "stop-cut-queue"
	logger := &recordingLogger{}
	outgoing := newConsumer(t, queue, func(s *ConsumerSetup[stopCutExchange]) *ConsumerSetup[stopCutExchange] {
		return s.WithPrefetchCount(3).WithConcurrency(2).WithDrainTimeout(200 * time.Millisecond).WithLogger(logger)
	})

	arrived := make(chan string, 3)
	held := make(chan struct{})
	t.Cleanup(sync.OnceFunc(func() { close(held) }))
	require.NoError(t, Subscribe(context.Background(), outgoing, stopCutEvent{},
		func(_ context.Context, msg stopCutEvent) error {
			arrived <- msg.ID
			if msg.ID != "finishes" {
				<-held
			}
			return nil
		}))
	outgoing.Start(context.Background())

	producer := newProducer[stopCutExchange](t, gorabbit.NewMemoryCache())
	require.NoError(t, producer.Publish(context.Background(), stopCutEvent{ID: "finishes"}))
	waitForMessageWithin(t, arrived, handlerArrival)

	// Both workers held at once prove the first delivery has left its own.
	stuck := map[string]struct{}{"stuck-a": {}, "stuck-b": {}}
	for id := range stuck {
		require.NoError(t, producer.Publish(context.Background(), stopCutEvent{ID: id}))
	}
	for range stuck {
		waitForMessageWithin(t, arrived, handlerArrival)
	}

	closing := time.Now()
	outgoing.Close()
	require.Less(t, time.Since(closing), 10*time.Second, "the drain ran past the timeout it was given")

	cut := logger.allFieldsOf("gorabbit: closing while a handler is still running")
	require.Len(t, cut, len(stuck))
	require.NotEqual(t, cut[0]["message_id"], cut[1]["message_id"])
	for _, fields := range cut {
		require.Equal(t, queue, fields["queue"])
		require.Equal(t, "stopCutEvent", fields["message_type"])
		require.NotEmpty(t, fields["message_id"])
		require.GreaterOrEqual(t, fields["running_for"], 200*time.Millisecond)
		require.Equal(t, gorabbit.ErrDeliveryCut, fields["error"])
	}

	incoming := newConsumer[stopCutExchange](t, queue)
	finished := make(chan string, 3)
	require.NoError(t, Subscribe(context.Background(), incoming, stopCutEvent{},
		collectIDs(finished, func(msg stopCutEvent) string { return msg.ID })))
	incoming.Start(context.Background())
	requireEachOnce(t, finished, stuck, absenceWindow)
}

func TestIntegrationPrefetchedDeliveriesWaitForTheNextClient(t *testing.T) {
	skipWithoutBroker(t)
	t.Parallel()

	const queue = "stop-prefetch-queue"
	outgoing := newConsumer(t, queue, func(s *ConsumerSetup[stopPrefetchExchange]) *ConsumerSetup[stopPrefetchExchange] {
		return s.WithPrefetchCount(10)
	})

	arrived := make(chan string, 10)
	proceed := make(chan struct{})
	require.NoError(t, Subscribe(context.Background(), outgoing, stopPrefetchEvent{},
		func(_ context.Context, msg stopPrefetchEvent) error {
			arrived <- msg.ID
			<-proceed
			return nil
		}))
	running, stop := context.WithCancel(context.Background())
	defer stop()
	outgoing.Start(running)

	producer := newProducer[stopPrefetchExchange](t, gorabbit.NewMemoryCache())
	published := map[string]struct{}{"0": {}, "1": {}, "2": {}, "3": {}}
	for _, id := range []string{"0", "1", "2", "3"} {
		require.NoError(t, producer.Publish(context.Background(), stopPrefetchEvent{ID: id}))
	}
	first := waitForMessageWithin(t, arrived, handlerArrival)
	delete(published, first)
	requireQueueEventually(t, queue, func(q amqp091.Queue) bool { return q.Messages == 0 },
		"every message to be prefetched")

	stop()
	close(proceed)
	outgoing.Close()
	require.Empty(t, arrived, "a prefetched delivery entered a handler after the stop")

	incoming := newConsumer[stopPrefetchExchange](t, queue)
	finished := make(chan string, 10)
	require.NoError(t, Subscribe(context.Background(), incoming, stopPrefetchEvent{},
		collectIDs(finished, func(msg stopPrefetchEvent) string { return msg.ID })))
	incoming.Start(context.Background())
	requireEachOnce(t, finished, published, absenceWindow)
}

func TestIntegrationAReconnectDoesNotTellTheHandlerToStop(t *testing.T) {
	skipWithoutBroker(t)
	t.Parallel()

	const queue = "stop-reconnect-queue"
	logger := &recordingLogger{}
	consumer := newConsumer(t, queue, func(s *ConsumerSetup[stopReconnectExchange]) *ConsumerSetup[stopReconnectExchange] {
		return s.WithReconnectDelay(50 * time.Millisecond).WithLogger(logger)
	})

	handlerCtx := make(chan context.Context, 2)
	proceed := make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	t.Cleanup(release)
	require.NoError(t, Subscribe(context.Background(), consumer, stopReconnectEvent{},
		func(ctx context.Context, _ stopReconnectEvent) error {
			handlerCtx <- ctx
			<-proceed
			return nil
		}))
	consumer.Start(context.Background())

	producer := newProducer[stopReconnectExchange](t, gorabbit.NewMemoryCache())
	require.NoError(t, producer.Publish(context.Background(), stopReconnectEvent{ID: "outlives"}))

	var ctx context.Context
	select {
	case ctx = <-handlerCtx:
	case <-time.After(handlerArrival):
		t.Fatal("the message never reached its handler")
	}

	dropLiveConnection(t, consumer)
	require.Eventually(t, func() bool { return logger.count(connectedLogLine) == 2 && consumer.Connected() },
		handlerArrival, 10*time.Millisecond, "the client never reconnected")
	require.False(t, gorabbit.Stopping(ctx), "an outage told the handler to stop")

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		consumer.Close()
	}()
	require.Eventually(t, func() bool { return gorabbit.Stopping(ctx) }, handlerArrival, 10*time.Millisecond,
		"a handler that outlived a reconnect was not told of the shutdown")
	release()
	<-closed
}
