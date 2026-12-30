package rabbitmq

import (
	"context"
	"encoding/json/v2"
	"errors"
	"testing"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"

	"github.com/diegoclair/gorabbit"
)

type ackRecorder struct{ acked chan struct{} }

func (a *ackRecorder) Ack(uint64, bool) error {
	close(a.acked)
	return nil
}
func (a *ackRecorder) Nack(uint64, bool, bool) error { return nil }
func (a *ackRecorder) Reject(uint64, bool) error     { return nil }

func TestAShutdownLeavesTheDeliveryInAHandlerToFinishAndCloseWaitsForIt(t *testing.T) {
	c := newTestConsumer(NewSetup[ordersExchange](unreachableURL, "app").WithConsumer("app-queue"))

	inHandler := make(chan context.Context, 1)
	release := make(chan struct{})
	require.NoError(t, Subscribe(context.Background(), c, orderCreated{},
		func(ctx context.Context, _ orderCreated) error {
			inHandler <- ctx
			<-release
			return nil
		}))

	body, err := json.Marshal(orderCreated{OrderID: "1"})
	require.NoError(t, err)
	ack := &ackRecorder{acked: make(chan struct{})}
	deliveries := make(chan amqp091.Delivery, 1)
	deliveries <- amqp091.Delivery{Exchange: "orders", RoutingKey: "orderCreated", Body: body, Acknowledger: ack}

	// One worker standing in for the generation consume starts once connected.
	ctx, shutdown := context.WithCancel(context.Background())
	c.consumerWg.Add(1)
	go func() {
		defer c.consumerWg.Done()
		c.runWorker(ctx, deliveries)
	}()

	var handlerCtx context.Context
	select {
	case handlerCtx = <-inHandler:
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery never reached its handler")
	}
	require.False(t, gorabbit.Stopping(handlerCtx), "a consumer nobody stopped told its handler to stop")

	shutdown()
	require.True(t, gorabbit.Stopping(handlerCtx), "the handler was not told of the shutdown")
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		c.Close()
	}()

	select {
	case <-closed:
		t.Fatal("Close returned while a handler still held its delivery")
	case <-ack.acked:
		t.Fatal("the delivery was acked before its handler returned")
	case <-time.After(100 * time.Millisecond):
	}
	require.NoError(t, handlerCtx.Err(), "the shutdown cancelled the handler it should let finish")

	close(release)
	select {
	case <-ack.acked:
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery that finished was never acked")
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close never returned after the handler finished")
	}
}

func TestCloseAloneTellsTheHandlerToStop(t *testing.T) {
	c := newTestConsumer(NewSetup[ordersExchange](unreachableURL, "app").WithConsumer("app-queue"))

	var before, after bool
	require.NoError(t, Subscribe(context.Background(), c, orderCreated{},
		func(ctx context.Context, _ orderCreated) error {
			before = gorabbit.Stopping(ctx)
			c.Close()
			after = gorabbit.Stopping(ctx)
			return nil
		}))

	require.NoError(t, c.processMessage(context.Background(), orderDelivery(t)))
	require.False(t, before)
	require.True(t, after)
}

// A select with the stop and a delivery both ready picks either one, so a single
// round could pass by luck.
func TestAStoppedWorkerNeverHandsADeliveryToItsHandler(t *testing.T) {
	c := newTestConsumer(NewSetup[ordersExchange](unreachableURL, "app").WithConsumer("app-queue"))

	handled := 0
	require.NoError(t, Subscribe(context.Background(), c, orderCreated{},
		func(context.Context, orderCreated) error {
			handled++
			return nil
		}))

	requireNoneHandled := func(ctx context.Context, stop string) {
		for range 100 {
			deliveries := make(chan amqp091.Delivery, 1)
			deliveries <- orderDelivery(t)
			c.runWorker(ctx, deliveries)
		}
		require.Zero(t, handled, "a delivery entered a handler after %s", stop)
	}

	stopped, stop := context.WithCancel(context.Background())
	stop()
	requireNoneHandled(stopped, "the Start context was cancelled")

	c.Close()
	requireNoneHandled(context.Background(), "Close alone")
}

// Its Warn holds the worker between writing the retry count and giving the
// delivery up, and never tells the test it got there: a signal would order the
// two goroutines and hide the race from the detector.
type headerReadingLogger struct {
	gorabbit.Logger
	release chan struct{}
}

func (l headerReadingLogger) Warn(context.Context, string, ...any) { <-l.release }

func (l headerReadingLogger) Error(ctx context.Context, _ string, _ ...any) {
	headers, _ := ctx.Value(deliveryHeadersKey{}).(map[string]any)
	_ = headers[retryCountHeaderKey]
}

func TestTheHeadersACarrierKeepsAreNeverWrittenByARetry(t *testing.T) {
	logger := headerReadingLogger{Logger: gorabbit.NoopLogger(), release: make(chan struct{})}
	c := newTestConsumer(NewSetup[ordersExchange](unreachableURL, "app").WithConsumer("app-queue").
		WithRetry(3, time.Second, nil).WithHeaderCarrier(deliveryHeadersCarrier{}).WithLogger(logger))

	inHandler := make(chan context.Context, 1)
	fail := make(chan struct{})
	require.NoError(t, Subscribe(context.Background(), c, orderCreated{},
		func(ctx context.Context, _ orderCreated) error {
			inHandler <- ctx
			<-fail
			return errors.New("asks for a retry")
		}))

	msg := orderDelivery(t)
	msg.Headers = amqp091.Table{"tenant": "a"}
	processed := make(chan struct{})
	go func() {
		defer close(processed)
		_ = c.processMessage(context.Background(), msg)
	}()
	handlerCtx := <-inHandler

	close(fail)
	c.logCutDeliveries()
	close(logger.release)
	<-processed

	require.Equal(t, map[string]any{"tenant": "a"}, handlerCtx.Value(deliveryHeadersKey{}))
}

func orderDelivery(t *testing.T) amqp091.Delivery {
	t.Helper()

	body, err := json.Marshal(orderCreated{OrderID: "1"})
	require.NoError(t, err)

	return amqp091.Delivery{
		Exchange: "orders", RoutingKey: "orderCreated", Body: body,
		Acknowledger: &ackRecorder{acked: make(chan struct{})},
	}
}
