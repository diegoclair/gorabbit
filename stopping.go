package gorabbit

import (
	"context"
	"errors"
)

// ErrDeliveryCut marks the log line of a delivery the shutdown gave up on, so a logger can tell it from other failures.
var ErrDeliveryCut = errors.New("gorabbit: the drain timeout ran out with the handler still running")

type stopSignalsKey struct{}

// WithStopSignal is for a driver, which hides its shutdown from the handler's context and owes the handler that answer.
func WithStopSignal(ctx context.Context, signals ...<-chan struct{}) context.Context {
	return context.WithValue(ctx, stopSignalsKey{}, append(stopSignals(ctx), signals...))
}

// Stopping lets a handler with several units of work stop between two of them. The context itself is not cancelled, so
// a unit already started can finish.
func Stopping(ctx context.Context) bool {
	for _, signal := range stopSignals(ctx) {
		select {
		case <-signal:
			return true
		default:
		}
	}

	return false
}

func stopSignals(ctx context.Context) []<-chan struct{} {
	signals, _ := ctx.Value(stopSignalsKey{}).([]<-chan struct{})
	return signals[:len(signals):len(signals)]
}
