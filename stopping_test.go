package gorabbit

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStopping(t *testing.T) {
	fired := make(chan struct{})
	close(fired)
	quiet := make(chan struct{})

	tests := map[string]struct {
		ctx  context.Context
		want bool
	}{
		"a context no driver touched":         {ctx: context.Background()},
		"no signal fired":                     {ctx: WithStopSignal(context.Background(), quiet)},
		"a nil signal never fires":            {ctx: WithStopSignal(context.Background(), (<-chan struct{})(nil))},
		"any of the signals fired":            {ctx: WithStopSignal(context.Background(), quiet, fired), want: true},
		"a signal added over one that fired":  {ctx: WithStopSignal(WithStopSignal(context.Background(), fired), quiet), want: true},
		"a context derived from the signaled": {ctx: context.WithoutCancel(WithStopSignal(context.Background(), fired)), want: true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tt.want, Stopping(tt.ctx))
			require.NoError(t, tt.ctx.Err())
		})
	}
}
