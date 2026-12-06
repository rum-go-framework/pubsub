package pubsub_test

import (
	"context"
	"errors"
	"testing"

	"github.com/rum-go-framework/pubsub"
	"github.com/rum-go-framework/pubsub/pubsubtest"
)

func TestMemoryConformance(t *testing.T) {
	pubsubtest.Run(t, func(t *testing.T, buffer int) pubsubtest.Backend {
		return pubsub.NewMemory[string](pubsub.WithBuffer(buffer))
	})
}

func TestMemoryCountsDrops(t *testing.T) {
	b := pubsub.NewMemory[int](pubsub.WithBuffer(1))
	defer b.Close()
	if _, err := b.Subscribe(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := b.Publish(t.Context(), "t", i); err != nil {
			t.Fatal(err)
		}
	}
	if got := b.Dropped(); got != 2 {
		t.Fatalf("Dropped = %d, want 2", got)
	}
}

func TestMemoryNilLoggerAndCanceledContext(t *testing.T) {
	b := pubsub.NewMemory[int](pubsub.WithLogger(nil))
	defer b.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := b.Subscribe(ctx, "t"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe with canceled ctx = %v, want context.Canceled", err)
	}
	if _, err := b.Subscribe(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	for range pubsub.DefaultBuffer + 1 { // overflow reaches the nil-defaulted logger
		if err := b.Publish(t.Context(), "t", 1); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMemorySubscribeAfterCloseWinsOverCanceledContext(t *testing.T) {
	b := pubsub.NewMemory[int]()
	b.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := b.Subscribe(ctx, "t"); !errors.Is(err, pubsub.ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
}
