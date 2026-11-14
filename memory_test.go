package pubsub_test

import (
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
