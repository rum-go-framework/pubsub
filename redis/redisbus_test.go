package redisbus_test

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rum-go-framework/pubsub/pubsubtest"
	redisbus "github.com/rum-go-framework/pubsub/redis"
)

// Set PUBSUB_REDIS_ADDR (e.g. localhost:6379) to run these against a real Redis.
func client(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("PUBSUB_REDIS_ADDR")
	if addr == "" {
		t.Skip("PUBSUB_REDIS_ADDR not set")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { c.Close() })
	return c
}

func TestConformance(t *testing.T) {
	c := client(t)
	pubsubtest.Run(t, func(t *testing.T, buffer int) pubsubtest.Backend {
		b := redisbus.New(c, redisbus.WithBuffer[string](buffer), redisbus.WithPrefix[string](t.Name()+":"))
		t.Cleanup(func() { b.Close() })
		return b
	})
}

func TestTwoReplicasSeeEachOther(t *testing.T) {
	c := client(t)
	a := redisbus.New(c, redisbus.WithPrefix[map[string]int]("replicas:"))
	b := redisbus.New(client(t), redisbus.WithPrefix[map[string]int]("replicas:"))
	defer a.Close()
	defer b.Close()

	chB, err := b.Subscribe(t.Context(), "t")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Publish(t.Context(), "t", map[string]int{"n": 7}); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-chB:
		if m["n"] != 7 {
			t.Fatalf("got %v", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("replica B did not receive replica A's message")
	}
}

func TestUndecodableMessageSkipped(t *testing.T) {
	c := client(t)
	b := redisbus.New(c, redisbus.WithPrefix[int]("bad:"), redisbus.WithLogger[int](nil)) // nil logger must not panic on the skip warning
	defer b.Close()

	ch, err := b.Subscribe(context.Background(), "t")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(t.Context(), "bad:t", "not-json{").Err(); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(t.Context(), "t", 42); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-ch:
		if m != 42 {
			t.Fatalf("got %d", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message after undecodable one")
	}
}

func TestSubscribeRacingClose(t *testing.T) {
	c := client(t)
	for range 20 {
		b := redisbus.New(c, redisbus.WithPrefix[int]("race:"))
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = b.Subscribe(t.Context(), "t")
			}()
		}
		b.Close()
		wg.Wait()
		b.Close() // no pump may outlive the first Close
	}
}
