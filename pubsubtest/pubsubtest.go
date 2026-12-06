// Package pubsubtest holds conformance tests every pubsub.Bus backend must pass.
package pubsubtest

import (
	"errors"
	"fmt"
	"io"
	"runtime"
	"testing"
	"time"

	"context"

	"github.com/rum-go-framework/pubsub"
)

// Backend is a Bus under test plus the Close every backend offers.
type Backend interface {
	pubsub.Bus[string]
	io.Closer
}

// Run executes the suite. newBus must return a fresh, isolated bus per call
// with the given per-subscriber buffer.
func Run(t *testing.T, newBus func(t *testing.T, buffer int) Backend) {
	t.Run("FanOutAndTopicIsolation", func(t *testing.T) {
		b := newBus(t, 8)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		a1 := subscribe(t, b, ctx, "a")
		a2 := subscribe(t, b, ctx, "a")
		other := subscribe(t, b, ctx, "b")

		publish(t, b, "a", "hello")
		if got := recv(t, a1); got != "hello" {
			t.Fatalf("a1 got %q", got)
		}
		if got := recv(t, a2); got != "hello" {
			t.Fatalf("a2 got %q", got)
		}
		select {
		case m := <-other:
			t.Fatalf("topic b received %q", m)
		case <-time.After(100 * time.Millisecond):
		}
	})

	t.Run("SlowSubscriberDoesNotBlock", func(t *testing.T) {
		b := newBus(t, 2)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		_ = subscribe(t, b, ctx, "t") // never read
		fast := subscribe(t, b, ctx, "t")

		// The worker must not touch t: it reports through a buffered channel
		// so the test goroutine fails the test, even after a timeout.
		result := make(chan error, 1)
		go func() {
			for range 50 {
				if err := b.Publish(ctx, "t", "x"); err != nil {
					result <- err
					return
				}
				select {
				case m, ok := <-fast:
					if !ok || m != "x" {
						result <- fmt.Errorf("fast subscriber got %q, open=%t; want \"x\"", m, ok)
						return
					}
				case <-time.After(5 * time.Second):
					result <- errors.New("timed out waiting for message")
					return
				}
			}
			result <- nil
		}()
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("publisher blocked by slow subscriber")
		}
	})

	t.Run("CancelClosesChannelAndLeaksNoGoroutines", func(t *testing.T) {
		b := newBus(t, 8)
		before := runtime.NumGoroutine()

		var chans []<-chan string
		var cancels []context.CancelFunc
		for range 20 {
			ctx, cancel := context.WithCancel(t.Context())
			chans = append(chans, subscribe(t, b, ctx, "t"))
			cancels = append(cancels, cancel)
		}
		for _, c := range cancels {
			c()
		}
		for _, ch := range chans {
			waitClosed(t, ch)
		}
		publish(t, b, "t", "after") // must not panic or block

		waitFor(t, func() bool { return runtime.NumGoroutine() <= before })
	})

	t.Run("CloseClosesSubscribersAndRejectsUse", func(t *testing.T) {
		b := newBus(t, 8)
		ch := subscribe(t, b, t.Context(), "t")
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		waitClosed(t, ch)
		if err := b.Publish(t.Context(), "t", "x"); err == nil {
			t.Fatal("Publish after Close succeeded")
		}
		if _, err := b.Subscribe(t.Context(), "t"); err == nil {
			t.Fatal("Subscribe after Close succeeded")
		}
		if err := b.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})
}

func subscribe(t *testing.T, b Backend, ctx context.Context, topic string) <-chan string {
	t.Helper()
	ch, err := b.Subscribe(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func publish(t *testing.T, b Backend, topic, msg string) {
	t.Helper()
	if err := b.Publish(t.Context(), topic, msg); err != nil {
		t.Fatal(err)
	}
}

func recv(t *testing.T, ch <-chan string) string {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for message")
		return ""
	}
}

// waitClosed drains ch until it is closed.
func waitClosed(t *testing.T, ch <-chan string) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-timeout:
			t.Fatal("channel not closed")
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met; goroutines=%d", runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
