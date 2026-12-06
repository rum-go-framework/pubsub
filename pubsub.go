// Package pubsub is a small fan-out bus for in-process or cross-replica
// events, typically feeding GraphQL subscriptions.
package pubsub

import (
	"context"
	"errors"
)

// Bus delivers every message published on a topic to all current subscribers
// of that topic. Delivery is best effort: a subscriber whose buffer is full
// loses the new message instead of blocking publishers or other subscribers.
type Bus[T any] interface {
	// Publish fails with ErrClosed once the bus is closed.
	Publish(ctx context.Context, topic string, msg T) error
	// Subscribe returns a channel that is closed when ctx is done or the bus
	// is closed. If ctx is already done it may return an error or a closed
	// channel. Messages published before Subscribe is called are not
	// replayed; ones published while it runs may or may not be seen.
	Subscribe(ctx context.Context, topic string) (<-chan T, error)
}

var ErrClosed = errors.New("pubsub: bus closed")

// DefaultBuffer is the per-subscriber channel capacity.
const DefaultBuffer = 64
