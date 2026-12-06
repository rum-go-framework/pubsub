// Package redisbus is a pubsub.Bus over Redis Pub/Sub, so several backend
// replicas can share events through the Redis the app already runs.
//
// Delivery is at-most-once. A Redis outage is silent: go-redis reconnects and
// resubscribes, subscriber channels stay open, and messages published during
// the outage are lost without any signal to subscribers.
package redisbus

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"
	"github.com/rum-go-framework/pubsub"
)

// Codec converts messages to and from their wire form.
type Codec[T any] struct {
	Marshal   func(T) ([]byte, error)
	Unmarshal func([]byte) (T, error)
}

// JSONCodec is the default codec.
func JSONCodec[T any]() Codec[T] {
	return Codec[T]{
		Marshal: func(v T) ([]byte, error) { return json.Marshal(v) },
		Unmarshal: func(b []byte) (v T, err error) {
			err = json.Unmarshal(b, &v)
			return v, err
		},
	}
}

type config[T any] struct {
	prefix string
	buffer int
	logger *slog.Logger
	codec  Codec[T]
}

type Option[T any] func(*config[T])

// WithPrefix namespaces Redis channels, so apps sharing a Redis don't collide.
func WithPrefix[T any](p string) Option[T] { return func(c *config[T]) { c.prefix = p } }

// WithBuffer sets the per-subscriber channel capacity (minimum 1).
func WithBuffer[T any](n int) Option[T] { return func(c *config[T]) { c.buffer = max(n, 1) } }

// A nil logger is ignored.
func WithLogger[T any](l *slog.Logger) Option[T] {
	return func(c *config[T]) {
		if l != nil {
			c.logger = l
		}
	}
}

func WithCodec[T any](codec Codec[T]) Option[T] { return func(c *config[T]) { c.codec = codec } }

// Bus implements pubsub.Bus. The caller owns the client's lifecycle.
type Bus[T any] struct {
	client  *redis.Client
	cfg     config[T]
	dropped atomic.Uint64

	ctx    context.Context // cancelled by Close, stops every subscriber
	cancel context.CancelFunc

	// mu makes the closed check and wg.Add atomic with Close, so no pump can
	// start after Close began waiting.
	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

var _ pubsub.Bus[any] = (*Bus[any])(nil)

func New[T any](client *redis.Client, opts ...Option[T]) *Bus[T] {
	cfg := config[T]{
		buffer: pubsub.DefaultBuffer,
		logger: slog.New(slog.DiscardHandler),
		codec:  JSONCodec[T](),
	}
	for _, o := range opts {
		o(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Bus[T]{client: client, cfg: cfg, ctx: ctx, cancel: cancel}
}

func (b *Bus[T]) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

func (b *Bus[T]) channel(topic string) string { return b.cfg.prefix + topic }

func (b *Bus[T]) Publish(ctx context.Context, topic string, msg T) error {
	if b.isClosed() {
		return pubsub.ErrClosed
	}
	payload, err := b.cfg.codec.Marshal(msg)
	if err != nil {
		return err
	}
	return b.client.Publish(ctx, b.channel(topic), payload).Err()
}

func (b *Bus[T]) Subscribe(ctx context.Context, topic string) (<-chan T, error) {
	if b.isClosed() {
		return nil, pubsub.ErrClosed
	}
	ps := b.client.Subscribe(ctx, b.channel(topic))
	// Wait for the server's confirmation so messages published after
	// Subscribe returns are not missed.
	if _, err := ps.Receive(ctx); err != nil {
		ps.Close()
		return nil, err
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		ps.Close()
		return nil, pubsub.ErrClosed
	}
	b.wg.Add(1)
	b.mu.Unlock()

	out := make(chan T, b.cfg.buffer)
	go b.pump(ctx, topic, ps, out)
	return out, nil
}

func (b *Bus[T]) pump(ctx context.Context, topic string, ps *redis.PubSub, out chan T) {
	defer b.wg.Done()
	defer close(out)
	defer ps.Close()

	in := ps.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.ctx.Done():
			return
		case m, ok := <-in:
			if !ok {
				return
			}
			v, err := b.cfg.codec.Unmarshal([]byte(m.Payload))
			if err != nil {
				b.cfg.logger.Warn("pubsub: undecodable message skipped", "topic", topic, "error", err)
				continue
			}
			select {
			case out <- v:
			default:
				b.dropped.Add(1)
				b.cfg.logger.Warn("pubsub: slow subscriber, message dropped", "topic", topic)
			}
		}
	}
}

// Dropped reports how many messages were discarded for slow subscribers.
func (b *Bus[T]) Dropped() uint64 { return b.dropped.Load() }

// Close stops all subscribers and waits for them to finish. It does not
// close the Redis client. It is idempotent and always returns nil.
func (b *Bus[T]) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.cancel()
	b.wg.Wait()
	return nil
}
