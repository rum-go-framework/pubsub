package pubsub

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
)

// Memory is an in-process Bus. The zero value is not usable; use NewMemory.
type Memory[T any] struct {
	buffer  int
	logger  *slog.Logger
	dropped atomic.Uint64

	// mu is held for writing when closing subscriber channels, so Publish
	// (read lock) can never send on a closed channel.
	mu     sync.RWMutex
	subs   map[string]map[*subscriber[T]]struct{}
	closed bool
}

type subscriber[T any] struct{ ch chan T }

// MemoryConfig is filled by MemoryOption values.
type MemoryConfig struct {
	Buffer int
	Logger *slog.Logger
}

// MemoryOpt customizes NewMemory.
type MemoryOpt func(*MemoryConfig)

// WithBuffer sets the per-subscriber channel capacity (minimum 1).
func WithBuffer(n int) MemoryOpt { return func(c *MemoryConfig) { c.Buffer = max(n, 1) } }

// WithLogger makes the bus report dropped messages.
// A nil logger is ignored.
func WithLogger(l *slog.Logger) MemoryOpt {
	return func(c *MemoryConfig) {
		if l != nil {
			c.Logger = l
		}
	}
}

func NewMemory[T any](opts ...MemoryOpt) *Memory[T] {
	cfg := MemoryConfig{Buffer: DefaultBuffer, Logger: slog.New(slog.DiscardHandler)}
	for _, o := range opts {
		o(&cfg)
	}
	return &Memory[T]{
		buffer: cfg.Buffer,
		logger: cfg.Logger,
		subs:   make(map[string]map[*subscriber[T]]struct{}),
	}
}

func (m *Memory[T]) Publish(_ context.Context, topic string, msg T) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ErrClosed
	}
	for s := range m.subs[topic] {
		select {
		case s.ch <- msg:
		default:
			m.dropped.Add(1)
			m.logger.Warn("pubsub: slow subscriber, message dropped", "topic", topic)
		}
	}
	return nil
}

func (m *Memory[T]) Subscribe(ctx context.Context, topic string) (<-chan T, error) {
	s := &subscriber[T]{ch: make(chan T, m.buffer)}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil { // after the closed check so ErrClosed wins
		m.mu.Unlock()
		return nil, err
	}
	if m.subs[topic] == nil {
		m.subs[topic] = make(map[*subscriber[T]]struct{})
	}
	m.subs[topic][s] = struct{}{}
	m.mu.Unlock()

	// AfterFunc spawns a goroutine only when ctx ends, so idle subscribers
	// cost no goroutine.
	context.AfterFunc(ctx, func() { m.remove(topic, s) })
	return s.ch, nil
}

func (m *Memory[T]) remove(topic string, s *subscriber[T]) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.subs[topic][s]; !ok {
		return // already removed by Close
	}
	delete(m.subs[topic], s)
	if len(m.subs[topic]) == 0 {
		delete(m.subs, topic)
	}
	close(s.ch)
}

// Dropped reports how many messages were discarded for slow subscribers.
func (m *Memory[T]) Dropped() uint64 { return m.dropped.Load() }

// Close closes every subscriber channel and rejects further use. It is
// idempotent and always returns nil.
func (m *Memory[T]) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	for _, set := range m.subs {
		for s := range set {
			close(s.ch)
		}
	}
	m.subs = nil
	return nil
}
