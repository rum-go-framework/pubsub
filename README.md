# pubsub

`pubsub` is a typed, best-effort fan-out bus for live events such as GraphQL
subscription updates. Use the standard-library-only memory backend within one
process or Redis Pub/Sub across replicas.

Use a durable queue or event log when consumers need acknowledgments, replay,
or guaranteed delivery.

## Install

Install the base module.

```sh
go get github.com/rum-go-framework/pubsub
```

Install the Redis backend or the backend conformance test suite as needed.

```sh
go get github.com/rum-go-framework/pubsub/redis
go get github.com/rum-go-framework/pubsub/pubsubtest
```

## Example

Subscribe before publishing so the listener is registered when the update arrives.

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/rum-go-framework/pubsub"
)

func main() {
	bus := pubsub.NewMemory[string]()
	defer bus.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	const topic = "job:42"
	updates, err := bus.Subscribe(ctx, topic)
	if err != nil {
		panic(err)
	}
	if err := bus.Publish(ctx, topic, "completed"); err != nil {
		panic(err)
	}
	status, ok := <-updates
	if !ok {
		panic("subscription closed before an update arrived")
	}
	fmt.Println(status)
}
```

## In-memory backend

### NewMemory

Use `pubsub.NewMemory` to construct and initialize the bus.

```go
func NewMemory[T any](opts ...MemoryOpt) *Memory[T]
```

### Options

Each `pubsub.MemoryOpt` has access to the `Buffer` and `Logger` fields.

```go
type MemoryOpt func(*MemoryConfig)
```

- `pubsub.WithBuffer` sets the output capacity to at least 1.
- `pubsub.WithLogger` enables drop warnings and ignores a nil logger.

### Value sharing and cancellation

`Publish` ignores its context and sends Go values directly. Subscribers can
share the underlying data of pointers, maps, or slices.

`Subscribe` handles context cancellation asynchronously. Cancel the context to
unsubscribe while keeping the bus open. If the context is already canceled,
`Subscribe` returns the context error.

## Redis backend

Import `github.com/rum-go-framework/pubsub/redis` as `redisbus`.

### New

Call `redisbus.New` with an open client from `github.com/redis/go-redis/v9`.

```go
func New[T any](client *redis.Client, opts ...Option[T]) *Bus[T]
```

You own the client. Close the bus before closing the client so the bus can stop
and wait for its subscriber pumps.

### WithPrefix

`redisbus.WithPrefix[T]` sets the prefix `p`, which defaults to `""`. The Redis
channel is `p + topic`, so include any separator in the prefix, for example
`"jobs:"`. Use the same prefix on replicas that should share events.

### WithBuffer

`redisbus.WithBuffer[T]` defaults to `pubsub.DefaultBuffer` and sets the
output capacity to at least 1.

### WithLogger

`redisbus.WithLogger[T]` logs output-buffer drops and decoding
failures. The default is a discard logger, and a nil logger is ignored.

### WithCodec

`redisbus.WithCodec[T]` defaults to `redisbus.JSONCodec[T]()`. A custom
`redisbus.Codec[T]` needs both functions in the type below.

```go
type Codec[T any] struct {
	Marshal   func(T) ([]byte, error)
	Unmarshal func([]byte) (T, error)
}
```

Use compatible codecs across replicas and make custom codec functions safe for
concurrent calls.

### Subscription setup and delivery

Check `Publish` for encoding and Redis command errors. Check `Subscribe` for
Redis subscription setup errors. `Subscribe` waits for the initial Redis reply
before returning.

During a connection interruption, go-redis can reconnect and resubscribe
without closing the output channel or notifying the subscriber. Delivery is
at most once.

`Dropped` excludes messages lost during disconnects, messages dropped inside
go-redis, and undecodable payloads, which the bus skips.

## API

Application code can depend on `pubsub.Bus[T]`, which has two methods.

### Publish

`Publish` fans out to current subscribers of the exact topic.

```go
Publish(ctx context.Context, topic string, msg T) error
```

A nil error does not confirm delivery to any subscriber.

### Subscribe

`Subscribe` returns a receive-only channel.

```go
Subscribe(ctx context.Context, topic string) (<-chan T, error)
```

Use the context for the entire subscription lifetime. Cancellation or bus
shutdown closes the channel, and buffered values can still be read.

## Concurrency and lifecycle

Both backends support concurrent use.

### Subscription buffers

Each subscription has its own output buffer, with a default capacity of
`pubsub.DefaultBuffer` (64). When that buffer is full, the bus discards the
new value for that subscriber without waiting for space.

### Dropped

The concrete bus counts these discards across all subscribers through `Dropped`.

```go
Dropped() uint64
```

Both backends use a discard logger by default. Supply a non-nil `*slog.Logger`
to log warnings.

### Close

Keep the concrete bus at the application boundary to call `Close` during
shutdown.

```go
Close() error
```

Both implementations make `Close` idempotent and always return nil. Calls to
`Publish` and `Subscribe` on a closed bus return `pubsub.ErrClosed`. An
operation already in progress can race with shutdown.

## Anti-patterns

### Publishing an update before its watcher subscribes

The bus sends live updates to current subscribers, so subscribe before
publishing. Read current job state from storage if the watcher needs to catch up.

### Using a setup context or leaving a subscription uncanceled

A short-lived setup context can end a long-lived subscription early. Tie the
context to the watcher and cancel it when the watcher stops so the bus can
release the subscription.

### Modifying a shared payload after publishing it

Subscribers on the memory bus can share the contents of a published pointer or
slice. Treat shared payloads as immutable or publish an independent copy.

## Testing

Use `pubsub.NewMemory` in application tests that need a bus without Redis.

### Backend conformance

Use `pubsubtest.Run` from `github.com/rum-go-framework/pubsub/pubsubtest` to
check a backend's fan-out, topic isolation, slow-subscriber behavior,
cancellation, and shutdown.

The factory returns a fresh, isolated `pubsubtest.Backend` for each call and
honors the requested buffer size. `Backend` combines `pubsub.Bus[string]` and
`io.Closer`.

Register test cleanup in the factory as shown below, since the suite only
explicitly closes the bus in the shutdown check.

```go
package pubsub_test

import (
	"testing"

	"github.com/rum-go-framework/pubsub"
	"github.com/rum-go-framework/pubsub/pubsubtest"
)

func TestBusContract(t *testing.T) {
	pubsubtest.Run(t, func(t *testing.T, buffer int) pubsubtest.Backend {
		bus := pubsub.NewMemory[string](pubsub.WithBuffer(buffer))
		t.Cleanup(func() { _ = bus.Close() })
		return bus
	})
}
```

### Redis integration tests

The Redis submodule's integration tests skip when `PUBSUB_REDIS_ADDR` is unset.
To run them, set it to the address of a running Redis instance, such as
`localhost:6379`.
