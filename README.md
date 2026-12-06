# pubsub

`pubsub` is a typed, best-effort fan-out bus for live events such as GraphQL subscription updates. Use the standard-library-only memory backend within one process or Redis Pub/Sub across replicas. Use a durable queue or event log when consumers need acknowledgments, replay, or guaranteed delivery.

## Install

```sh
go get github.com/rum-go-framework/pubsub
```

For Redis or backend conformance tests, respectively:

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

## API and lifecycle

Application code can depend on `pubsub.Bus[T]`, which has two methods:

| Method | Behavior |
| --- | --- |
| `Publish(ctx context.Context, topic string, msg T) error` | Fans out to current subscribers of the exact topic. A nil error does not confirm delivery to any subscriber. |
| `Subscribe(ctx context.Context, topic string) (<-chan T, error)` | Returns a receive-only channel. Use the context for the entire subscription lifetime. Cancellation or bus shutdown closes the channel, and buffered values can still be read. |

Both backends support concurrent use. Each subscription has its own output buffer, with a default capacity of `pubsub.DefaultBuffer` (64). When that buffer is full, the bus discards the new value for that subscriber without waiting for space. The concrete bus's `Dropped() uint64` counts these discards across all subscribers. Both backends use a discard logger by default. Supply a non-nil `*slog.Logger` to log warnings.

Keep the concrete bus at the application boundary to call `Close() error` during shutdown. Both implementations make `Close` idempotent and always return nil. Calls to `Publish` and `Subscribe` on a closed bus return `pubsub.ErrClosed`. An operation already in progress can race with shutdown.

## In-memory backend

`pubsub.NewMemory[T](opts ...pubsub.MemoryOpt) *pubsub.Memory[T]` constructs a bus. Use the constructor to initialize it. `pubsub.WithBuffer(n)` sets the output capacity to at least 1, and `pubsub.WithLogger(logger)` enables drop warnings (a nil logger is ignored). A `pubsub.MemoryOpt` is a `func(*pubsub.MemoryConfig)` with access to `Buffer` and `Logger`.

`Publish` ignores its context and sends Go values directly. Subscribers can share the underlying data of pointers, maps, or slices. `Subscribe` handles context cancellation asynchronously, and cancelling a context is the way to unsubscribe without closing the bus. `pubsub.Memory` returns the context error when the context is already canceled.

## Redis backend

Import `github.com/rum-go-framework/pubsub/redis` as `redisbus`. Call `redisbus.New[T](client *redis.Client, opts ...redisbus.Option[T]) *redisbus.Bus[T]` with an open client from `github.com/redis/go-redis/v9`. Close the bus before closing the client. The bus stops and waits for its subscriber pumps, and you own the client.

| Option | Default and behavior |
| --- | --- |
| `redisbus.WithPrefix[T](p)` | Defaults to `""`. The Redis channel is `p + topic`, so include any separator in the prefix, for example `"jobs:"`. Use the same prefix on replicas that should share events. |
| `redisbus.WithBuffer[T](n)` | Defaults to `pubsub.DefaultBuffer`. Sets the output capacity to at least 1. |
| `redisbus.WithLogger[T](logger)` | Defaults to a discard logger; a nil logger is ignored. Logs output-buffer drops and decoding failures. |
| `redisbus.WithCodec[T](codec)` | Defaults to `redisbus.JSONCodec[T]()`. A custom `redisbus.Codec[T]` needs both `Marshal func(T) ([]byte, error)` and `Unmarshal func([]byte) (T, error)`. Use compatible codecs across replicas and make custom codec functions safe for concurrent calls. |

Check `Publish` for encoding and Redis command errors, and `Subscribe` for Redis subscription setup errors. Subscribe waits for the initial Redis reply before returning. During a connection interruption, go-redis can reconnect and resubscribe without closing the output channel or notifying the subscriber. Delivery is at most once. `Dropped()` excludes messages lost during disconnects, messages dropped inside go-redis, and undecodable payloads, which the bus skips.

## Anti-patterns

| Avoid | Do this |
| --- | --- |
| Publishing a job update before its watcher calls `Subscribe`. | Subscribe first for live updates. Read current job state from storage if the watcher needs to catch up. |
| Using a short-lived setup context for a long-lived subscription or abandoning its channel without cancelling. | Tie the context to the watcher and cancel it when the watcher stops, so the bus can release the subscription. |
| Publishing a pointer or slice on the memory bus and then modifying its shared contents. | Treat shared payloads as immutable or publish an independent copy. |

## Testing

Use `pubsub.NewMemory` in application tests that need a bus without Redis. Use `pubsubtest.Run` from `github.com/rum-go-framework/pubsub/pubsubtest` to check a backend's fan-out, topic isolation, slow-subscriber behavior, cancellation, and shutdown. It takes a factory that returns a fresh, isolated `pubsubtest.Backend` for each call and honors the requested buffer size. `Backend` combines `pubsub.Bus[string]` and `io.Closer`. Register test cleanup in the factory, since the suite only explicitly closes the bus in the shutdown check.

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

The Redis submodule's integration tests skip when `PUBSUB_REDIS_ADDR` is unset. To run them, set it to the address of a running Redis instance, such as `localhost:6379`.
