# pubsub

A small fan-out bus for Go apps, built for GraphQL subscriptions. Stdlib-only
core; the Redis backend lives in a submodule. The app depends on `pubsub.Bus[T]`.

```go
type Bus[T any] interface {
	Publish(ctx context.Context, topic string, msg T) error
	Subscribe(ctx context.Context, topic string) (<-chan T, error)
}
```

| Backend | Module | Notes |
|---|---|---|
| `pubsub.NewMemory[T](opts...)` | `github.com/rum-go-framework/pubsub` | one process |
| `redisbus.New[T](client, opts...)` | `github.com/rum-go-framework/pubsub/redis` | several replicas over Redis Pub/Sub, JSON by default |

Semantics (same for every backend, checked by `pubsubtest.Run`):

- The channel returned by `Subscribe` is closed when `ctx` is done or the bus is closed.
- Delivery is best effort. A subscriber whose buffer is full (`WithBuffer`, default 64) loses
  the new message; it never blocks `Publish` or other subscribers. Drops are logged
  (`WithLogger`) and counted (`Dropped()`).
- `Publish`/`Subscribe` after `Close` return `pubsub.ErrClosed`.
- Redis is at-most-once and an outage is silent: go-redis reconnects and resubscribes, channels stay
  open, and messages published meanwhile are lost with no signal to subscribers.
- Redis: undecodable payloads are logged and skipped. `WithPrefix` namespaces channels,
  `WithCodec` replaces JSON. The caller owns the `*redis.Client`.

```go
bus := pubsub.NewMemory[*Measure](pubsub.WithLogger(logger))
defer bus.Close()

// resolver: topic = machine id
ch, err := bus.Subscribe(ctx, machineID)
```
