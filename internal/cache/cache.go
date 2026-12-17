// Package cache wraps Redis as a small TTL key-value cache for raw eBay API
// responses. Redis is an OPTIMISATION, never a source of truth: every method
// degrades to a "miss" if Redis is unavailable, so the server still works
// (just without caching) when Redis isn't running.
package cache

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

type Cache struct{ rdb *redis.Client }

func New(addr string) *Cache {
	return &Cache{rdb: redis.NewClient(&redis.Options{Addr: addr})}
}

// Ping checks that Redis is reachable.
func (c *Cache) Ping(ctx context.Context) error { return c.rdb.Ping(ctx).Err() }

// Get and Set are plain TTL key-value helpers. They satisfy the ebay.Cache
// interface. Like everything in this package they never fail loudly: a Redis
// error is just a cache miss.
func (c *Cache) Get(ctx context.Context, key string) ([]byte, bool) {
	b, err := c.rdb.Get(ctx, key).Bytes()
	return b, err == nil
}

func (c *Cache) Set(ctx context.Context, key string, val []byte, ttl time.Duration) {
	_ = c.rdb.Set(ctx, key, val, ttl).Err()
}
