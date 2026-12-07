// Package cache wraps Redis for (1) a cache-aside auction cache and (2) a
// tiny fixed-window rate limiter. Redis is an OPTIMISATION, never a source of
// truth: every method degrades to "miss"/"allow" if Redis is unavailable.
package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"auctionai/internal/domain"
)

// Short TTL bounds staleness if a write-through is ever lost.
const auctionTTL = 10 * time.Second

type Cache struct{ rdb *redis.Client }

func New(addr string) *Cache {
	return &Cache{rdb: redis.NewClient(&redis.Options{Addr: addr})}
}

func (c *Cache) Ping(ctx context.Context) error { return c.rdb.Ping(ctx).Err() }

func auctionKey(id int64) string { return fmt.Sprintf("auction:%d", id) }

// putScript is a VERSION-GUARDED write, executed atomically inside Redis.
//
// The classic cache-aside race: reader R loads version 5 from Postgres, a bid
// commits (version 6) and writes 6 to the cache, then R finally writes its
// stale 5 over it. Deleting-on-write doesn't fix that. Instead every write
// carries the auction's optimistic-lock version and Redis refuses to move
// backwards. The same version number that protects Postgres protects the cache.
var putScript = redis.NewScript(`
local cur = redis.call('HGET', KEYS[1], 'v')
if cur and tonumber(cur) >= tonumber(ARGV[1]) then return 0 end
redis.call('HSET', KEYS[1], 'v', ARGV[1], 'd', ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return 1
`)

// GetAuction returns (auction, true) on a hit. Any error is treated as a miss.
// Note: we cache the stored row, NOT time-derived fields. seconds_remaining
// and status are computed from ends_at at read time, so they're never stale.
func (c *Cache) GetAuction(ctx context.Context, id int64) (*domain.Auction, bool) {
	raw, err := c.rdb.HGet(ctx, auctionKey(id), "d").Result()
	if err != nil {
		return nil, false
	}
	var a domain.Auction
	if json.Unmarshal([]byte(raw), &a) != nil {
		return nil, false
	}
	return &a, true
}

func (c *Cache) PutAuction(ctx context.Context, a domain.Auction) error {
	b, err := json.Marshal(a)
	if err != nil {
		return err
	}
	return putScript.Run(ctx, c.rdb, []string{auctionKey(a.ID)},
		a.Version, string(b), auctionTTL.Milliseconds()).Err()
}

// Get/Set are plain TTL key-value helpers (used by the eBay client to cache
// raw API responses; they satisfy ebay.Cache). Like everything in this
// package they never fail loudly: a Redis error is just a cache miss.
func (c *Cache) Get(ctx context.Context, key string) ([]byte, bool) {
	b, err := c.rdb.Get(ctx, key).Bytes()
	return b, err == nil
}

func (c *Cache) Set(ctx context.Context, key string, val []byte, ttl time.Duration) {
	_ = c.rdb.Set(ctx, key, val, ttl).Err()
}

// Allow implements a fixed-window counter: at most `limit` calls per `window`
// per key. INCR + EXPIRE NX run in one MULTI/EXEC so a crash can't leave a
// counter without a TTL. Fails OPEN on Redis errors (availability over
// strictness; the DB still enforces all correctness rules).
func (c *Cache) Allow(ctx context.Context, key string, limit int64, window time.Duration) (bool, error) {
	pipe := c.rdb.TxPipeline()
	incr := pipe.Incr(ctx, key)
	pipe.ExpireNX(ctx, key, window)
	if _, err := pipe.Exec(ctx); err != nil {
		return true, err
	}
	return incr.Val() <= limit, nil
}
