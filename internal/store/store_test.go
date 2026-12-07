package store_test

// Integration tests against a real Postgres (the schema from
// migrations/001_init.sql must be applied). Run with:
//
//	TEST_DATABASE_URL=postgres://auction:auction@localhost:5432/auction?sslmode=disable go test -race ./internal/store/
//
// Skipped automatically when TEST_DATABASE_URL is unset.

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"auctionai/internal/store"
)

func setup(t *testing.T) (context.Context, *pgxpool.Pool, *store.Store, int64) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	var auctionID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO auctions (title, starting_price_cents, current_price_cents, min_increment_cents, ends_at)
		VALUES ('test auction', 1000, 1000, 100, now() + interval '1 hour') RETURNING id`).Scan(&auctionID)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, pool, store.New(pool), auctionID
}

func newUser(t *testing.T, ctx context.Context, pool *pgxpool.Pool, name string) int64 {
	t.Helper()
	var id int64
	if err := pool.QueryRow(ctx, `INSERT INTO users (name) VALUES ($1) RETURNING id`, name).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// 30 different users bid the SAME amount at the same instant. Exactly one may
// win; there must be exactly one bid row and bid_count == 1 (no lost updates,
// no double-accepts).
func TestConcurrentIdenticalBids(t *testing.T) {
	ctx, pool, st, auctionID := setup(t)

	const n = 30
	var wg sync.WaitGroup
	var wins atomic.Int32
	start := make(chan struct{}) // release all goroutines together

	for i := 0; i < n; i++ {
		uid := newUser(t, ctx, pool, fmt.Sprintf("racer-%d", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := st.PlaceBid(ctx, store.PlaceBidParams{
				AuctionID: auctionID, UserID: uid, AmountCents: 5000,
				IdempotencyKey: fmt.Sprintf("race-%d", uid),
			})
			if err == nil {
				wins.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := wins.Load(); got != 1 {
		t.Fatalf("expected exactly 1 winning bid, got %d", got)
	}
	var bids, count int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM bids WHERE auction_id = $1`, auctionID).Scan(&bids)
	_ = pool.QueryRow(ctx, `SELECT bid_count FROM auctions WHERE id = $1`, auctionID).Scan(&count)
	if bids != 1 || count != 1 {
		t.Fatalf("invariant broken: bids=%d bid_count=%d (want 1/1)", bids, count)
	}
}

// Replaying the same idempotency key must not create a second bid.
func TestIdempotentReplay(t *testing.T) {
	ctx, pool, st, auctionID := setup(t)
	uid := newUser(t, ctx, pool, "idem")
	p := store.PlaceBidParams{AuctionID: auctionID, UserID: uid, AmountCents: 2000, IdempotencyKey: "same-key"}

	first, err := st.PlaceBid(ctx, p)
	if err != nil || first.Replayed {
		t.Fatalf("first call: err=%v replayed=%v", err, first != nil && first.Replayed)
	}
	second, err := st.PlaceBid(ctx, p)
	if err != nil {
		t.Fatalf("replay should succeed, got %v", err)
	}
	if !second.Replayed || second.Bid.ID != first.Bid.ID {
		t.Fatalf("expected replay of bid %d, got %+v", first.Bid.ID, second)
	}
	var bids int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM bids WHERE auction_id = $1`, auctionID).Scan(&bids)
	if bids != 1 {
		t.Fatalf("expected 1 bid row, got %d", bids)
	}
}

// Every successful bid must also leave exactly one outbox row (atomicity).
func TestBidWritesOutbox(t *testing.T) {
	ctx, pool, st, auctionID := setup(t)
	uid := newUser(t, ctx, pool, "outbox")
	res, err := st.PlaceBid(ctx, store.PlaceBidParams{AuctionID: auctionID, UserID: uid, AmountCents: 3000, IdempotencyKey: "ob-1"})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE key = $1 AND payload->>'bid_id' = $2`,
		fmt.Sprint(auctionID), fmt.Sprint(res.Bid.ID)).Scan(&n)
	if n != 1 {
		t.Fatalf("expected 1 outbox row for the bid, got %d", n)
	}
}
