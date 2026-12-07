// Package store is the PostgreSQL persistence layer. The interesting part is
// PlaceBid: optimistic locking + idempotency + transactional outbox.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"auctionai/internal/domain"
)

const (
	// maxBidAttempts bounds optimistic-lock retries. Each retry re-reads fresh
	// state, so the loop terminates quickly: either we win the CAS, or the
	// re-validation shows our bid is now too low (someone outbid us).
	maxBidAttempts = 6

	// Anti-sniping: a bid in the last 2 minutes extends the auction by 2 minutes.
	antiSnipeWindow = 2 * time.Minute
)

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// ---------------------------------------------------------------------------
// Column helpers
// ---------------------------------------------------------------------------

var auctionColumns = []string{
	"id", "title", "description", "category", "starting_price_cents",
	"current_price_cents", "min_increment_cents", "highest_bidder_id",
	"bid_count", "ends_at", "status", "version",
}

// cols returns the column list, optionally table-prefixed ("a.").
func cols(prefix string) string {
	out := make([]string, len(auctionColumns))
	for i, c := range auctionColumns {
		out[i] = prefix + c
	}
	return strings.Join(out, ", ")
}

// scanner is satisfied by both pgx.Row and pgx.Rows.
type scanner interface{ Scan(dest ...any) error }

func scanAuction(s scanner) (domain.Auction, error) {
	var a domain.Auction
	err := s.Scan(&a.ID, &a.Title, &a.Description, &a.Category, &a.StartingPriceCents,
		&a.CurrentPriceCents, &a.MinIncrementCents, &a.HighestBidderID,
		&a.BidCount, &a.EndsAt, &a.Status, &a.Version)
	return a, err
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

func (s *Store) GetAuction(ctx context.Context, id int64) (domain.Auction, error) {
	a, err := scanAuction(s.pool.QueryRow(ctx, "SELECT "+cols("")+" FROM auctions WHERE id = $1", id))
	if errors.Is(err, pgx.ErrNoRows) {
		return a, domain.ErrNotFound
	}
	return a, err
}

type SearchFilter struct {
	Query               string
	Category            string
	MinPriceCents       *int64
	MaxPriceCents       *int64
	EndingWithinMinutes *int
	Limit               int
}

// Search builds a parameterised query dynamically. Values are NEVER
// interpolated into the SQL text - only placeholders ($1, $2...) are - so
// there's no SQL injection surface even though filters come from an LLM.
func (s *Store) Search(ctx context.Context, f SearchFilter) ([]domain.Auction, error) {
	where := []string{"status = 'active'", "ends_at > now()"}
	var args []any
	add := func(format string, v any) {
		args = append(args, v)
		where = append(where, fmt.Sprintf(format, len(args)))
	}
	if f.Query != "" {
		add("(title ILIKE '%%' || $%[1]d || '%%' OR description ILIKE '%%' || $%[1]d || '%%')", f.Query)
	}
	if f.Category != "" {
		add("category ILIKE $%d", f.Category)
	}
	if f.MinPriceCents != nil {
		add("current_price_cents >= $%d", *f.MinPriceCents)
	}
	if f.MaxPriceCents != nil {
		add("current_price_cents <= $%d", *f.MaxPriceCents)
	}
	if f.EndingWithinMinutes != nil {
		add("ends_at <= now() + make_interval(mins => $%d)", *f.EndingWithinMinutes)
	}
	args = append(args, f.Limit)
	q := fmt.Sprintf("SELECT %s FROM auctions WHERE %s ORDER BY ends_at ASC LIMIT $%d",
		cols(""), strings.Join(where, " AND "), len(args))

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Auction
	for rows.Next() {
		a, err := scanAuction(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) BidHistory(ctx context.Context, auctionID int64, limit int) ([]domain.Bid, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, auction_id, user_id, amount_cents, created_at
		   FROM bids WHERE auction_id = $1 ORDER BY id DESC LIMIT $2`, auctionID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Bid
	for rows.Next() {
		var b domain.Bid
		if err := rows.Scan(&b.ID, &b.AuctionID, &b.UserID, &b.AmountCents, &b.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) Watchlist(ctx context.Context, userID int64) ([]domain.Auction, error) {
	rows, err := s.pool.Query(ctx,
		"SELECT "+cols("a.")+` FROM watchlist w JOIN auctions a ON a.id = w.auction_id
		  WHERE w.user_id = $1 ORDER BY a.ends_at`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Auction
	for rows.Next() {
		a, err := scanAuction(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------------------
// PlaceBid: the concurrency-critical write path
// ---------------------------------------------------------------------------

type PlaceBidParams struct {
	AuctionID      int64
	UserID         int64
	AmountCents    int64
	IdempotencyKey string
}

type PlaceBidResult struct {
	Bid      domain.Bid
	Auction  domain.Auction // state AFTER the bid
	Replayed bool           // true if this was an idempotent replay (no new write)
}

// PlaceBid retries tryPlaceBid on optimistic-lock conflicts.
//
// WHY OPTIMISTIC LOCKING (vs SELECT ... FOR UPDATE)?
//   - Pessimistic locks serialize every bidder behind a row lock for the whole
//     transaction, including validation and I/O; hot auctions become a queue.
//   - Optimistic: read without locking, then do a compare-and-swap
//     (UPDATE ... WHERE version = <what I read>). Under contention exactly one
//     writer wins; losers re-read and re-validate. No long-held locks, no
//     deadlocks, and the loser usually learns "you've been outbid" immediately.
func (s *Store) PlaceBid(ctx context.Context, p PlaceBidParams) (*PlaceBidResult, error) {
	for attempt := 0; attempt < maxBidAttempts; attempt++ {
		res, err := s.tryPlaceBid(ctx, p)
		if !errors.Is(err, domain.ErrConflict) {
			return res, err // success, or a non-retryable business/DB error
		}
		// Jittered backoff de-synchronises competing retries.
		sleep := time.Duration(1+rand.Intn(8*(attempt+1))) * time.Millisecond
		select {
		case <-time.After(sleep):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, domain.ErrConflict
}

func (s *Store) tryPlaceBid(ctx context.Context, p PlaceBidParams) (*PlaceBidResult, error) {
	// READ COMMITTED is sufficient: correctness comes from the version-guarded
	// UPDATE (a single atomic statement), not from the isolation level.
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, err
	}
	// Rollback after a successful Commit is a harmless no-op, so this is the
	// standard "always clean up" pattern.
	defer tx.Rollback(ctx) //nolint:errcheck

	// ---- Step 1: IDEMPOTENCY ------------------------------------------------
	// If we've already processed this (user, key), return the original outcome
	// instead of bidding twice. This protects against client/LLM retries,
	// network timeouts and double-clicks.
	var prior domain.Bid
	err = tx.QueryRow(ctx,
		`SELECT id, auction_id, user_id, amount_cents, created_at
		   FROM bids WHERE user_id = $1 AND idempotency_key = $2`,
		p.UserID, p.IdempotencyKey).
		Scan(&prior.ID, &prior.AuctionID, &prior.UserID, &prior.AmountCents, &prior.CreatedAt)
	switch {
	case err == nil:
		// Same key must mean the same request (Stripe-style safety check).
		if prior.AuctionID != p.AuctionID || prior.AmountCents != p.AmountCents {
			return nil, domain.ErrIdempotencyMismatch
		}
		a, err := scanAuction(tx.QueryRow(ctx, "SELECT "+cols("")+" FROM auctions WHERE id = $1", prior.AuctionID))
		if err != nil {
			return nil, err
		}
		return &PlaceBidResult{Bid: prior, Auction: a, Replayed: true}, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return nil, err
	}

	// ---- Step 2: READ current state (NO lock) -------------------------------
	a, err := scanAuction(tx.QueryRow(ctx, "SELECT "+cols("")+" FROM auctions WHERE id = $1", p.AuctionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	// ---- Step 3: VALIDATE business rules against what we just read ----------
	if !a.IsOpen(time.Now()) {
		return nil, domain.ErrClosed
	}
	if a.HighestBidderID != nil && *a.HighestBidderID == p.UserID {
		return nil, domain.ErrAlreadyHighest
	}
	if p.AmountCents < a.MinNextBidCents() {
		return nil, &domain.BidTooLowError{MinRequiredCents: a.MinNextBidCents(), CurrentPriceCents: a.CurrentPriceCents}
	}

	// ---- Step 4: COMPARE-AND-SWAP via version -------------------------------
	// "WHERE version = $4" is the optimistic lock. If anyone committed a bid
	// after our read, version has moved, 0 rows match, and we signal a
	// conflict so PlaceBid re-reads and re-validates. Postgres executes this
	// single UPDATE atomically (it row-locks briefly and re-checks the WHERE
	// clause under READ COMMITTED), so two racers can never both succeed.
	//
	// ends_at / status are re-checked here too so a bid can't slip in at the
	// exact moment the auction closes. now() is the DB clock: one authority,
	// no app-server clock skew.
	prevBidder := a.HighestBidderID
	err = tx.QueryRow(ctx, `
		UPDATE auctions SET
		    current_price_cents = $1,
		    highest_bidder_id   = $2,
		    bid_count           = bid_count + 1,
		    version             = version + 1,
		    ends_at = CASE WHEN ends_at - now() < make_interval(secs => $5)
		                   THEN ends_at + make_interval(secs => $5)
		                   ELSE ends_at END
		 WHERE id = $3 AND version = $4 AND status = 'active' AND ends_at > now()
		RETURNING ends_at, bid_count, version`,
		p.AmountCents, p.UserID, p.AuctionID, a.Version, antiSnipeWindow.Seconds()).
		Scan(&a.EndsAt, &a.BidCount, &a.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrConflict // lost the race (or it just closed) -> retry
	}
	if err != nil {
		return nil, err
	}
	a.CurrentPriceCents = p.AmountCents
	uid := p.UserID
	a.HighestBidderID = &uid

	// ---- Step 5: append to the bid ledger -----------------------------------
	bid := domain.Bid{AuctionID: p.AuctionID, UserID: p.UserID, AmountCents: p.AmountCents}
	err = tx.QueryRow(ctx,
		`INSERT INTO bids (auction_id, user_id, amount_cents, idempotency_key)
		 VALUES ($1, $2, $3, $4) RETURNING id, created_at`,
		p.AuctionID, p.UserID, p.AmountCents, p.IdempotencyKey).Scan(&bid.ID, &bid.CreatedAt)
	if err != nil {
		// Two identical requests racing past Step 1 both reach the INSERT; the
		// UNIQUE(user_id, idempotency_key) constraint lets exactly one through.
		// The loser treats it as a conflict; its retry hits Step 1 and replays.
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, domain.ErrConflict
		}
		return nil, err
	}

	// ---- Step 6: TRANSACTIONAL OUTBOX ---------------------------------------
	// The event commits atomically with the bid. A relay publishes it to Kafka
	// later; if Kafka is down the bid still succeeds and the event waits.
	ev := domain.BidPlacedEvent{
		EventID: fmt.Sprintf("bid-%d", bid.ID), AuctionID: a.ID, BidID: bid.ID,
		BidderID: p.UserID, PreviousBidderID: prevBidder, AmountCents: p.AmountCents,
		BidCount: a.BidCount, EndsAt: a.EndsAt, OccurredAt: bid.CreatedAt,
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3::jsonb)`,
		domain.TopicBids, fmt.Sprint(a.ID), string(payload)); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &PlaceBidResult{Bid: bid, Auction: a}, nil
}
