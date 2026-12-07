// Package domain holds the core types shared by every layer: entities,
// sentinel errors, the Kafka event schema, and "views" (the shapes we expose
// to humans, HTTP clients and the LLM via MCP).
package domain

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// TopicBids is the Kafka topic for bid events. Messages are keyed by auction
// ID so all bids for one auction land on one partition => per-auction ordering.
const TopicBids = "auction.bids"

// ---------------------------------------------------------------------------
// Entities
// ---------------------------------------------------------------------------

type Auction struct {
	ID                 int64     `json:"id"`
	Title              string    `json:"title"`
	Description        string    `json:"description"`
	Category           string    `json:"category"`
	StartingPriceCents int64     `json:"starting_price_cents"`
	CurrentPriceCents  int64     `json:"current_price_cents"`
	MinIncrementCents  int64     `json:"min_increment_cents"`
	HighestBidderID    *int64    `json:"highest_bidder_id,omitempty"`
	BidCount           int       `json:"bid_count"`
	EndsAt             time.Time `json:"ends_at"`
	Status             string    `json:"status"`
	Version            int64     `json:"version"` // optimistic-lock version
}

// MinNextBidCents is the smallest amount that will currently be accepted.
// The first bid may equal the starting price; later bids must beat the
// current price by at least the minimum increment.
func (a Auction) MinNextBidCents() int64 {
	if a.BidCount == 0 {
		return a.CurrentPriceCents
	}
	return a.CurrentPriceCents + a.MinIncrementCents
}

// IsOpen reports whether bids are accepted at `now`. Ending is derived from
// ends_at rather than a background "closer" job, so correctness never depends
// on a cron running on time.
func (a Auction) IsOpen(now time.Time) bool {
	return a.Status == "active" && now.Before(a.EndsAt)
}

type Bid struct {
	ID          int64
	AuctionID   int64
	UserID      int64
	AmountCents int64
	CreatedAt   time.Time
}

// ---------------------------------------------------------------------------
// Errors. These are *business* errors: they are safe to show to users and to
// the LLM, which lets Claude explain what happened and self-correct.
// ---------------------------------------------------------------------------

var (
	ErrNotFound            = errors.New("auction not found")
	ErrClosed              = errors.New("this auction has ended or is not accepting bids")
	ErrConflict            = errors.New("the auction is receiving many simultaneous bids; please try again")
	ErrRateLimited         = errors.New("too many bid attempts; please slow down")
	ErrAlreadyHighest      = errors.New("you are already the highest bidder on this auction")
	ErrInvalidAmount       = errors.New("invalid amount")
	ErrIdempotencyMismatch = errors.New("idempotency key was already used for a different bid")
)

// BidTooLowError carries the numbers the caller needs to retry sensibly.
type BidTooLowError struct {
	MinRequiredCents  int64
	CurrentPriceCents int64
}

func (e *BidTooLowError) Error() string {
	return fmt.Sprintf("bid too low: the minimum acceptable bid is $%.2f (current price is $%.2f)",
		Dollars(e.MinRequiredCents), Dollars(e.CurrentPriceCents))
}

// ---------------------------------------------------------------------------
// Kafka event schema
// ---------------------------------------------------------------------------

// BidPlacedEvent is written to the outbox in the same DB transaction as the
// bid. EventID is derived from the bid row ID, so it is stable across relay
// retries: consumers can de-duplicate on it (the outbox gives at-least-once).
type BidPlacedEvent struct {
	EventID          string    `json:"event_id"`
	AuctionID        int64     `json:"auction_id"`
	BidID            int64     `json:"bid_id"`
	BidderID         int64     `json:"bidder_id"`
	PreviousBidderID *int64    `json:"previous_bidder_id,omitempty"`
	AmountCents      int64     `json:"amount_cents"`
	BidCount         int       `json:"bid_count"`
	EndsAt           time.Time `json:"ends_at"` // may have moved (anti-sniping)
	OccurredAt       time.Time `json:"occurred_at"`
}

// ---------------------------------------------------------------------------
// Money helpers
// ---------------------------------------------------------------------------

func Dollars(cents int64) float64 { return float64(cents) / 100 }

// DollarsToCents converts user/LLM-supplied dollars to integer cents and
// rejects values with sub-cent precision instead of silently rounding money.
func DollarsToCents(usd float64) (int64, error) {
	if math.IsNaN(usd) || math.IsInf(usd, 0) || usd < 0 || usd > 1e9 {
		return 0, ErrInvalidAmount
	}
	c := math.Round(usd * 100)
	if math.Abs(usd*100-c) > 1e-6 {
		return 0, fmt.Errorf("%w: at most two decimal places are allowed", ErrInvalidAmount)
	}
	return int64(c), nil
}

// ---------------------------------------------------------------------------
// Views: what we expose outward. Designed to be LLM-friendly: dollars (not
// cents), explicit units in field names, and precomputed values such as
// minimum_next_bid_usd so the model doesn't have to guess auction rules.
// ---------------------------------------------------------------------------

type AuctionView struct {
	ID                  int64     `json:"auction_id"`
	Title               string    `json:"title"`
	Description         string    `json:"description"`
	Category            string    `json:"category"`
	CurrentPriceUSD     float64   `json:"current_price_usd"`
	MinimumNextBidUSD   float64   `json:"minimum_next_bid_usd"`
	BidCount            int       `json:"bid_count"`
	EndsAt              time.Time `json:"ends_at"`
	SecondsRemaining    int64     `json:"seconds_remaining"`
	Status              string    `json:"status"` // "active" | "ended"
	YouAreHighestBidder bool      `json:"you_are_highest_bidder"`
}

func (a Auction) View(now time.Time, viewerID int64) AuctionView {
	status := "ended"
	var remaining int64
	if a.IsOpen(now) {
		status = "active"
		remaining = int64(a.EndsAt.Sub(now).Seconds())
	}
	return AuctionView{
		ID: a.ID, Title: a.Title, Description: a.Description, Category: a.Category,
		CurrentPriceUSD:     Dollars(a.CurrentPriceCents),
		MinimumNextBidUSD:   Dollars(a.MinNextBidCents()),
		BidCount:            a.BidCount,
		EndsAt:              a.EndsAt,
		SecondsRemaining:    remaining,
		Status:              status,
		YouAreHighestBidder: viewerID != 0 && a.HighestBidderID != nil && *a.HighestBidderID == viewerID,
	}
}

type BidView struct {
	BidID     int64     `json:"bid_id"`
	Bidder    string    `json:"bidder"` // "you" or a stable pseudonym; never a real user ID
	AmountUSD float64   `json:"amount_usd"`
	PlacedAt  time.Time `json:"placed_at"`
}

// View anonymises other bidders. (Demo-grade pseudonym; production should use
// a per-auction secret salt + HMAC so pseudonyms can't be reversed.)
func (b Bid) View(viewerID int64) BidView {
	who := fmt.Sprintf("bidder-%04d", (uint64(b.UserID)*2654435761+uint64(b.AuctionID))%10000)
	if b.UserID == viewerID {
		who = "you"
	}
	return BidView{BidID: b.ID, Bidder: who, AmountUSD: Dollars(b.AmountCents), PlacedAt: b.CreatedAt}
}
