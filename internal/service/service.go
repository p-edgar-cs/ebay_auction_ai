// Package service is the business-logic layer. BOTH the REST API and the MCP
// server call into it, so rate limits, caching and validation behave
// identically no matter whether a human or Claude triggered the request.
package service

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"auctionai/internal/cache"
	"auctionai/internal/domain"
	"auctionai/internal/store"
)

type Service struct {
	store *store.Store
	cache *cache.Cache
	log   *slog.Logger
}

func New(st *store.Store, c *cache.Cache, log *slog.Logger) *Service {
	return &Service{store: st, cache: c, log: log}
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

type SearchParams struct {
	Query               string
	Category            string
	MinPriceUSD         *float64
	MaxPriceUSD         *float64
	EndingWithinMinutes *int
	Limit               int
}

func (s *Service) Search(ctx context.Context, p SearchParams, viewer int64) ([]domain.AuctionView, error) {
	f := store.SearchFilter{
		Query: p.Query, Category: p.Category,
		EndingWithinMinutes: p.EndingWithinMinutes,
		Limit:               clamp(p.Limit, 1, 50, 20),
	}
	if p.MinPriceUSD != nil {
		c, err := domain.DollarsToCents(*p.MinPriceUSD)
		if err != nil {
			return nil, fmt.Errorf("min_price: %w", err)
		}
		f.MinPriceCents = &c
	}
	if p.MaxPriceUSD != nil {
		c, err := domain.DollarsToCents(*p.MaxPriceUSD)
		if err != nil {
			return nil, fmt.Errorf("max_price: %w", err)
		}
		f.MaxPriceCents = &c
	}
	// Search results are not cached: the filter space is huge and results are
	// time-sensitive. Per-auction lookups (below) are the hot, cacheable path.
	auctions, err := s.store.Search(ctx, f)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	out := make([]domain.AuctionView, 0, len(auctions))
	for _, a := range auctions {
		out = append(out, a.View(now, viewer))
	}
	return out, nil
}

// getAuction is cache-aside: Redis first, Postgres on miss, then populate.
func (s *Service) getAuction(ctx context.Context, id int64) (domain.Auction, error) {
	if a, ok := s.cache.GetAuction(ctx, id); ok {
		return *a, nil
	}
	a, err := s.store.GetAuction(ctx, id)
	if err != nil {
		return a, err
	}
	// Version-guarded put: can't overwrite a newer entry with this older read.
	if err := s.cache.PutAuction(ctx, a); err != nil {
		s.log.Warn("cache put failed", "auction", id, "err", err)
	}
	return a, nil
}

func (s *Service) GetAuction(ctx context.Context, id, viewer int64) (domain.AuctionView, error) {
	a, err := s.getAuction(ctx, id)
	if err != nil {
		return domain.AuctionView{}, err
	}
	return a.View(time.Now(), viewer), nil
}

func (s *Service) BidHistory(ctx context.Context, auctionID, viewer int64, limit int) ([]domain.BidView, error) {
	if _, err := s.getAuction(ctx, auctionID); err != nil { // 404 check
		return nil, err
	}
	bids, err := s.store.BidHistory(ctx, auctionID, clamp(limit, 1, 100, 20))
	if err != nil {
		return nil, err
	}
	out := make([]domain.BidView, 0, len(bids))
	for _, b := range bids {
		out = append(out, b.View(viewer))
	}
	return out, nil
}

func (s *Service) Watchlist(ctx context.Context, userID int64) ([]domain.AuctionView, error) {
	auctions, err := s.store.Watchlist(ctx, userID)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	out := make([]domain.AuctionView, 0, len(auctions))
	for _, a := range auctions {
		out = append(out, a.View(now, userID))
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

type BidOutcome struct {
	Bid      domain.BidView     `json:"bid"`
	Auction  domain.AuctionView `json:"auction"`
	Replayed bool               `json:"replayed"`
}

func (s *Service) PlaceBid(ctx context.Context, userID, auctionID, amountCents int64, idemKey string) (*BidOutcome, error) {
	if amountCents <= 0 {
		return nil, fmt.Errorf("%w: amount must be positive", domain.ErrInvalidAmount)
	}
	// Rate limit: 10 bid attempts / 10s / user. This matters doubly with an
	// LLM in the loop: a confused agent could otherwise hammer the endpoint.
	ok, err := s.cache.Allow(ctx, fmt.Sprintf("rl:bid:%d", userID), 10, 10*time.Second)
	if err != nil {
		s.log.Warn("rate limiter unavailable, failing open", "err", err)
	} else if !ok {
		return nil, domain.ErrRateLimited
	}

	res, err := s.store.PlaceBid(ctx, store.PlaceBidParams{
		AuctionID: auctionID, UserID: userID, AmountCents: amountCents, IdempotencyKey: idemKey,
	})
	if err != nil {
		return nil, err
	}

	// Write-through so the next read is fresh. Safe against reordering thanks
	// to the version guard inside PutAuction.
	if err := s.cache.PutAuction(ctx, res.Auction); err != nil {
		s.log.Warn("cache write-through failed", "auction", auctionID, "err", err)
	}
	return &BidOutcome{
		Bid:      res.Bid.View(userID),
		Auction:  res.Auction.View(time.Now(), userID),
		Replayed: res.Replayed,
	}, nil
}

func clamp(v, lo, hi, def int) int {
	if v == 0 {
		return def
	}
	return max(lo, min(hi, v))
}
