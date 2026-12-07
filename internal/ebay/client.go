// What it does:
//  1. Gets an OAuth "application access token" (client-credentials grant) and
//     caches it in memory until shortly before it expires.
//  2. Searches live AUCTION listings (Browse API item_summary/search).
//  3. Fetches details for one listing (Browse API item/{id}).
//
// What it doesn't do: eBay's bidding endpoint (the
// Buy Offer API) is a Limited Release API that needs eBay's business approval.
// Without it, the design is "search + link out": every result carries
// the listing URL and the user places the bid on ebay.com themselves.

package ebay

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	prodAPI      = "https://api.ebay.com"
	sandboxAPI   = "https://api.sandbox.ebay.com"
	tokenPath    = "/identity/v1/oauth2/token"
	searchPath   = "/buy/browse/v1/item_summary/search"
	itemPath     = "/buy/browse/v1/item/"
	publicScope  = "https://api.ebay.com/oauth/api_scope" // enough for public Browse calls
	maxBodyBytes = 2 << 20                                // never read more than 2 MiB from eBay
	searchTTL    = 30 * time.Second                       // short: auctions change by the second
	itemTTL      = 15 * time.Second
	tokenSkew    = 60 * time.Second // refresh this long before the real expiry
	defaultLimit = 20
	maxLimit     = 50
	timeLayout   = "2006-01-02T15:04:05.000Z" // layout eBay expects in itemEndDate filters
)

// Cache is the tiny slice of Redis behaviour this package needs. Defining the
// interface HERE (consumer side) keeps ebay independent of the cache package;
// *cache.Cache satisfies it. A nil Cache simply disables caching.
type Cache interface {
	Get(ctx context.Context, key string) ([]byte, bool)
	Set(ctx context.Context, key string, val []byte, ttl time.Duration)
}

type Config struct {
	ClientID     string // eBay "App ID (Client ID)"
	ClientSecret string // eBay "Cert ID (Client Secret)"
	Sandbox      bool   // true => api.sandbox.ebay.com (fake listings)
	Marketplace  string // e.g. EBAY_US (default), EBAY_GB, EBAY_DE ...
	Cache        Cache  // optional
	HTTPClient   *http.Client

	// Overrides used by tests to point at httptest servers.
	APIBase string
}

type Client struct {
	cfg  Config
	http *http.Client
	base string

	mu     sync.Mutex // guards the token fields; also single-flights token refresh
	token  string
	expiry time.Time
}

func New(cfg Config) *Client {
	c := &Client{cfg: cfg, http: cfg.HTTPClient, base: cfg.APIBase}
	if c.http == nil {
		c.http = &http.Client{Timeout: 10 * time.Second}
	}
	if c.base == "" {
		c.base = prodAPI
		if cfg.Sandbox {
			c.base = sandboxAPI
		}
	}
	if cfg.Marketplace == "" {
		c.cfg.Marketplace = "EBAY_US"
	}
	return c
}

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

// accessToken returns a valid application token, minting a new one when the
// cached token is missing or about to expire. Holding the mutex across the
// HTTP call is intentional: if 20 requests arrive at once with an expired
// token, one fetches and the other 19 wait and then reuse the result.
func (c *Client) accessToken(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token != "" && time.Now().Before(c.expiry.Add(-tokenSkew)) {
		return c.token, nil
	}

	form := url.Values{"grant_type": {"client_credentials"}, "scope": {publicScope}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+tokenPath, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	// HTTP Basic auth with base64("clientID:clientSecret"), per eBay's docs.
	basic := base64.StdEncoding.EncodeToString([]byte(c.cfg.ClientID + ":" + c.cfg.ClientSecret))
	req.Header.Set("Authorization", "Basic "+basic)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	body, status, err := c.do(req)
	if err != nil {
		return "", fmt.Errorf("ebay token request: %w", err)
	}
	if status != http.StatusOK {
		// Never include the credentials in errors; eBay's message is safe.
		return "", fmt.Errorf("ebay token request failed (HTTP %d): %s", status, apiMessage(body))
	}
	var tr struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"` // seconds; eBay currently returns 7200
	}
	if err := json.Unmarshal(body, &tr); err != nil || tr.AccessToken == "" {
		return "", errors.New("ebay token response was not understood")
	}
	c.token = tr.AccessToken
	c.expiry = time.Now().Add(time.Duration(tr.ExpiresIn) * time.Second)
	return c.token, nil
}

// ---------------------------------------------------------------------------
// Search
// ---------------------------------------------------------------------------

type SearchParams struct {
	Query               string // REQUIRED: Browse search needs q (or a category)
	MinPrice, MaxPrice  *float64
	EndingWithinMinutes *int
	MaxBids             *int // e.g. 0 => "no bids yet"
	Limit               int
}

// Auction is what we hand to the model: flat, unit-explicit, and including the
// derived values (seconds_remaining) the model would otherwise have to guess.
type Auction struct {
	ItemID           string    `json:"item_id"`
	Title            string    `json:"title"`
	CurrentBid       float64   `json:"current_bid"`
	Currency         string    `json:"currency"`
	BidCount         int       `json:"bid_count"`
	EndsAt           time.Time `json:"ends_at"`
	SecondsRemaining int64     `json:"seconds_remaining"`
	Condition        string    `json:"condition,omitempty"`
	Seller           string    `json:"seller,omitempty"`
	SellerFeedbackPc string    `json:"seller_feedback_percent,omitempty"`
	URL              string    `json:"url"` // where the user actually places the bid
}

type money struct {
	Value    string `json:"value"`
	Currency string `json:"currency"`
}

func (m *money) amount() (float64, string) {
	if m == nil {
		return 0, ""
	}
	f, _ := strconv.ParseFloat(m.Value, 64)
	return f, m.Currency
}

type summary struct {
	ItemID          string   `json:"itemId"`
	Title           string   `json:"title"`
	Price           *money   `json:"price"`
	CurrentBidPrice *money   `json:"currentBidPrice"`
	BidCount        *int     `json:"bidCount"`
	ItemEndDate     string   `json:"itemEndDate"`
	ItemWebURL      string   `json:"itemWebUrl"`
	Condition       string   `json:"condition"`
	BuyingOptions   []string `json:"buyingOptions"`
	Seller          *struct {
		Username           string `json:"username"`
		FeedbackPercentage string `json:"feedbackPercentage"`
	} `json:"seller"`
}

func (s summary) toAuction(now time.Time) Auction {
	// For auctions eBay reports currentBidPrice; fall back to price.
	bid, cur := s.CurrentBidPrice.amount()
	if s.CurrentBidPrice == nil {
		bid, cur = s.Price.amount()
	}
	a := Auction{
		ItemID: s.ItemID, Title: s.Title, CurrentBid: bid, Currency: cur,
		Condition: s.Condition, URL: s.ItemWebURL,
	}
	if s.BidCount != nil {
		a.BidCount = *s.BidCount
	}
	if t, err := time.Parse(time.RFC3339, s.ItemEndDate); err == nil {
		a.EndsAt = t
		if d := t.Sub(now); d > 0 {
			a.SecondsRemaining = int64(d.Seconds())
		}
	}
	if s.Seller != nil {
		a.Seller, a.SellerFeedbackPc = s.Seller.Username, s.Seller.FeedbackPercentage
	}
	return a
}

// SearchAuctions returns live auction listings, soonest-ending first.
func (c *Client) SearchAuctions(ctx context.Context, p SearchParams) ([]Auction, error) {
	if strings.TrimSpace(p.Query) == "" {
		return nil, errors.New("a search query is required for eBay (e.g. \"pentax k1000\")")
	}
	limit := p.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	limit = min(limit, maxLimit)

	// Browse "filter" is a comma-separated list. buyingOptions:{AUCTION} is the
	// key one: by default Browse returns only Buy-It-Now listings.
	filters := []string{"buyingOptions:{AUCTION}"}
	if p.MinPrice != nil || p.MaxPrice != nil {
		lo, hi := "", ""
		if p.MinPrice != nil {
			lo = trimFloat(*p.MinPrice)
		}
		if p.MaxPrice != nil {
			hi = trimFloat(*p.MaxPrice)
		}
		filters = append(filters, fmt.Sprintf("price:[%s..%s]", lo, hi), "priceCurrency:USD")
	}
	if p.EndingWithinMinutes != nil {
		// Round the cutoff UP to the next whole minute. A cutoff with
		// millisecond precision would change the URL on every call and defeat the
		// cache. Rounding up only over-fetches by under a minute; the exact window
		// is re-applied below.
		end := time.Now().UTC().Add(time.Duration(*p.EndingWithinMinutes) * time.Minute).Truncate(time.Minute).Add(time.Minute)
		filters = append(filters, fmt.Sprintf("itemEndDate:[..%s]", end.Format(timeLayout)))
	}
	if p.MaxBids != nil {
		filters = append(filters, fmt.Sprintf("bidCount:[..%d]", *p.MaxBids))
	}

	q := url.Values{
		"q":      {p.Query},
		"filter": {strings.Join(filters, ",")},
		"sort":   {"endingSoonest"},
		"limit":  {strconv.Itoa(limit)},
	}
	body, err := c.get(ctx, searchPath+"?"+q.Encode(), searchTTL)
	if err != nil {
		return nil, err
	}
	var resp struct {
		ItemSummaries []summary `json:"itemSummaries"` // absent when there are no matches
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, errors.New("ebay search response was not understood")
	}

	now := time.Now()
	out := make([]Auction, 0, len(resp.ItemSummaries))
	for _, s := range resp.ItemSummaries {
		a := s.toAuction(now)
		// Belt and braces: re-check the budget on OUR side in case eBay's
		// `price` filter and `currentBidPrice` disagree for some listing.
		if p.MaxPrice != nil && a.CurrentBid > *p.MaxPrice {
			continue
		}
		if p.EndingWithinMinutes != nil && (a.SecondsRemaining <= 0 || a.SecondsRemaining > int64(*p.EndingWithinMinutes)*60) {
			continue
		}
		out = append(out, a)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Item details
// ---------------------------------------------------------------------------

type ItemDetails struct {
	Auction
	Description     string   `json:"description,omitempty"`
	MinimumNextBid  float64  `json:"minimum_next_bid,omitempty"`
	UniqueBidders   int      `json:"unique_bidders"`
	ReserveMet      *bool    `json:"reserve_met,omitempty"`
	ShippingCost    *float64 `json:"shipping_cost,omitempty"`
	ReturnsAccepted *bool    `json:"returns_accepted,omitempty"`
}

// GetItem fetches one listing. itemID looks like "v1|123456789012|0" and must
// be percent-encoded in the URL path (the pipes especially).
func (c *Client) GetItem(ctx context.Context, itemID string) (*ItemDetails, error) {
	if strings.TrimSpace(itemID) == "" {
		return nil, errors.New("item_id is required")
	}
	body, err := c.get(ctx, itemPath+url.PathEscape(itemID), itemTTL)
	if err != nil {
		return nil, err
	}
	var it struct {
		summary
		ShortDescription  string `json:"shortDescription"`
		MinimumPriceToBid *money `json:"minimumPriceToBid"`
		UniqueBidderCount *int   `json:"uniqueBidderCount"`
		ReservePriceMet   *bool  `json:"reservePriceMet"`
		ShippingOptions   []struct {
			ShippingCost *money `json:"shippingCost"`
		} `json:"shippingOptions"`
		ReturnTerms *struct {
			ReturnsAccepted bool `json:"returnsAccepted"`
		} `json:"returnTerms"`
	}
	if err := json.Unmarshal(body, &it); err != nil {
		return nil, errors.New("ebay item response was not understood")
	}
	d := &ItemDetails{Auction: it.summary.toAuction(time.Now()), Description: it.ShortDescription, ReserveMet: it.ReservePriceMet}
	d.MinimumNextBid, _ = it.MinimumPriceToBid.amount()
	if it.UniqueBidderCount != nil {
		d.UniqueBidders = *it.UniqueBidderCount
	}
	if len(it.ShippingOptions) > 0 && it.ShippingOptions[0].ShippingCost != nil {
		v, _ := it.ShippingOptions[0].ShippingCost.amount()
		d.ShippingCost = &v
	}
	if it.ReturnTerms != nil {
		d.ReturnsAccepted = &it.ReturnTerms.ReturnsAccepted
	}
	return d, nil
}

// ---------------------------------------------------------------------------
// Bid preparation (no bidding: eBay's bid API is approval-only)
// ---------------------------------------------------------------------------

// BidPrep is the answer to "I want to bid $X on this eBay item". We cannot
// place the bid, so we validate the amount against live numbers and hand back
// the listing link where the user places it themselves.
type BidPrep struct {
	ItemID           string  `json:"item_id"`
	Title            string  `json:"title"`
	URL              string  `json:"url"`
	Currency         string  `json:"currency"`
	CurrentBid       float64 `json:"current_bid"`
	MinimumNextBid   float64 `json:"minimum_next_bid"`
	YourMaxBid       float64 `json:"your_max_bid"`
	MeetsMinimum     bool    `json:"meets_minimum"`
	Ended            bool    `json:"ended"`
	SecondsRemaining int64   `json:"seconds_remaining"`
	Message          string  `json:"message"`
}

// PrepareBid checks maxBid against the listing's current numbers. Nothing is
// sent to eBay except a read-only item lookup.
func (c *Client) PrepareBid(ctx context.Context, itemID string, maxBid float64) (*BidPrep, error) {
	if maxBid <= 0 {
		return nil, errors.New("max_bid must be a positive amount")
	}
	d, err := c.GetItem(ctx, itemID)
	if err != nil {
		return nil, err
	}
	minNext := d.MinimumNextBid
	if minNext == 0 { // eBay did not report it; current bid is the floor
		minNext = d.CurrentBid
	}
	bp := &BidPrep{
		ItemID: d.ItemID, Title: d.Title, URL: d.URL, Currency: d.Currency,
		CurrentBid: d.CurrentBid, MinimumNextBid: minNext, YourMaxBid: maxBid,
		SecondsRemaining: d.SecondsRemaining,
		Ended:            !d.EndsAt.IsZero() && d.SecondsRemaining == 0,
	}
	bp.MeetsMinimum = maxBid >= minNext
	switch {
	case bp.Ended:
		bp.Message = "This auction has ended; no bid is possible."
	case !bp.MeetsMinimum:
		bp.Message = fmt.Sprintf("Your maximum of %.2f is below eBay's minimum next bid of %.2f. Raise it or skip this auction.", maxBid, minNext)
	default:
		bp.Message = fmt.Sprintf("I can't place bids on eBay. Open the listing and enter %.2f as your MAXIMUM bid; "+
			"eBay will bid for you only as high as needed, up to that amount.", maxBid)
	}
	return bp, nil
}

// ---------------------------------------------------------------------------
// HTTP plumbing
// ---------------------------------------------------------------------------

// get performs an authenticated GET with optional Redis caching of the raw body.
// The cache key is a hash of the full request path + marketplace, so different
// filters never collide, and no secrets are involved in it.
func (c *Client) get(ctx context.Context, pathAndQuery string, ttl time.Duration) ([]byte, error) {
	key := ""
	if c.cfg.Cache != nil {
		sum := sha256.Sum256([]byte(c.cfg.Marketplace + "|" + pathAndQuery))
		key = "ebay:" + hex.EncodeToString(sum[:16])
		if b, ok := c.cfg.Cache.Get(ctx, key); ok {
			return b, nil
		}
	}

	tok, err := c.accessToken(ctx)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+pathAndQuery, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("X-EBAY-C-MARKETPLACE-ID", c.cfg.Marketplace) // which eBay site to search
	req.Header.Set("Accept", "application/json")

	body, status, err := c.do(req)
	if err != nil {
		return nil, fmt.Errorf("ebay request: %w", err)
	}
	switch {
	case status == http.StatusOK:
	case status == http.StatusTooManyRequests:
		return nil, errors.New("eBay rate limit reached; try again in a minute")
	case status == http.StatusUnauthorized:
		// Token may have been revoked early; drop it so the next call re-mints.
		c.mu.Lock()
		c.token = ""
		c.mu.Unlock()
		return nil, errors.New("eBay rejected the access token; please retry")
	case status == http.StatusNotFound:
		return nil, errors.New("eBay listing not found (it may have ended)")
	default:
		return nil, fmt.Errorf("ebay request failed (HTTP %d): %s", status, apiMessage(body))
	}

	if key != "" {
		c.cfg.Cache.Set(ctx, key, body, ttl)
	}
	return body, nil
}

func (c *Client) do(req *http.Request) ([]byte, int, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	return b, resp.StatusCode, err
}

// apiMessage extracts a human-readable message from eBay's error envelope:
// {"errors":[{"errorId":1001,"message":"..."}]} or the OAuth form
// {"error":"invalid_client","error_description":"..."}.
func apiMessage(body []byte) string {
	var e struct {
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
		Description string `json:"error_description"`
	}
	if json.Unmarshal(body, &e) == nil {
		if len(e.Errors) > 0 && e.Errors[0].Message != "" {
			return e.Errors[0].Message
		}
		if e.Description != "" {
			return e.Description
		}
	}
	return "unexpected response"
}

func trimFloat(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }
