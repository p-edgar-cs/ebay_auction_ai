package ebay

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memCache struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (c *memCache) Get(_ context.Context, k string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.m[k]
	return v, ok
}
func (c *memCache) Set(_ context.Context, k string, v []byte, _ time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[k] = v
}

func fakeEbay(t *testing.T, tokenCalls, searchCalls *atomic.Int32, lastFilter *atomic.Value) *httptest.Server {
	t.Helper()
	end := time.Now().UTC().Add(20 * time.Minute).Format("2006-01-02T15:04:05.000Z")
	mux := http.NewServeMux()
	mux.HandleFunc("/identity/v1/oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		tokenCalls.Add(1)
		u, p, ok := r.BasicAuth()
		if !ok || u != "my-id" || p != "my-secret" {
			http.Error(w, `{"error":"invalid_client","error_description":"bad creds"}`, http.StatusUnauthorized)
			return
		}
		_ = r.ParseForm()
		if r.PostForm.Get("grant_type") != "client_credentials" || !strings.Contains(r.PostForm.Get("scope"), "api_scope") {
			http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
			return
		}
		w.Write([]byte(`{"access_token":"tok-123","expires_in":7200,"token_type":"Application Access Token"}`))
	})
	mux.HandleFunc("/buy/browse/v1/item_summary/search", func(w http.ResponseWriter, r *http.Request) {
		searchCalls.Add(1)
		if r.Header.Get("Authorization") != "Bearer tok-123" {
			http.Error(w, `{"errors":[{"message":"no token"}]}`, http.StatusUnauthorized)
			return
		}
		if r.Header.Get("X-EBAY-C-MARKETPLACE-ID") != "EBAY_US" {
			t.Errorf("missing marketplace header")
		}
		lastFilter.Store(r.URL.Query().Get("filter"))
		w.Write([]byte(`{"itemSummaries":[
		  {"itemId":"v1|111|0","title":"Pentax K1000","currentBidPrice":{"value":"42.50","currency":"USD"},
		   "bidCount":3,"itemEndDate":"` + end + `","itemWebUrl":"https://www.ebay.com/itm/111",
		   "condition":"Used","seller":{"username":"camfan","feedbackPercentage":"99.8"}},
		  {"itemId":"v1|222|0","title":"Too pricey","currentBidPrice":{"value":"500.00","currency":"USD"},
		   "bidCount":9,"itemEndDate":"` + end + `","itemWebUrl":"https://www.ebay.com/itm/222"}
		]}`))
	})
	mux.HandleFunc("/buy/browse/v1/item/", func(w http.ResponseWriter, r *http.Request) {
		// RawPath keeps the %7C escapes the client must send for "v1|111|0".
		if !strings.Contains(r.URL.EscapedPath(), "v1%7C111%7C0") {
			t.Errorf("item id not escaped: %s", r.URL.EscapedPath())
		}
		w.Write([]byte(`{"itemId":"v1|111|0","title":"Pentax K1000",
		  "currentBidPrice":{"value":"42.50","currency":"USD"},"minimumPriceToBid":{"value":"45.00","currency":"USD"},
		  "bidCount":3,"uniqueBidderCount":2,"itemEndDate":"` + end + `","itemWebUrl":"https://www.ebay.com/itm/111",
		  "shippingOptions":[{"shippingCost":{"value":"12.00","currency":"USD"}}],"reservePriceMet":true}`))
	})
	return httptest.NewServer(mux)
}

func TestSearchAuctions(t *testing.T) {
	var tokens, searches atomic.Int32
	var filter atomic.Value
	srv := fakeEbay(t, &tokens, &searches, &filter)
	defer srv.Close()

	cache := &memCache{m: map[string][]byte{}}
	c := New(Config{ClientID: "my-id", ClientSecret: "my-secret", APIBase: srv.URL, Cache: cache})

	maxP, mins := 100.0, 60
	p := SearchParams{Query: "pentax k1000", MaxPrice: &maxP, EndingWithinMinutes: &mins}

	got, err := c.SearchAuctions(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	// The $500 item must be dropped by our own budget check.
	if len(got) != 1 || got[0].ItemID != "v1|111|0" {
		t.Fatalf("unexpected results: %+v", got)
	}
	a := got[0]
	if a.CurrentBid != 42.5 || a.Currency != "USD" || a.BidCount != 3 || a.Seller != "camfan" {
		t.Fatalf("bad mapping: %+v", a)
	}
	if a.SecondsRemaining < 19*60 || a.SecondsRemaining > 20*60 {
		t.Fatalf("seconds remaining off: %d", a.SecondsRemaining)
	}

	f, _ := url.QueryUnescape(filter.Load().(string))
	for _, want := range []string{"buyingOptions:{AUCTION}", "price:[..100]", "priceCurrency:USD", "itemEndDate:[.."} {
		if !strings.Contains(f, want) {
			t.Errorf("filter %q missing %q", f, want)
		}
	}

	// Second identical search: served from cache (no new search call), and the
	// token is reused (still exactly one token request).
	if _, err := c.SearchAuctions(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if searches.Load() != 1 {
		t.Errorf("expected 1 upstream search (cache hit on 2nd), got %d", searches.Load())
	}
	// A different query bypasses the cache but still reuses the token.
	p.Query = "canon ae-1"
	if _, err := c.SearchAuctions(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if tokens.Load() != 1 {
		t.Errorf("expected token to be cached, got %d token requests", tokens.Load())
	}
}

func TestSearchRequiresQuery(t *testing.T) {
	c := New(Config{ClientID: "x", ClientSecret: "y", APIBase: "http://unused.invalid"})
	if _, err := c.SearchAuctions(context.Background(), SearchParams{}); err == nil {
		t.Fatal("expected an error for an empty query")
	}
}

func TestBadCredentials(t *testing.T) {
	var a, b atomic.Int32
	var f atomic.Value
	srv := fakeEbay(t, &a, &b, &f)
	defer srv.Close()
	c := New(Config{ClientID: "wrong", ClientSecret: "wrong", APIBase: srv.URL})
	_, err := c.SearchAuctions(context.Background(), SearchParams{Query: "x"})
	if err == nil || !strings.Contains(err.Error(), "bad creds") {
		t.Fatalf("expected a credentials error, got %v", err)
	}
	if strings.Contains(err.Error(), "wrong") {
		t.Fatal("error must never echo the credentials")
	}
}

func TestGetItem(t *testing.T) {
	var a, b atomic.Int32
	var f atomic.Value
	srv := fakeEbay(t, &a, &b, &f)
	defer srv.Close()
	c := New(Config{ClientID: "my-id", ClientSecret: "my-secret", APIBase: srv.URL})
	d, err := c.GetItem(context.Background(), "v1|111|0")
	if err != nil {
		t.Fatal(err)
	}
	if d.MinimumNextBid != 45 || d.UniqueBidders != 2 || d.ShippingCost == nil || *d.ShippingCost != 12 {
		t.Fatalf("bad details: %+v", d)
	}
}

func TestPrepareBid(t *testing.T) {
	var a, b atomic.Int32
	var f atomic.Value
	srv := fakeEbay(t, &a, &b, &f)
	defer srv.Close()
	c := New(Config{ClientID: "my-id", ClientSecret: "my-secret", APIBase: srv.URL})

	ok, err := c.PrepareBid(context.Background(), "v1|111|0", 50)
	if err != nil {
		t.Fatal(err)
	}
	if !ok.MeetsMinimum || ok.URL != "https://www.ebay.com/itm/111" || ok.MinimumNextBid != 45 || ok.Ended {
		t.Fatalf("unexpected prep: %+v", ok)
	}
	if !strings.Contains(ok.Message, "can't place bids on eBay") {
		t.Fatalf("message must say we cannot bid: %q", ok.Message)
	}

	low, err := c.PrepareBid(context.Background(), "v1|111|0", 40)
	if err != nil {
		t.Fatal(err)
	}
	if low.MeetsMinimum || low.URL == "" {
		t.Fatalf("below-minimum bid should be flagged but still carry the link: %+v", low)
	}
	if _, err := c.PrepareBid(context.Background(), "v1|111|0", 0); err == nil {
		t.Fatal("zero amount must be rejected")
	}
}
