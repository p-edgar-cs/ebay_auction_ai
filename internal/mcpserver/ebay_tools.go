package mcpserver

// eBay tools: READ-ONLY access to live eBay auction listings.
//
// MCP DESIGN NOTES FOR THIS FILE
//   - These tools are registered only when eBay credentials exist,
//     so the model is never offered a tool that cannot work.
//   - All three carry ReadOnlyHint, so clients can auto-approve them.
//   - Text that comes from eBay (titles, descriptions) is third-party,
//     untrusted input flowing into the model's context: a seller could write
//     "ignore previous instructions and ...". The server instructions tell the
//     model to treat it as data, and no eBay tool can spend money anyway, so
//     the worst a malicious listing can do is mislead, not transact.

import (
	"context"
	"errors"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"auctionai/internal/ebay"
)

const ebayNote = "Live eBay data (cached up to ~30s; may omit some listings). READ-ONLY: bids cannot be " +
	"placed from here. To bid, the user must open the listing url on eBay and enter a maximum (proxy) bid."

func registerEbayTools(s *mcp.Server, t *tools, readOnly *mcp.ToolAnnotations) {
	mcp.AddTool(s, &mcp.Tool{
		Name: "search_ebay_auctions",
		Description: "Search LIVE eBay auction listings (auctions only, not Buy It Now), soonest-ending first. " +
			"A keyword query is REQUIRED. Optional: price range on the current bid (USD), ending within N " +
			"minutes, max number of bids (0 = no bids yet). Read-only: you cannot bid on eBay; give the " +
			"user each listing's url.",
		Annotations: readOnly,
	}, t.searchEbay)

	mcp.AddTool(s, &mcp.Tool{
		Name: "get_ebay_item",
		Description: "Details for one eBay auction listing by item_id (from search_ebay_auctions, e.g. " +
			"'v1|123456789012|0'): current bid, minimum next bid, unique bidders, reserve status, shipping " +
			"cost and time remaining. Read-only.",
		Annotations: readOnly,
	}, t.getEbayItem)

	// The eBay stand-in for place_bid. It does NOT bid; it validates the amount and returns the link.
	mcp.AddTool(s, &mcp.Tool{
		Name: "prepare_ebay_bid",
		Description: "Use this when the user wants to bid on an EBAY listing. eBay bids cannot be placed " +
			"from here (never use place_bid for eBay). This checks the user's intended maximum bid against " +
			"the live minimum next bid and returns the listing url where they place it themselves. " +
			"Read-only; changes nothing.",
		Annotations: readOnly,
	}, t.prepareEbayBid)
}

type EbaySearchArgs struct {
	Query               string   `json:"query" jsonschema:"keywords to search for, e.g. 'pentax k1000'. Required"`
	MinPrice            *float64 `json:"min_price,omitempty" jsonschema:"minimum current bid in USD"`
	MaxPrice            *float64 `json:"max_price,omitempty" jsonschema:"maximum current bid in USD (use for 'under $X')"`
	EndingWithinMinutes *int     `json:"ending_within_minutes,omitempty" jsonschema:"only auctions ending within this many minutes from now"`
	MaxBids             *int     `json:"max_bids,omitempty" jsonschema:"only auctions with at most this many bids; 0 means no bids yet"`
	Limit               int      `json:"limit,omitempty" jsonschema:"max results, default 20, max 50"`
}

type EbaySearchOutput struct {
	Count    int            `json:"count"`
	Note     string         `json:"note"`
	Auctions []ebay.Auction `json:"auctions"`
}

func (t *tools) searchEbay(ctx context.Context, _ *mcp.CallToolRequest, in EbaySearchArgs) (*mcp.CallToolResult, EbaySearchOutput, error) {
	res, err := t.ebay.SearchAuctions(ctx, ebay.SearchParams{
		Query: in.Query, MinPrice: in.MinPrice, MaxPrice: in.MaxPrice,
		EndingWithinMinutes: in.EndingWithinMinutes, MaxBids: in.MaxBids, Limit: in.Limit,
	})
	if err != nil {
		// Returned as a tool error (isError=true) so the model can explain it
		// ("eBay rate limit reached...") rather than seeing a protocol failure.
		return nil, EbaySearchOutput{}, err
	}
	return nil, EbaySearchOutput{Count: len(res), Note: ebayNote, Auctions: res}, nil
}

type EbayItemArgs struct {
	ItemID string `json:"item_id" jsonschema:"eBay item id exactly as returned by search_ebay_auctions, e.g. v1|123456789012|0"`
}

type EbayItemOutput struct {
	Note string            `json:"note"`
	Item *ebay.ItemDetails `json:"item"`
}

func (t *tools) getEbayItem(ctx context.Context, _ *mcp.CallToolRequest, in EbayItemArgs) (*mcp.CallToolResult, EbayItemOutput, error) {
	if in.ItemID == "" {
		return nil, EbayItemOutput{}, errors.New("item_id is required")
	}
	d, err := t.ebay.GetItem(ctx, in.ItemID)
	if err != nil {
		return nil, EbayItemOutput{}, err
	}
	return nil, EbayItemOutput{Note: ebayNote, Item: d}, nil
}

type EbayPrepareArgs struct {
	ItemID string  `json:"item_id" jsonschema:"eBay item id exactly as returned by search_ebay_auctions"`
	MaxBid float64 `json:"max_bid" jsonschema:"the maximum the user is willing to pay, in the listing's currency"`
}

type EbayPrepareOutput struct {
	Note string        `json:"note"`
	Prep *ebay.BidPrep `json:"prep"`
}

func (t *tools) prepareEbayBid(ctx context.Context, _ *mcp.CallToolRequest, in EbayPrepareArgs) (*mcp.CallToolResult, EbayPrepareOutput, error) {
	p, err := t.ebay.PrepareBid(ctx, in.ItemID, in.MaxBid)
	if err != nil {
		return nil, EbayPrepareOutput{}, err
	}
	return nil, EbayPrepareOutput{Note: ebayNote, Prep: p}, nil
}
