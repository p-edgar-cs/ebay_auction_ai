# EbayAuctionAI: an auction platform with a Claude assistant (Go + MCP)

Users bid on products; Claude acts as an auction assistant through **MCP tools**
that talk to the same backend as the web API.

```
                      ┌────────────────────────────┐
 Claude Desktop/Code ─┤ MCP (stdio or HTTP /mcp)   │
                      └─────────────┬──────────────┘
 Browser ── REST / SSE ─────────────┤
                                    ▼
                          service layer (rate limit, cache-aside)
                         ┌──────────┴───────────┐
                         ▼                      ▼
                  PostgreSQL                  Redis
        auctions(version) · bids(UNIQUE key)   version-guarded cache
        outbox (same tx as the bid)            + rate limiter
                         │
                   outbox relay (SKIP LOCKED)
                         ▼
                       Kafka  auction.bids (key = auction_id)
                  ┌──────┴───────────┐
                  ▼                  ▼
        SSE broadcaster         outbid notifier
        (group per instance)    (shared group)
                  ▼
           browsers via SSE
```

## Quick start

```bash
make up          # Postgres (schema + seed data), Redis, Kafka
make tidy        # go mod tidy (fetches deps, writes go.sum)
make run         # server on :8080
make test        # concurrency + idempotency tests against real Postgres
```

The local `auctions` table starts **empty** (no hardcoded auctions; real ones come from eBay,
see below). To demo the bidding engine, add a test auction by hand:

```bash
docker compose exec postgres psql -U auction -d auction -c "INSERT INTO auctions (title, category, starting_price_cents, current_price_cents, min_increment_cents, ends_at) VALUES ('Test Camera', 'electronics', 4000, 4000, 250, now() + interval '2 hours');"
```

Try the REST API (demo auth = `X-User-ID` header; seed users are 1, 2, 3):

```bash
curl -s localhost:8080/api/auctions?max_price=100\&ending_within_minutes=60 | jq
curl -N localhost:8080/api/auctions/1/events            # terminal 1: live stream
curl -s -X POST localhost:8080/api/auctions/1/bids \    # terminal 2
  -H 'X-User-ID: 2' -H 'Idempotency-Key: abc-123' \
  -H 'Content-Type: application/json' -d '{"amount_usd": 45}'
```

Re-run the POST with the same `Idempotency-Key`: you get the original bid back, no second bid.

## Connecting Claude

**Claude Desktop / Claude Code (stdio):** `make build`, then add to your MCP config:

```json
{
  "mcpServers": {
    "auction": {
      "command": "/absolute/path/to/bin/mcp-stdio",
      "env": {
        "DATABASE_URL": "postgres://auction:auction@localhost:5432/auction?sslmode=disable",
        "REDIS_ADDR": "localhost:6379",
        "AUCTION_USER_ID": "1"
      }
    }
  }
}
```

![Claude config on Claude Desktop](claude_config.png)

Claude Code over HTTP: `claude mcp add --transport http auction http://localhost:8080/mcp --header "X-User-ID: 1"`

Explore the tools without an LLM: `make build && make inspect` (MCP Inspector).

Example conversations on Claude Desktop.

**Real eBay auctions** (needs the eBay keys, see below):

1. "Find MacBook Air auctions on eBay ending in the next 12 hours under $1000."
note: If you don't specify, it will exclude accesories/chargers etc...
![Search results](convo_1_part1.png)
![Search results, continued](convo_1_part2.png)
2. "What's the highest I can bid on the third one without exceeding my $1000 budget?"
![Max bid calculation](convo_2.png)
3. "I want to bid $930 on it" Claude can't bid on eBay, so it calls `prepare_ebay_bid`, which
   checks $930 against eBay's live minimum next bid and returns the **listing link**, where you
   enter $930 as your maximum bid yourself.
![prepare_ebay_bid check](convo_3.png)

*Note: You can specify many attributes, such as specific model of item, min and max price, only new items or only used items, and more. You may also ask it to retrieve multiple different items in the same prompt. It's 1 API request per item to endpoint called search_ebay_auctions*

**This platform's own auctions** (the bidding engine; add a test auction first, see above):

1. "Find me auctions ending in the next hour with bids under $100."
2. "What's the highest I can bid without exceeding my $150 budget?"
3. "Place a bid of $120." (Claude asks you to approve, then `place_bid` runs the real transaction.)

## eBay integration (read-only, live auctions)

Three extra MCP tools search **real eBay auctions** through eBay's Buy Browse API
(`internal/ebay`, wired in `internal/mcpserver/ebay_tools.go`):

| Tool | What it does |
|---|---|
| `search_ebay_auctions` | keyword (required) + max/min price, ending within N minutes, max bids; soonest-ending first |
| `get_ebay_item` | one listing: current bid, minimum next bid, unique bidders, reserve status, shipping |
| `prepare_ebay_bid` | "I want to bid $X": validates X against the live minimum and returns the listing link (it never bids) |

**Setup.** Create a *Production* keyset at developer.ebay.com (opt out of the
marketplace-account-deletion notifications if you store no eBay user data), then put the keys in
a **git-ignored `.env` file** in the project root:

```bash
cp .env.example .env     # then edit .env and fill in EBAY_CLIENT_ID / EBAY_CLIENT_SECRET
make run
```

`.env` is listed in `.gitignore`, so it is never committed; only `.env.example` (blank values) is.
Real environment variables override `.env`. The Go code finds the file next to the project
(`./.env`, or `<binary>/../.env`), so **Claude Desktop needs no secrets in its config**: the
`claude_desktop_config.json` entry only needs `command` (and optionally `AUCTION_USER_ID`).
Put the file elsewhere with `AUCTION_ENV_FILE=/path/to/file`. After editing `.env`, fully quit
(Cmd+Q) and reopen Claude Desktop.

Without the two variables the eBay tools are simply not registered; everything else works as before.

**Limits, by design.** eBay's bidding API (Buy Offer) is approval-only, so these tools never bid:
every result includes the listing `url` and Claude tells you to bid on ebay.com. `place_bid` only
works on this platform's own auctions. Browse results are cached ~30 s in Redis and, per eBay's
developer community, can omit some listings that appear on the website.

Offline tests (fake eBay server, no credentials needed): `go test ./internal/ebay/`

## MCP features used (see `internal/mcpserver/server.go`)

| Feature | Where | Why |
|---|---|---|
| **Tools** (6 + 3 eBay) | `mcp.AddTool` | The spec'd tools; schemas derived from Go structs |
| **Structured output** | typed `Out` structs | Claude gets machine-readable fields (`minimum_next_bid_usd`) for budget math |
| **Tool annotations** | `ReadOnlyHint`, `IdempotentHint` | Read tools can be auto-approved; `place_bid` leaves `destructiveHint` at its default so clients ask the human first |
| **Server instructions** | `ServerOptions.Instructions` | Cross-tool rules ("confirm before bidding") |
| **Resource template** | `auction://{id}` | App-attachable live snapshots |
| **Prompt** | `budget_bidding_strategy` | User-invoked workflow template |
| **Two transports** | stdio + Streamable HTTP | One server definition, two deployments |
| **Error channel** | returned `error` → `isError` | Business errors are visible to the model so it can recover |

**Security notes:** the model never supplies a user ID
(identity is bound per session); the watchlist tool rejects other users' IDs;
bid history pseudonymises other bidders; `place_bid` is rate-limited and idempotent.
