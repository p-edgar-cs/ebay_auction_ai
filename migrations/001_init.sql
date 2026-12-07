-- =============================================================================
-- Schema for the auction platform.
-- Money is ALWAYS stored as integer cents (BIGINT). Never floats.
-- =============================================================================

CREATE TABLE users (
    id         BIGSERIAL PRIMARY KEY,
    name       TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE auctions (
    id                   BIGSERIAL PRIMARY KEY,
    title                TEXT   NOT NULL,
    description          TEXT   NOT NULL DEFAULT '',
    category             TEXT   NOT NULL DEFAULT 'general',
    starting_price_cents BIGINT NOT NULL CHECK (starting_price_cents >= 0),
    -- Denormalised "current price" so reads never need to aggregate bids.
    current_price_cents  BIGINT NOT NULL CHECK (current_price_cents >= 0),
    min_increment_cents  BIGINT NOT NULL DEFAULT 100 CHECK (min_increment_cents > 0),
    highest_bidder_id    BIGINT REFERENCES users(id),
    bid_count            INT    NOT NULL DEFAULT 0,
    ends_at              TIMESTAMPTZ NOT NULL,
    status               TEXT   NOT NULL DEFAULT 'active'
                         CHECK (status IN ('active', 'ended', 'cancelled')),
    -- OPTIMISTIC LOCKING column: incremented on every successful bid.
    -- A bid commits only if the version it read is still the current one.
    version              BIGINT NOT NULL DEFAULT 0,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Partial index: the hot query is "active auctions ending soon".
CREATE INDEX idx_auctions_active_ending ON auctions (ends_at) WHERE status = 'active';

-- Append-only bid ledger (source of truth for history).
CREATE TABLE bids (
    id              BIGSERIAL PRIMARY KEY,
    auction_id      BIGINT NOT NULL REFERENCES auctions(id),
    user_id         BIGINT NOT NULL REFERENCES users(id),
    amount_cents    BIGINT NOT NULL CHECK (amount_cents > 0),
    -- IDEMPOTENCY: a client retrying the same logical request reuses the key.
    -- The UNIQUE constraint is the final arbiter even under concurrent retries.
    idempotency_key TEXT   NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, idempotency_key)
);
CREATE INDEX idx_bids_auction ON bids (auction_id, id DESC);

CREATE TABLE watchlist (
    user_id    BIGINT NOT NULL REFERENCES users(id),
    auction_id BIGINT NOT NULL REFERENCES auctions(id),
    PRIMARY KEY (user_id, auction_id)
);

-- TRANSACTIONAL OUTBOX: events are written in the SAME transaction as the bid,
-- then relayed to Kafka by a background worker. This avoids the dual-write
-- problem (DB commit succeeds but Kafka publish fails, or vice versa).
CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT        NOT NULL,
    key          TEXT        NOT NULL,   -- Kafka partition key (auction id)
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- ------------------------------- seed data ----------------------------------
-- Users only. There are intentionally NO hardcoded auctions: real auctions come
-- from eBay (read-only, via the eBay MCP tools). The local auctions table is
-- the engine for the bidding / concurrency demo and starts empty; add test
-- auctions by hand with INSERT (see README) when you want to demo place_bid.
INSERT INTO users (name) VALUES ('alice'), ('bob'), ('carol');
