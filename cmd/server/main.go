// Command server runs everything that must be long-lived:
//   - REST API + SSE stream
//   - MCP server over Streamable HTTP at /mcp
//   - Outbox relay (Postgres -> Kafka)
//   - Kafka consumers (SSE broadcaster, outbid notifier)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/segmentio/kafka-go"

	"auctionai/internal/api"
	"auctionai/internal/cache"
	"auctionai/internal/config"
	"auctionai/internal/domain"
	"auctionai/internal/ebay"
	"auctionai/internal/events"
	"auctionai/internal/mcpserver"
	"auctionai/internal/service"
	"auctionai/internal/sse"
	"auctionai/internal/store"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.Load()

	// Cancelled on Ctrl-C / SIGTERM; every goroutine below watches this ctx.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// ---- Infrastructure ------------------------------------------------------
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Error("postgres ping", "err", err)
		os.Exit(1)
	}

	rc := cache.New(cfg.RedisAddr)
	if err := rc.Ping(ctx); err != nil {
		log.Warn("redis unavailable; running without cache/rate-limit", "err", err)
	}

	svc := service.New(store.New(pool), rc, log)
	hub := sse.NewHub()

	// eBay is optional: with no credentials the eBay MCP tools just aren't
	// registered. Responses are cached in Redis (rc satisfies ebay.Cache).
	var eb *ebay.Client
	if cfg.EbayClientID != "" && cfg.EbayClientSecret != "" {
		eb = ebay.New(ebay.Config{
			ClientID: cfg.EbayClientID, ClientSecret: cfg.EbayClientSecret,
			Sandbox: cfg.EbaySandbox, Marketplace: cfg.EbayMarketplace, Cache: rc,
		})
		log.Info("ebay integration enabled", "sandbox", cfg.EbaySandbox, "marketplace", cfg.EbayMarketplace)
	} else {
		log.Info("ebay integration disabled (set EBAY_CLIENT_ID and EBAY_CLIENT_SECRET to enable)")
	}

	// ---- Kafka workers -------------------------------------------------------
	events.EnsureTopic(ctx, log, cfg.KafkaBrokers, domain.TopicBids, 3)

	prod := events.NewProducer(cfg.KafkaBrokers)
	defer prod.Close()
	go events.NewRelay(pool, prod, log).Run(ctx)

	// Broadcast consumer: group id unique per instance => every instance sees
	// every event and pushes it to its own SSE clients.
	host, _ := os.Hostname()
	go events.Consume(ctx, log, cfg.KafkaBrokers, "sse-"+host, domain.TopicBids,
		func(_ context.Context, m kafka.Message) error {
			var ev domain.BidPlacedEvent
			if err := json.Unmarshal(m.Value, &ev); err != nil {
				return err
			}
			// PRIVACY: publish a PUBLIC projection. The Kafka event contains
			// bidder IDs; browsers must not receive them.
			pub, _ := json.Marshal(map[string]any{
				"auction_id":        ev.AuctionID,
				"current_price_usd": domain.Dollars(ev.AmountCents),
				"bid_count":         ev.BidCount,
				"ends_at":           ev.EndsAt,
				"at":                ev.OccurredAt,
			})
			hub.Publish(ev.AuctionID, sse.Event{Name: "bid", Data: pub})
			return nil
		})

	// Work-sharing consumer: one fixed group id => instances split partitions.
	// Replace the log line with push/email/SMS in a real system.
	go events.Consume(ctx, log, cfg.KafkaBrokers, "outbid-notifier", domain.TopicBids,
		func(_ context.Context, m kafka.Message) error {
			var ev domain.BidPlacedEvent
			if err := json.Unmarshal(m.Value, &ev); err != nil {
				return err
			}
			if ev.PreviousBidderID != nil {
				log.Info("NOTIFY outbid", "user", *ev.PreviousBidderID, "auction", ev.AuctionID,
					"new_price_usd", domain.Dollars(ev.AmountCents), "event_id", ev.EventID)
			}
			return nil
		})

	// ---- HTTP ----------------------------------------------------------------
	mux := http.NewServeMux()
	api.New(svc, hub, log).Register(mux)

	// MCP over Streamable HTTP.
	//
	// The callback runs for each new MCP session (and per request in stateless
	// mode). We build a *separate mcp.Server per caller*, bound to the
	// authenticated user, so tool handlers can never act as someone else.
	mcpHandler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		return mcpserver.New(svc, eb, api.UserID(r))
	}, nil)
	mux.Handle("/mcp", requireUser(mcpHandler))

	srv := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: mux,
		// ReadHeaderTimeout guards against slowloris. We intentionally set NO
		// WriteTimeout: SSE and MCP streaming responses are long-lived.
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Info("listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

// requireUser is the demo authentication gate for /mcp. In production replace
// it with OAuth 2.1 bearer-token validation, which is what the MCP spec
// prescribes for remote servers.
func requireUser(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if api.UserID(r) == 0 {
			http.Error(w, "missing or invalid X-User-ID", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
