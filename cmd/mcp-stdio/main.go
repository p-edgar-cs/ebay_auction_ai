package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"auctionai/internal/cache"
	"auctionai/internal/config"
	"auctionai/internal/ebay"
	"auctionai/internal/mcpserver"
	"auctionai/internal/service"
	"auctionai/internal/store"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil)) // STDERR, never stdout
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	rc := cache.New(cfg.RedisAddr)
	svc := service.New(store.New(pool), rc, log)

	// Optional eBay integration. Claude Desktop launches this binary with only
	// the env vars in claude_desktop_config.json, so config.Load() also reads
	// the project's git-ignored .env (found relative to bin/mcp-stdio).
	var eb *ebay.Client
	if cfg.EbayClientID != "" && cfg.EbayClientSecret != "" {
		eb = ebay.New(ebay.Config{
			ClientID: cfg.EbayClientID, ClientSecret: cfg.EbayClientSecret,
			Sandbox: cfg.EbaySandbox, Marketplace: cfg.EbayMarketplace, Cache: rc,
		})
		log.Info("ebay integration enabled", "sandbox", cfg.EbaySandbox)
	} else {
		log.Info("ebay integration disabled (no EBAY_CLIENT_ID / EBAY_CLIENT_SECRET)")
	}

	server := mcpserver.New(svc, eb, cfg.StdioUserID)
	log.Info("mcp stdio server starting", "user_id", cfg.StdioUserID)

	// Run blocks, serving requests until the client closes stdin or ctx ends.
	if err := server.Run(ctx, &mcp.StdioTransport{}); err != nil {
		log.Error("mcp server", "err", err)
		os.Exit(1)
	}
}
