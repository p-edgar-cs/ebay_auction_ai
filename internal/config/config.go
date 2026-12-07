// Package config loads runtime configuration from environment variables
// (12-factor style). Defaults match docker-compose.yml for zero-config dev.
package config

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Config struct {
	DatabaseURL      string
	RedisAddr        string
	KafkaBrokers     []string
	HTTPAddr         string
	StdioUserID      int64 // StdioUserID is the identity used by the stdio MCP binary.
	EbayClientID     string
	EbayClientSecret string
	EbaySandbox      bool   // EBAY_ENV=sandbox
	EbayMarketplace  string // EBAY_MARKETPLACE, default EBAY_US
}

func Load() Config {
	loadDotEnv() // fills in anything not already set in the real environment
	uid, _ := strconv.ParseInt(get("AUCTION_USER_ID", "1"), 10, 64)
	return Config{
		DatabaseURL:  get("DATABASE_URL", "postgres://auction:auction@localhost:5432/auction?sslmode=disable"),
		RedisAddr:    get("REDIS_ADDR", "localhost:6379"),
		KafkaBrokers: strings.Split(get("KAFKA_BROKERS", "localhost:9092"), ","),
		HTTPAddr:     get("HTTP_ADDR", ":8080"),
		StdioUserID:  uid,

		EbayClientID:     os.Getenv("EBAY_CLIENT_ID"),
		EbayClientSecret: os.Getenv("EBAY_CLIENT_SECRET"),
		EbaySandbox:      strings.EqualFold(os.Getenv("EBAY_ENV"), "sandbox"),
		EbayMarketplace:  get("EBAY_MARKETPLACE", "EBAY_US"),
	}
}

func get(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func loadDotEnv() {
	candidates := []string{os.Getenv("AUCTION_ENV_FILE"), ".env"}
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		candidates = append(candidates, filepath.Join(dir, "..", ".env"), filepath.Join(dir, ".env"))
	}
	for _, path := range candidates {
		if path == "" {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		parseDotEnv(bufio.NewScanner(f))
		f.Close()
		return
	}
}

func parseDotEnv(sc *bufio.Scanner) {
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || k == "" {
			continue
		}
		if len(v) >= 2 && (v[0] == '"' || v[0] == '\'') && v[len(v)-1] == v[0] {
			v = v[1 : len(v)-1] // strip matching quotes
		}
		if _, set := os.LookupEnv(k); !set {
			os.Setenv(k, v)
		}
	}
}
