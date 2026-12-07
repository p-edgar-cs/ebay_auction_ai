package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDotEnvLoadsButRealEnvWins(t *testing.T) {
	dir := t.TempDir()
	envFile := filepath.Join(dir, ".env")
	content := "# comment\n\nEBAY_CLIENT_ID=\"from-file\"\nexport EBAY_CLIENT_SECRET='file-secret'\nREDIS_ADDR=file-redis:6379\n"
	if err := os.WriteFile(envFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AUCTION_ENV_FILE", envFile)
	t.Setenv("REDIS_ADDR", "real-env:6379") // must beat the file
	os.Unsetenv("EBAY_CLIENT_ID")
	os.Unsetenv("EBAY_CLIENT_SECRET")
	t.Cleanup(func() { os.Unsetenv("EBAY_CLIENT_ID"); os.Unsetenv("EBAY_CLIENT_SECRET") })

	c := Load()
	if c.EbayClientID != "from-file" || c.EbayClientSecret != "file-secret" {
		t.Fatalf("quotes/export not handled: %+v", c)
	}
	if c.RedisAddr != "real-env:6379" {
		t.Fatalf("real env should win, got %s", c.RedisAddr)
	}
}
