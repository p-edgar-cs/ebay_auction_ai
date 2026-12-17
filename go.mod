module auctionai

go 1.23.0

// Run `go mod tidy` once after unpacking: it resolves transitive deps and
// writes go.sum. Versions below are minimums; tidy may bump them.
require (
	github.com/modelcontextprotocol/go-sdk v1.0.0
	github.com/redis/go-redis/v9 v9.7.0
)

require (
	github.com/cespare/xxhash/v2 v2.2.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/google/jsonschema-go v0.3.0 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
)
