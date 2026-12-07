// Package sse is an in-process pub/sub hub that fans Kafka events out to
// connected Server-Sent-Events clients, grouped by auction.
//
// Multi-instance story: each API instance runs its own Kafka consumer GROUP
// (group id includes the hostname), so every instance receives every event and
// publishes to the browsers connected to *it*. No sticky sessions required.
package sse

import "sync"

type Event struct {
	Name string // SSE "event:" field, e.g. "bid"
	Data []byte // single-line JSON
}

type Hub struct {
	mu   sync.RWMutex
	subs map[int64]map[chan Event]struct{}
}

func NewHub() *Hub { return &Hub{subs: make(map[int64]map[chan Event]struct{})} }

// Subscribe registers a listener for one auction. Call the returned cancel
// func (e.g. via defer) when the client disconnects.
func (h *Hub) Subscribe(auctionID int64) (<-chan Event, func()) {
	ch := make(chan Event, 16) // small buffer absorbs bursts
	h.mu.Lock()
	if h.subs[auctionID] == nil {
		h.subs[auctionID] = make(map[chan Event]struct{})
	}
	h.subs[auctionID][ch] = struct{}{}
	h.mu.Unlock()

	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs[auctionID], ch)
		if len(h.subs[auctionID]) == 0 {
			delete(h.subs, auctionID)
		}
	}
}

// Publish never blocks. A slow client whose buffer is full simply misses the
// event: one stalled browser must not stall the Kafka consumer or other
// clients. Clients can always re-sync via GET /api/auctions/{id}.
func (h *Hub) Publish(auctionID int64, ev Event) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.subs[auctionID] {
		select {
		case ch <- ev:
		default:
		}
	}
}
