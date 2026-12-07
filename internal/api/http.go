// Package api exposes the REST endpoints and the SSE stream used by web
// clients. (Claude does NOT use this; it goes through MCP. Both share the
// same service layer.)
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"auctionai/internal/domain"
	"auctionai/internal/service"
	"auctionai/internal/sse"
)

type Server struct {
	svc *service.Service
	hub *sse.Hub
	log *slog.Logger
}

func New(svc *service.Service, hub *sse.Hub, log *slog.Logger) *Server {
	return &Server{svc: svc, hub: hub, log: log}
}

// Register uses Go 1.22+ method+path patterns, no router dependency needed.
func (s *Server) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /api/auctions", s.search)
	mux.HandleFunc("GET /api/auctions/{id}", s.get)
	mux.HandleFunc("GET /api/auctions/{id}/bids", s.history)
	mux.HandleFunc("POST /api/auctions/{id}/bids", s.placeBid)
	mux.HandleFunc("GET /api/auctions/{id}/events", s.stream)
	mux.HandleFunc("GET /api/me/watchlist", s.watchlist)
}

// UserID extracts the caller identity. DEMO AUTH ONLY: trusting a header is
// not authentication. In production, verify a JWT / OAuth access token here.
func UserID(r *http.Request) int64 {
	id, _ := strconv.ParseInt(r.Header.Get("X-User-ID"), 10, 64)
	return id
}

func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	p := service.SearchParams{Query: q.Get("q"), Category: q.Get("category")}
	if v, err := strconv.ParseFloat(q.Get("min_price"), 64); err == nil {
		p.MinPriceUSD = &v
	}
	if v, err := strconv.ParseFloat(q.Get("max_price"), 64); err == nil {
		p.MaxPriceUSD = &v
	}
	if v, err := strconv.Atoi(q.Get("ending_within_minutes")); err == nil {
		p.EndingWithinMinutes = &v
	}
	p.Limit, _ = strconv.Atoi(q.Get("limit"))
	out, err := s.svc.Search(r.Context(), p, UserID(r))
	s.respond(w, out, err)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	out, err := s.svc.GetAuction(r.Context(), id, UserID(r))
	s.respond(w, out, err)
}

func (s *Server) history(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	out, err := s.svc.BidHistory(r.Context(), id, UserID(r), 0)
	s.respond(w, out, err)
}

func (s *Server) watchlist(w http.ResponseWriter, r *http.Request) {
	uid := UserID(r)
	if uid == 0 {
		http.Error(w, "missing X-User-ID", http.StatusUnauthorized)
		return
	}
	out, err := s.svc.Watchlist(r.Context(), uid)
	s.respond(w, out, err)
}

// placeBid requires an Idempotency-Key header: the standard way to make POSTs
// safe to retry. A client generates a UUID per *logical* bid and re-sends the
// same one if the connection drops.
func (s *Server) placeBid(w http.ResponseWriter, r *http.Request) {
	uid := UserID(r)
	if uid == 0 {
		http.Error(w, "missing X-User-ID", http.StatusUnauthorized)
		return
	}
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		http.Error(w, "Idempotency-Key header is required", http.StatusBadRequest)
		return
	}
	var body struct {
		AmountUSD float64 `json:"amount_usd"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	cents, err := domain.DollarsToCents(body.AmountUSD)
	if err != nil {
		s.respond(w, nil, err)
		return
	}
	out, err := s.svc.PlaceBid(r.Context(), uid, id, cents, "http:"+key)
	s.respond(w, out, err)
}

// stream is the Server-Sent Events endpoint: one long-lived HTTP response
// that the server keeps writing "event:/data:" frames into. SSE (vs
// WebSockets) fits here: updates are one-directional, it rides on plain HTTP,
// and browsers auto-reconnect via EventSource.
//
// NOTE: do not set http.Server.WriteTimeout, it would kill these streams.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	// Subscribe BEFORE reading the snapshot so no event can fall in the gap.
	ch, cancel := s.hub.Subscribe(id)
	defer cancel()

	snap, err := s.svc.GetAuction(r.Context(), id, UserID(r))
	if err != nil {
		s.respond(w, nil, err)
		return
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // stop nginx from buffering the stream

	b, _ := json.Marshal(snap)
	fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", b)
	flusher.Flush()

	// Comment lines (": ...") keep proxies from closing idle connections.
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-r.Context().Done(): // client went away
			return
		case ev := <-ch:
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Name, ev.Data)
			flusher.Flush()
		case <-keepalive.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

// ---------------------------------------------------------------------------

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "invalid auction id", http.StatusBadRequest)
		return 0, false
	}
	return id, true
}

// respond maps domain errors to HTTP status codes.
func (s *Server) respond(w http.ResponseWriter, v any, err error) {
	if err == nil {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(v)
		return
	}
	status, msg := http.StatusInternalServerError, "internal error"
	var low *domain.BidTooLowError
	switch {
	case errors.As(err, &low):
		status, msg = http.StatusUnprocessableEntity, err.Error()
	case errors.Is(err, domain.ErrNotFound):
		status, msg = http.StatusNotFound, err.Error()
	case errors.Is(err, domain.ErrClosed):
		status, msg = http.StatusGone, err.Error()
	case errors.Is(err, domain.ErrConflict), errors.Is(err, domain.ErrAlreadyHighest):
		status, msg = http.StatusConflict, err.Error()
	case errors.Is(err, domain.ErrRateLimited):
		status, msg = http.StatusTooManyRequests, err.Error()
	case errors.Is(err, domain.ErrInvalidAmount), errors.Is(err, domain.ErrIdempotencyMismatch):
		status, msg = http.StatusBadRequest, err.Error()
	default:
		s.log.Error("request failed", "err", err) // don't leak internals to clients
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
