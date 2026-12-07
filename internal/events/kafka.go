// Package events contains the Kafka plumbing:
//   - Producer:  thin wrapper over kafka-go's Writer
//   - Relay:     drains the Postgres outbox table into Kafka
//   - Consume:   a resilient consumer-group loop
package events

import (
	"context"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

// EnsureTopic creates the topic if needed. Best-effort: failures (e.g. topic
// already exists) are only logged.
func EnsureTopic(ctx context.Context, log *slog.Logger, brokers []string, topic string, partitions int) {
	conn, err := kafka.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		log.Warn("kafka dial failed", "err", err)
		return
	}
	defer conn.Close()
	ctrl, err := conn.Controller()
	if err != nil {
		log.Warn("kafka controller lookup failed", "err", err)
		return
	}
	cc, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
	if err != nil {
		log.Warn("kafka controller dial failed", "err", err)
		return
	}
	defer cc.Close()
	if err := cc.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: partitions, ReplicationFactor: 1}); err != nil {
		log.Info("create topic (may already exist)", "topic", topic, "err", err)
	}
}

// ---------------------------------------------------------------------------
// Producer
// ---------------------------------------------------------------------------

type Producer struct{ w *kafka.Writer }

func NewProducer(brokers []string) *Producer {
	return &Producer{w: &kafka.Writer{
		Addr: kafka.TCP(brokers...),
		// Hash balancer: same key => same partition => per-auction ordering.
		Balancer: &kafka.Hash{},
		// Wait for all in-sync replicas: we only mark outbox rows published
		// after Kafka has durably accepted them.
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 10 * time.Millisecond,
	}}
}

func (p *Producer) Publish(ctx context.Context, msgs ...kafka.Message) error {
	return p.w.WriteMessages(ctx, msgs...)
}

func (p *Producer) Close() error { return p.w.Close() }

// ---------------------------------------------------------------------------
// Outbox relay
// ---------------------------------------------------------------------------

// Relay moves rows from the `outbox` table to Kafka.
//
// DELIVERY GUARANTEE: at-least-once. If we crash after Kafka accepts a batch
// but before the UPDATE commits, the batch is re-sent on restart. Consumers
// must therefore be idempotent (de-dupe on event_id).
//
// FOR UPDATE SKIP LOCKED lets several relay instances run side by side
// without double-processing the same rows. (If you need strict global
// ordering per auction across relays, run a single relay or shard the outbox
// by key.)
type Relay struct {
	pool *pgxpool.Pool
	prod *Producer
	log  *slog.Logger
}

func NewRelay(pool *pgxpool.Pool, prod *Producer, log *slog.Logger) *Relay {
	return &Relay{pool: pool, prod: prod, log: log}
}

func (r *Relay) Run(ctx context.Context) {
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	for {
		// Drain in a tight loop while batches are full, then idle on the ticker.
		for {
			n, err := r.flush(ctx)
			if err != nil {
				r.log.Error("outbox flush failed", "err", err)
				break
			}
			if n < 100 {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (r *Relay) flush(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	rows, err := tx.Query(ctx, `
		SELECT id, topic, key, payload FROM outbox
		 WHERE published_at IS NULL
		 ORDER BY id LIMIT 100
		 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return 0, err
	}
	var ids []int64
	var msgs []kafka.Message
	for rows.Next() {
		var id int64
		var topic, key string
		var payload []byte // jsonb scans into raw JSON bytes
		if err := rows.Scan(&id, &topic, &key, &payload); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
		msgs = append(msgs, kafka.Message{Topic: topic, Key: []byte(key), Value: payload})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}

	if err := r.prod.Publish(ctx, msgs...); err != nil {
		return 0, err // rows stay unpublished; next tick retries
	}
	if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	return len(ids), tx.Commit(ctx)
}

// ---------------------------------------------------------------------------
// Consumer
// ---------------------------------------------------------------------------

type Handler func(ctx context.Context, m kafka.Message) error

// Consume runs a consumer-group loop until ctx is cancelled.
//
// Consumers sharing a groupID split the partitions between them (work
// sharing, e.g. the outbid notifier). Consumers with DIFFERENT groupIDs each
// see every message (broadcast, e.g. one group per API instance so every
// instance can push to its own SSE clients).
//
// Offsets are committed after the handler returns, so processing is
// at-least-once. Handler errors are logged and skipped; in production, route
// them to a dead-letter topic instead.
func Consume(ctx context.Context, log *slog.Logger, brokers []string, groupID, topic string, h Handler) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, GroupID: groupID, Topic: topic,
		MinBytes: 1, MaxBytes: 10e6,
		// Applies only when the group has no committed offset yet: start from
		// "now" so a fresh SSE group doesn't replay the whole topic.
		StartOffset: kafka.LastOffset,
	})
	defer r.Close()

	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warn("kafka fetch error", "group", groupID, "err", err)
			time.Sleep(time.Second)
			continue
		}
		if err := h(ctx, m); err != nil {
			log.Error("handler failed", "group", groupID, "offset", m.Offset, "err", err)
		}
		if err := r.CommitMessages(ctx, m); err != nil {
			log.Error("commit failed", "group", groupID, "err", err)
		}
	}
}
