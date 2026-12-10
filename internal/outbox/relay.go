package outbox

import (
	"context"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Event is one row from the outbox table.
type Event struct {
	ID        int64
	EventType string
	Payload   []byte
}

// Publisher sends an event somewhere (a log for now; later Redis, Kafka, email...).
type Publisher interface {
	Publish(ctx context.Context, e Event) error
}

// LogPublisher just prints the event. Good enough to prove the pattern works.
type LogPublisher struct{}

func (LogPublisher) Publish(ctx context.Context, e Event) error {
	log.Printf("[outbox] published event #%d %s %s", e.ID, e.EventType, e.Payload)
	return nil
}

// Relay keeps sending unsent outbox events.
type Relay struct {
	Pool      *pgxpool.Pool
	Publisher Publisher
	Interval  time.Duration // how often to check for new events
	BatchSize int           // how many events to send per check
}

// Run loops until ctx is cancelled (when the server shuts down).
func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if n, err := r.ProcessBatch(ctx); err != nil {
				log.Printf("[outbox] error: %v", err)
			} else if n > 0 {
				log.Printf("[outbox] sent %d event(s)", n)
			}
		}
	}
}

// ProcessBatch sends up to BatchSize unsent events and marks them as sent.
func (r *Relay) ProcessBatch(ctx context.Context) (int, error) {
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	// FOR UPDATE SKIP LOCKED: if several relays run at once (several servers),
	// each grabs DIFFERENT events, so no event is sent twice at the same time.
	rows, err := tx.Query(ctx,
		`SELECT id, event_type, payload
		   FROM outbox
		  WHERE published_at IS NULL
		  ORDER BY id
		  LIMIT $1
		  FOR UPDATE SKIP LOCKED`, r.BatchSize)
	if err != nil {
		return 0, err
	}
	var events []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.EventType, &e.Payload); err != nil {
			rows.Close()
			return 0, err
		}
		events = append(events, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return 0, nil
	}

	// Send each event; stop at the first failure (the rest stay unsent and retry next time)
	var sent []int64
	for _, e := range events {
		if err := r.Publisher.Publish(ctx, e); err != nil {
			log.Printf("[outbox] publish failed for #%d: %v", e.ID, err)
			break
		}
		sent = append(sent, e.ID)
	}

	// Mark the sent ones as published
	if len(sent) > 0 {
		_, err = tx.Exec(ctx,
			`UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, sent)
		if err != nil {
			return 0, err
		}
	}
	return len(sent), tx.Commit(ctx)
}