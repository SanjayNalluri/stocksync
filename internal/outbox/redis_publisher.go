package outbox

import (
	"context"
	"log"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// RedisPublisher appends each event to a Redis Stream.
// Other services read the stream to react to new orders.
type RedisPublisher struct {
	Client *redis.Client
	Stream string // e.g. "orders.events"
}

func (p RedisPublisher) Publish(ctx context.Context, e Event) error {
	id, err := p.Client.XAdd(ctx, &redis.XAddArgs{
		Stream: p.Stream,
		MaxLen: 100000, // keep the stream from growing forever
		Approx: true,
		Values: map[string]interface{}{
			"event_id":   strconv.FormatInt(e.ID, 10), // lets readers skip duplicates
			"event_type": e.EventType,
			"payload":    string(e.Payload),
		},
	}).Result()
	if err != nil {
		return err // the relay keeps the event unsent and retries later
	}
	log.Printf("[outbox] event #%d -> %s (%s)", e.ID, p.Stream, id)
	return nil
}