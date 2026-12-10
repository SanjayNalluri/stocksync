package orders

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// OrderPlacedEvent is the message other systems receive when an order is placed.
type OrderPlacedEvent struct {
	OrderID   int64     `json:"order_id"`
	ProductID int64     `json:"product_id"`
	Quantity  int       `json:"quantity"`
	PlacedAt  time.Time `json:"placed_at"`
}

// PlaceIdempotent places an order at most ONCE per idempotency key.
// It returns the order ID and created=true for a new order,
// or the existing order ID and created=false if the key was already used.
// The "order.placed" event is saved in the SAME transaction (outbox pattern).
func PlaceIdempotent(ctx context.Context, pool *pgxpool.Pool, key string, productID int64, qty int) (int64, bool, error) {
	// 1. Fast path: was this key already used?
	if id, found, err := findByKey(ctx, pool, key); err != nil {
		return 0, false, err
	} else if found {
		return id, false, nil
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback(ctx) // undoes everything if we don't commit

	// 2. Reduce stock safely (atomic update)
	var newStock int
	err = tx.QueryRow(ctx,
		`UPDATE products
		    SET stock = stock - $1
		  WHERE id = $2 AND stock >= $1
		  RETURNING stock`, qty, productID).Scan(&newStock)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, ErrOutOfStock
	}
	if err != nil {
		return 0, false, err
	}

	// 3. Save the order with its key (UNIQUE key blocks duplicates)
	var orderID int64
	var placedAt time.Time
	err = tx.QueryRow(ctx,
		`INSERT INTO orders (product_id, quantity, idempotency_key)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (idempotency_key) DO NOTHING
		 RETURNING id, created_at`, productID, qty, key).Scan(&orderID, &placedAt)

	if errors.Is(err, pgx.ErrNoRows) {
		// Duplicate: give back the stock (rollback) and return the first order
		tx.Rollback(ctx)
		id, _, err := findByKey(ctx, pool, key)
		return id, false, err
	}
	if err != nil {
		return 0, false, err
	}

	// 4. OUTBOX: save the "order.placed" event in the SAME transaction.
	// If the commit succeeds, both the order and the event exist. If not, neither does.
	payload, err := json.Marshal(OrderPlacedEvent{
		OrderID:   orderID,
		ProductID: productID,
		Quantity:  qty,
		PlacedAt:  placedAt,
	})
	if err != nil {
		return 0, false, err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (event_type, payload) VALUES ('order.placed', $1)`, payload)
	if err != nil {
		return 0, false, err
	}

	// 5. Commit: order + stock change + event, all together
	if err := tx.Commit(ctx); err != nil {
		return 0, false, err
	}
	return orderID, true, nil
}

// findByKey looks up an order by its idempotency key.
func findByKey(ctx context.Context, pool *pgxpool.Pool, key string) (int64, bool, error) {
	var id int64
	err := pool.QueryRow(ctx,
		`SELECT id FROM orders WHERE idempotency_key = $1`, key).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}