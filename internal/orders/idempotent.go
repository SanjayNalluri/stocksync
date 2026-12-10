package orders

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PlaceIdempotent places an order at most ONCE per idempotency key.
// It returns the order ID and created=true for a new order,
// or the existing order ID and created=false if the key was already used.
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
	defer tx.Rollback(ctx) // undoes the stock change if we don't commit

	// 2. Reduce stock safely (same atomic update as Step 4)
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

	// 3. Save the order with its key.
	// If another request with the SAME key got here first, the UNIQUE rule
	// makes this insert do nothing, and we return that request's order instead.
	var orderID int64
	err = tx.QueryRow(ctx,
		`INSERT INTO orders (product_id, quantity, idempotency_key)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (idempotency_key) DO NOTHING
		 RETURNING id`, productID, qty, key).Scan(&orderID)

	if errors.Is(err, pgx.ErrNoRows) {
		// Duplicate: give back the stock (rollback) and return the first order
		tx.Rollback(ctx)
		id, _, err := findByKey(ctx, pool, key)
		return id, false, err
	}
	if err != nil {
		return 0, false, err
	}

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