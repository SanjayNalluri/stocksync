package orders

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PlaceAtomic checks and reduces stock in ONE SQL statement.
// The database does both at once, so two buyers can never take the same unit.
func PlaceAtomic(ctx context.Context, pool *pgxpool.Pool, productID int64, qty int) (int64, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) // undo everything if we return early

	var newStock int
	err = tx.QueryRow(ctx,
		`UPDATE products
		    SET stock = stock - $1
		  WHERE id = $2 AND stock >= $1
		  RETURNING stock`, qty, productID).Scan(&newStock)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrOutOfStock // no row updated = not enough stock
	}
	if err != nil {
		return 0, err
	}

	var orderID int64
	err = tx.QueryRow(ctx,
		`INSERT INTO orders (product_id, quantity) VALUES ($1, $2) RETURNING id`,
		productID, qty).Scan(&orderID)
	if err != nil {
		return 0, err
	}

	return orderID, tx.Commit(ctx)
}

// PlaceLocked locks the product row first, so buyers queue up one at a time.
func PlaceLocked(ctx context.Context, pool *pgxpool.Pool, productID int64, qty int) (int64, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	// 1. Read stock AND lock the row until this transaction ends
	var stock int
	err = tx.QueryRow(ctx,
		`SELECT stock FROM products WHERE id = $1 FOR UPDATE`, productID).Scan(&stock)
	if err != nil {
		return 0, err
	}

	// 2. Check
	if stock < qty {
		return 0, ErrOutOfStock
	}

	// 3. Write (safe now: nobody else can touch this row until we commit)
	_, err = tx.Exec(ctx,
		`UPDATE products SET stock = stock - $1 WHERE id = $2`, qty, productID)
	if err != nil {
		return 0, err
	}

	// 4. Save the order
	var orderID int64
	err = tx.QueryRow(ctx,
		`INSERT INTO orders (product_id, quantity) VALUES ($1, $2) RETURNING id`,
		productID, qty).Scan(&orderID)
	if err != nil {
		return 0, err
	}

	return orderID, tx.Commit(ctx)
}