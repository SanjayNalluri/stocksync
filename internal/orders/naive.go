package orders

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrOutOfStock = errors.New("out of stock")

// PlaceNaive places an order the WRONG way: read stock, check, then write.
// Under many requests at once, this oversells.
func PlaceNaive(ctx context.Context, pool *pgxpool.Pool, productID int64, qty int) (int64, error) {
	// 1. Read current stock
	var stock int
	err := pool.QueryRow(ctx,
		`SELECT stock FROM products WHERE id = $1`, productID).Scan(&stock)
	if err != nil {
		return 0, err
	}

	// 2. Check
	if stock < qty {
		return 0, ErrOutOfStock
	}

	// 3. Write the new stock (calculated in Go, not in the database)
	_, err = pool.Exec(ctx,
		`UPDATE products SET stock = $1 WHERE id = $2`, stock-qty, productID)
	if err != nil {
		return 0, err
	}

	// 4. Save the order
	var orderID int64
	err = pool.QueryRow(ctx,
		`INSERT INTO orders (product_id, quantity) VALUES ($1, $2) RETURNING id`,
		productID, qty).Scan(&orderID)
	return orderID, err
}