package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"

	"github.com/SanjayNalluri/stocksync/internal/db"
	"github.com/SanjayNalluri/stocksync/internal/orders"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
)

type orderRequest struct {
	ProductID int64 `json:"product_id" binding:"required"`
	Quantity  int   `json:"quantity" binding:"required,min=1"`
}

// placeFunc is any function that places an order (naive, atomic or locked).
type placeFunc func(ctx context.Context, pool *pgxpool.Pool, productID int64, qty int) (int64, error)

// orderHandler turns a placeFunc into an HTTP handler, so the 3 test routes share the same code.
func orderHandler(pool *pgxpool.Pool, place placeFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req orderRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		id, err := place(c.Request.Context(), pool, req.ProductID, req.Quantity)
		if errors.Is(err, orders.ErrOutOfStock) {
			c.JSON(http.StatusConflict, gin.H{"error": "out of stock"})
			return
		}
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusCreated, gin.H{"order_id": id})
	}
}

func main() {
	ctx := context.Background()

	// Read the database address, or use the local Docker one
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://stocksync:stocksync@localhost:5432/stocksync"
	}

	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Fatalf("cannot connect to database: %v", err)
	}
	defer pool.Close()

	r := gin.Default()

	// Health check
	r.GET("/health", func(c *gin.Context) {
		if err := pool.Ping(c.Request.Context()); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "db down"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok", "db": "up"})
	})

	// The REAL order endpoint: safe stock + Idempotency-Key (no double orders)
	r.POST("/orders", func(c *gin.Context) {
		key := c.GetHeader("Idempotency-Key")
		if key == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Idempotency-Key header is required"})
			return
		}
		var req orderRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		id, created, err := orders.PlaceIdempotent(c.Request.Context(), pool, key, req.ProductID, req.Quantity)
		if errors.Is(err, orders.ErrOutOfStock) {
			c.JSON(http.StatusConflict, gin.H{"error": "out of stock"})
			return
		}
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if created {
			c.JSON(http.StatusCreated, gin.H{"order_id": id, "replayed": false})
			return
		}
		c.JSON(http.StatusOK, gin.H{"order_id": id, "replayed": true}) // same key seen before
	})

	// Test routes: three ways to place an order (for the overselling experiment)
	r.POST("/orders/naive", orderHandler(pool, orders.PlaceNaive))   // WRONG: oversells
	r.POST("/orders/atomic", orderHandler(pool, orders.PlaceAtomic)) // correct: one SQL statement
	r.POST("/orders/locked", orderHandler(pool, orders.PlaceLocked)) // correct: row lock

	// Reset: stock back to 100, delete all orders
	r.POST("/admin/reset", func(c *gin.Context) {
		_, err := pool.Exec(c.Request.Context(),
			`TRUNCATE orders RESTART IDENTITY; UPDATE products SET stock = 100 WHERE id = 1;`)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "reset", "stock": 100})
	})

	// Stats: stock left vs units sold
	r.GET("/admin/stats", func(c *gin.Context) {
		var stock, sold int
		err := pool.QueryRow(c.Request.Context(),
			`SELECT (SELECT stock FROM products WHERE id = 1),
			        (SELECT COALESCE(SUM(quantity), 0) FROM orders WHERE product_id = 1)`).
			Scan(&stock, &sold)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"stock_left":  stock,
			"units_sold":  sold,
			"oversold_by": sold + stock - 100,
		})
	})

	r.Run(":8080")
}