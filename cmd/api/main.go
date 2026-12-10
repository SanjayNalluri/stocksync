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
)

type orderRequest struct {
	ProductID int64 `json:"product_id" binding:"required"`
	Quantity  int   `json:"quantity" binding:"required,min=1"`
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

	// Place an order the WRONG way (to show overselling)
	r.POST("/orders/naive", func(c *gin.Context) {
		var req orderRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		id, err := orders.PlaceNaive(c.Request.Context(), pool, req.ProductID, req.Quantity)
		if errors.Is(err, orders.ErrOutOfStock) {
			c.JSON(http.StatusConflict, gin.H{"error": "out of stock"})
			return
		}
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusCreated, gin.H{"order_id": id})
	})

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