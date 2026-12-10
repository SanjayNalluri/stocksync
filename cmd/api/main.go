package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/SanjayNalluri/stocksync/internal/db"
	"github.com/SanjayNalluri/stocksync/internal/httpapi"
	"github.com/SanjayNalluri/stocksync/internal/orders"
	"github.com/SanjayNalluri/stocksync/internal/outbox"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const eventStream = "orders.events"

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

// getEnv reads an environment variable, or returns a default.
func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	// ctx is cancelled when you press Ctrl+C, so everything shuts down cleanly
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// --- Settings (from environment variables, with local defaults) ---
	dbURL := getEnv("DATABASE_URL", "postgres://stocksync:stocksync@localhost:5432/stocksync")
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")
	rateLimit, err := strconv.Atoi(getEnv("RATE_LIMIT", "20")) // requests per second per IP
	if err != nil {
		log.Fatalf("RATE_LIMIT must be a number: %v", err)
	}

	// --- Postgres ---
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Fatalf("cannot connect to database: %v", err)
	}
	defer pool.Close()

	// --- Redis ---
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("cannot connect to redis: %v", err)
	}
	defer rdb.Close()

	// --- Outbox relay: sends events to the Redis Stream in the background ---
	relay := &outbox.Relay{
		Pool:      pool,
		Publisher: outbox.RedisPublisher{Client: rdb, Stream: eventStream},
		Interval:  500 * time.Millisecond,
		BatchSize: 100,
	}
	go relay.Run(ctx)

	r := gin.Default()

	// Health check: database AND redis
	r.GET("/health", func(c *gin.Context) {
		dbOK := pool.Ping(c.Request.Context()) == nil
		redisOK := rdb.Ping(c.Request.Context()).Err() == nil
		status := http.StatusOK
		if !dbOK || !redisOK {
			status = http.StatusServiceUnavailable
		}
		c.JSON(status, gin.H{"db": dbOK, "redis": redisOK})
	})

	// The REAL order endpoint: rate limit + safe stock + Idempotency-Key + outbox event
	r.POST("/orders", httpapi.RateLimit(rdb, rateLimit), func(c *gin.Context) {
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

	// Reset: stock back to 100, delete all orders, events and the stream
	r.POST("/admin/reset", func(c *gin.Context) {
		_, err := pool.Exec(c.Request.Context(),
			`TRUNCATE orders, outbox RESTART IDENTITY; UPDATE products SET stock = 100 WHERE id = 1;`)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		rdb.Del(c.Request.Context(), eventStream)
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

	// Outbox stats: events in Postgres vs events that reached the Redis Stream
	r.GET("/admin/outbox", func(c *gin.Context) {
		var total, pending int
		err := pool.QueryRow(c.Request.Context(),
			`SELECT COUNT(*), COUNT(*) FILTER (WHERE published_at IS NULL) FROM outbox`).
			Scan(&total, &pending)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		streamLen, _ := rdb.XLen(c.Request.Context(), eventStream).Result()
		c.JSON(http.StatusOK, gin.H{
			"events_total":     total,
			"events_published": total - pending,
			"events_pending":   pending,
			"stream_length":    streamLen,
		})
	})

	// Run the server, and shut it down gracefully on Ctrl+C
	srv := &http.Server{Addr: ":8080", Handler: r}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()
	log.Printf("StockSync listening on :8080 (rate limit %d req/s per IP)", rateLimit)

	<-ctx.Done() // wait for Ctrl+C
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shutdownCtx) // finish in-flight requests before exiting
}