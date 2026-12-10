package main

import (
	"context"
	"crypto/subtle"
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
	"github.com/SanjayNalluri/stocksync/web"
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

// newRedisClient uses REDIS_URL if set (cloud, e.g. rediss://... on Upstash with TLS),
// otherwise REDIS_ADDR (local Docker, e.g. localhost:6379).
func newRedisClient() (*redis.Client, error) {
	if url := os.Getenv("REDIS_URL"); url != "" {
		opts, err := redis.ParseURL(url)
		if err != nil {
			return nil, err
		}
		return redis.NewClient(opts), nil
	}
	return redis.NewClient(&redis.Options{Addr: getEnv("REDIS_ADDR", "localhost:6379")}), nil
}

// adminOnly protects routes with the X-Admin-Token header.
// If ADMIN_TOKEN is empty (local development), the routes stay open.
func adminOnly(token string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if token == "" {
			c.Next()
			return
		}
		given := c.GetHeader("X-Admin-Token")
		if subtle.ConstantTimeCompare([]byte(given), []byte(token)) != 1 {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "admin token required"})
			return
		}
		c.Next()
	}
}

func main() {
	// ctx is cancelled on Ctrl+C (local) or SIGTERM (cloud), so everything shuts down cleanly
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// --- Settings (from environment variables, with local defaults) ---
	dbURL := getEnv("DATABASE_URL", "postgres://stocksync:stocksync@localhost:5432/stocksync")
	port := getEnv("PORT", "8080")
	adminToken := os.Getenv("ADMIN_TOKEN")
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
	rdb, err := newRedisClient()
	if err != nil {
		log.Fatalf("bad REDIS_URL: %v", err)
	}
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

	// Dashboard page (web/index.html, built into the binary)
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", web.Index)
	})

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

	// Public, read-only: product and stock for the dashboard
	r.GET("/api/stock", func(c *gin.Context) {
		var name string
		var price, stock, sold int
		err := pool.QueryRow(c.Request.Context(),
			`SELECT p.name, p.price_cents, p.stock,
			        (SELECT COALESCE(SUM(quantity), 0) FROM orders WHERE product_id = p.id)
			 FROM products p WHERE p.id = 1`).
			Scan(&name, &price, &stock, &sold)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"name":        name,
			"price_cents": price,
			"stock":       stock,
			"sold":        sold,
			"oversold":    sold + stock - 100,
		})
	})

	// Public, read-only: the 15 newest events from the Redis Stream
	r.GET("/api/events", func(c *gin.Context) {
		msgs, err := rdb.XRevRangeN(c.Request.Context(), eventStream, "+", "-", 15).Result()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		events := make([]gin.H, 0, len(msgs))
		for _, m := range msgs {
			events = append(events, gin.H{
				"stream_id":  m.ID,
				"event_type": m.Values["event_type"],
				"payload":    m.Values["payload"],
			})
		}
		c.JSON(http.StatusOK, events)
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

	// Everything below needs the admin token when ADMIN_TOKEN is set (in the cloud)
	admin := r.Group("/", adminOnly(adminToken))

	// Test routes: three ways to place an order (for the overselling experiment)
	admin.POST("/orders/naive", orderHandler(pool, orders.PlaceNaive))   // WRONG: oversells
	admin.POST("/orders/atomic", orderHandler(pool, orders.PlaceAtomic)) // correct: one SQL statement
	admin.POST("/orders/locked", orderHandler(pool, orders.PlaceLocked)) // correct: row lock

	// Reset: stock back to 100, delete all orders, events and the stream
	admin.POST("/admin/reset", func(c *gin.Context) {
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
	admin.GET("/admin/stats", func(c *gin.Context) {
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
	admin.GET("/admin/outbox", func(c *gin.Context) {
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

	// Run the server, and shut it down gracefully on Ctrl+C / SIGTERM
	srv := &http.Server{Addr: ":" + port, Handler: r}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()
	log.Printf("StockSync listening on :%s (rate limit %d req/s per IP, admin protected: %v)",
		port, rateLimit, adminToken != "")

	<-ctx.Done() // wait for shutdown signal
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shutdownCtx) // finish in-flight requests before exiting
}