package httpapi

import (
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

// RateLimit allows at most `limit` requests per second from each client IP.
// It uses a counter in Redis that resets every second.
func RateLimit(rdb *redis.Client, limit int) gin.HandlerFunc {
	return func(c *gin.Context) {
		now := time.Now().Unix()
		key := fmt.Sprintf("rl:%s:%d", c.ClientIP(), now)

		// INCR and EXPIRE in one round trip
		pipe := rdb.TxPipeline()
		incr := pipe.Incr(c.Request.Context(), key)
		pipe.Expire(c.Request.Context(), key, 2*time.Second)
		if _, err := pipe.Exec(c.Request.Context()); err != nil {
			// Redis is down: let the request through rather than block the sale
			log.Printf("[ratelimit] redis error, allowing request: %v", err)
			c.Next()
			return
		}

		count := incr.Val()
		c.Header("X-RateLimit-Limit", strconv.Itoa(limit))
		remaining := int64(limit) - count
		if remaining < 0 {
			remaining = 0
		}
		c.Header("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))

		if count > int64(limit) {
			c.Header("Retry-After", "1")
			c.AbortWithStatusJSON(http.StatusTooManyRequests,
				gin.H{"error": "too many requests, slow down"})
			return
		}
		c.Next()
	}
}