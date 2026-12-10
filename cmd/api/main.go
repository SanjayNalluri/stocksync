package main

import (
	"context"
	"log"
	"net/http"
	"os"

	"github.com/SanjayNalluri/stocksync/internal/db"
	"github.com/gin-gonic/gin"
)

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

	r.GET("/health", func(c *gin.Context) {
		if err := pool.Ping(c.Request.Context()); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "db down"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok", "db": "up"})
	})

	r.Run(":8080")
}