package main

import "github.com/gin-gonic/gin"

func main() {
    r := gin.Default()            // create a Gin router with default logging

    r.GET("/health", func(c *gin.Context) {
        c.JSON(200, gin.H{"status": "ok"})   // HTTP code + JSON body
    })

    r.Run(":8080")        // listen on port 8080
}