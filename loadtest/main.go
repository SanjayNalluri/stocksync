package main

import (
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080/orders/naive", "order endpoint to hit")
	buyers := flag.Int("n", 200, "number of buyers at the same time")
	flag.Parse()

	body := []byte(`{"product_id":1,"quantity":1}`)
	client := &http.Client{Timeout: 10 * time.Second}

	var mu sync.Mutex
	counts := map[int]int{} // HTTP status -> how many
	failed := 0

	var wg sync.WaitGroup
	start := make(chan struct{}) // all buyers wait here, then go together

	for i := 0; i < *buyers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := client.Post(*url, "application/json", bytes.NewReader(body))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed++
				return
			}
			resp.Body.Close()
			counts[resp.StatusCode]++
		}()
	}

	t0 := time.Now()
	close(start) // GO! everyone buys at once
	wg.Wait()
	elapsed := time.Since(t0)

	fmt.Printf("Buyers:        %d\n", *buyers)
	fmt.Printf("Time taken:    %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("201 Created:   %d  (orders placed)\n", counts[201])
	fmt.Printf("409 Sold out:  %d\n", counts[409])
	fmt.Printf("500 Errors:    %d\n", counts[500])
	fmt.Printf("Network fails: %d\n", failed)
}