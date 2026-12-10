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
	buyers := flag.Int("n", 200, "number of requests at the same time")
	key := flag.String("key", "", "idempotency mode: 'same' = all requests share one key, 'unique' = one key each, empty = no key")
	flag.Parse()

	body := []byte(`{"product_id":1,"quantity":1}`)
	client := &http.Client{Timeout: 10 * time.Second}

	var mu sync.Mutex
	counts := map[int]int{} // HTTP status -> how many
	failed := 0

	var wg sync.WaitGroup
	start := make(chan struct{}) // all requests wait here, then go together

	for i := 0; i < *buyers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, *url, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			switch *key {
			case "same":
				req.Header.Set("Idempotency-Key", "retry-storm-1")
			case "unique":
				req.Header.Set("Idempotency-Key", fmt.Sprintf("buyer-%d-%d", time.Now().UnixNano(), i))
			}

			<-start
			resp, err := client.Do(req)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed++
				return
			}
			resp.Body.Close()
			counts[resp.StatusCode]++
		}(i)
	}

	t0 := time.Now()
	close(start) // GO! everyone at once
	wg.Wait()
	elapsed := time.Since(t0)

	fmt.Printf("Requests:      %d\n", *buyers)
	fmt.Printf("Time taken:    %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("201 Created:   %d  (new orders)\n", counts[201])
	fmt.Printf("200 Replayed:  %d  (same key, no new order)\n", counts[200])
	fmt.Printf("409 Sold out:  %d\n", counts[409])
	fmt.Printf("400/500:       %d / %d\n", counts[400], counts[500])
	fmt.Printf("Network fails: %d\n", failed)
}