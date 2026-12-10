package orders

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// testPool connects to the test database, or skips the test if it isn't running.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = "postgres://stocksync:stocksync@localhost:5432/stocksync"
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Skipf("no database: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("database not reachable (run docker compose up -d): %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// resetDB clears orders and events and sets product 1's stock.
func resetDB(t *testing.T, pool *pgxpool.Pool, stock int) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE orders, outbox RESTART IDENTITY`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE products SET stock = $1 WHERE id = 1`, stock); err != nil {
		t.Fatalf("set stock: %v", err)
	}
}

func stockOf(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var s int
	if err := pool.QueryRow(context.Background(), `SELECT stock FROM products WHERE id = 1`).Scan(&s); err != nil {
		t.Fatalf("read stock: %v", err)
	}
	return s
}

func countRows(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM `+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

// runConcurrently fires `buyers` calls to place() at the same moment.
// It returns how many succeeded and how many were told "out of stock".
func runConcurrently(t *testing.T, buyers int, place func() error) (ok, soldOut int64) {
	t.Helper()
	var wg sync.WaitGroup
	start := make(chan struct{})
	var unexpected atomic.Value
	for i := 0; i < buyers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := place()
			switch {
			case err == nil:
				atomic.AddInt64(&ok, 1)
			case errors.Is(err, ErrOutOfStock):
				atomic.AddInt64(&soldOut, 1)
			default:
				unexpected.Store(err)
			}
		}()
	}
	close(start) // everyone at once
	wg.Wait()
	if err := unexpected.Load(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return ok, soldOut
}

// The two safe methods must sell EXACTLY the stock, never more.
func TestNoOverselling(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	methods := map[string]func(context.Context, *pgxpool.Pool, int64, int) (int64, error){
		"atomic": PlaceAtomic,
		"locked": PlaceLocked,
	}
	for name, place := range methods {
		t.Run(name, func(t *testing.T) {
			const stock, buyers = 50, 200
			resetDB(t, pool, stock)

			ok, soldOut := runConcurrently(t, buyers, func() error {
				_, err := place(ctx, pool, 1, 1)
				return err
			})

			if ok != stock {
				t.Errorf("orders placed = %d, want exactly %d", ok, stock)
			}
			if soldOut != buyers-stock {
				t.Errorf("sold out = %d, want %d", soldOut, buyers-stock)
			}
			if got := stockOf(t, pool); got != 0 {
				t.Errorf("stock left = %d, want 0", got)
			}
			if got := countRows(t, pool, "orders"); got != stock {
				t.Errorf("order rows = %d, want %d", got, stock)
			}
		})
	}
}

// 100 retries with the SAME key must create exactly ONE order and ONE event.
func TestIdempotentSameKey(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	resetDB(t, pool, 100)

	var created int64
	ids := sync.Map{}
	ok, _ := runConcurrently(t, 100, func() error {
		id, isNew, err := PlaceIdempotent(ctx, pool, "same-key-123", 1, 1)
		if err == nil {
			ids.Store(id, true)
			if isNew {
				atomic.AddInt64(&created, 1)
			}
		}
		return err
	})

	if ok != 100 {
		t.Fatalf("successful calls = %d, want 100", ok)
	}
	if created != 1 {
		t.Errorf("new orders = %d, want exactly 1", created)
	}
	distinct := 0
	ids.Range(func(_, _ any) bool { distinct++; return true })
	if distinct != 1 {
		t.Errorf("different order IDs returned = %d, want 1", distinct)
	}
	if got := stockOf(t, pool); got != 99 {
		t.Errorf("stock = %d, want 99 (only one phone taken)", got)
	}
	if got := countRows(t, pool, "outbox"); got != 1 {
		t.Errorf("outbox events = %d, want exactly 1", got)
	}
}

// Different keys behave like different buyers: sell exactly the stock, one event each.
func TestIdempotentUniqueKeys(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	const stock, buyers = 30, 100
	resetDB(t, pool, stock)

	var n int64
	ok, soldOut := runConcurrently(t, buyers, func() error {
		key := fmt.Sprintf("buyer-%d", atomic.AddInt64(&n, 1))
		_, _, err := PlaceIdempotent(ctx, pool, key, 1, 1)
		return err
	})

	if ok != stock || soldOut != buyers-stock {
		t.Errorf("ok=%d soldOut=%d, want %d and %d", ok, soldOut, stock, buyers-stock)
	}
	if got := countRows(t, pool, "outbox"); got != stock {
		t.Errorf("outbox events = %d, want %d (one per order)", got, stock)
	}
}