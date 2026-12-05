package inventory

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests run the real SQL against Postgres. They are skipped unless
// INVENTORY_TEST_POSTGRES_DSN is set, e.g. with the compose stack up:
//
//	INVENTORY_TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:5432/orders go test ./internal/inventory/ -run Postgres
//
// They use their own sku rows (it-<strategy>-<time>) in the inventory table
// and delete them afterwards, so they do not disturb a seeded stack.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("INVENTORY_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("INVENTORY_TEST_POSTGRES_DSN not set")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 50
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// testSKU inserts a fresh inventory row and removes it when the test ends.
func testSKU(t *testing.T, pool *pgxpool.Pool, name string, stock int) string {
	t.Helper()
	sku := fmt.Sprintf("it-%s-%d", name, time.Now().UnixNano())
	if _, err := pool.Exec(context.Background(), `INSERT INTO inventory (sku_id, stock) VALUES ($1, $2)`, sku, stock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Exec(context.Background(), `DELETE FROM inventory WHERE sku_id = $1`, sku) })
	return sku
}

func readRow(t *testing.T, pool *pgxpool.Pool, sku string) (stock, version int) {
	t.Helper()
	if err := pool.QueryRow(context.Background(), `SELECT stock, version FROM inventory WHERE sku_id = $1`, sku).Scan(&stock, &version); err != nil {
		t.Fatal(err)
	}
	return stock, version
}

// rushDeduct runs n concurrent Deducts on one sku and counts the outcomes.
func rushDeduct(t *testing.T, db *PostgresStock, sku string, n int) (ok, soldOut, conflicts int) {
	t.Helper()
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		start = make(chan struct{})
	)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := db.Deduct(context.Background(), sku)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case errors.Is(err, ErrTooManyConflicts):
				conflicts++
			case err != nil:
				t.Errorf("Deduct: %v", err)
			case res == resultOK:
				ok++
			case res == resultSoldOut:
				soldOut++
			default:
				t.Errorf("Deduct = %q", res)
			}
		}()
	}
	close(start)
	wg.Wait()
	return ok, soldOut, conflicts
}

// With enough retries, both strategies sell exactly the stock, never more.
func TestPostgresStrategiesSellExactlyStock(t *testing.T) {
	pool := testPool(t)
	for _, strategy := range dbStrategies {
		t.Run(string(strategy), func(t *testing.T) {
			db, err := NewPostgresStock(pool, strategy, 1000)
			if err != nil {
				t.Fatal(err)
			}
			sku := testSKU(t, pool, string(strategy), 10)
			ok, soldOut, conflicts := rushDeduct(t, db, sku, 50)
			if ok != 10 || soldOut != 40 || conflicts != 0 {
				t.Errorf("ok=%d soldOut=%d conflicts=%d, want 10/40/0", ok, soldOut, conflicts)
			}
			if stock, version := readRow(t, pool, sku); stock != 0 || version != 10 {
				t.Errorf("stock=%d version=%d, want 0 and 10", stock, version)
			}
		})
	}
}

// With no retries, db-optimistic gives up on conflicts instead of overselling:
// whatever it did not sell is still in stock.
func TestPostgresOptimisticWithoutRetriesNeverOversells(t *testing.T) {
	pool := testPool(t)
	db, err := NewPostgresStock(pool, StrategyDBOptimistic, 0)
	if err != nil {
		t.Fatal(err)
	}
	sku := testSKU(t, pool, "opt0", 10)
	ok, soldOut, conflicts := rushDeduct(t, db, sku, 50)
	t.Logf("ok=%d soldOut=%d conflicts=%d", ok, soldOut, conflicts)
	if ok+soldOut+conflicts != 50 || ok > 10 {
		t.Errorf("ok=%d soldOut=%d conflicts=%d: want ok <= 10 and 50 in total", ok, soldOut, conflicts)
	}
	if stock, _ := readRow(t, pool, sku); stock != 10-ok {
		t.Errorf("stock = %d, want %d (10 - sold)", stock, 10-ok)
	}
}

func TestPostgresNotFoundAndRestore(t *testing.T) {
	pool := testPool(t)
	for _, strategy := range dbStrategies {
		t.Run(string(strategy), func(t *testing.T) {
			db, err := NewPostgresStock(pool, strategy, 10)
			if err != nil {
				t.Fatal(err)
			}
			if res, err := db.Deduct(context.Background(), "it-missing"); err != nil || res != resultSKUNotFound {
				t.Errorf("Deduct(missing) = %q, %v; want %q", res, err, resultSKUNotFound)
			}
			sku := testSKU(t, pool, "restore-"+string(strategy), 1)
			if res, err := db.Deduct(context.Background(), sku); err != nil || res != resultOK {
				t.Fatalf("Deduct = %q, %v", res, err)
			}
			if res, _ := db.Deduct(context.Background(), sku); res != resultSoldOut {
				t.Errorf("second Deduct = %q, want %q", res, resultSoldOut)
			}
			if err := db.Restore(context.Background(), sku); err != nil {
				t.Fatal(err)
			}
			if stock, _ := readRow(t, pool, sku); stock != 1 {
				t.Errorf("stock after restore = %d, want 1", stock)
			}
			if err := db.Restore(context.Background(), "it-missing"); err == nil {
				t.Error("Restore(missing) succeeded, want an error")
			}
		})
	}
}

// slowWrites makes every write to an it-slow-* row take 300 ms when it commits
// (a deferred trigger, so it runs during COMMIT for db-lock and during the
// self-committing UPDATE for db-optimistic). Removed when the test ends.
func slowWrites(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	for _, q := range []string{
		`CREATE OR REPLACE FUNCTION it_slow_write() RETURNS trigger LANGUAGE plpgsql AS
		   $$ BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $$`,
		`DROP TRIGGER IF EXISTS it_slow_write ON inventory`,
		`CREATE CONSTRAINT TRIGGER it_slow_write AFTER UPDATE ON inventory
		   DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		   WHEN (NEW.sku_id LIKE 'it-slow-%') EXECUTE FUNCTION it_slow_write()`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		pool.Exec(ctx, `DROP TRIGGER IF EXISTS it_slow_write ON inventory`)
		pool.Exec(ctx, `DROP FUNCTION IF EXISTS it_slow_write()`)
	})
}

// #26 item 1: the caller (the Order API timing out) cancels while the write
// is running. The write must finish and Deduct must report it.
//
// This checks the new behavior, it does not reproduce the old bug: before the
// fix, pgx's cancel request aborted the slow trigger here, so the write was
// undone and the error was right. The bug needs the cancel to arrive while
// Postgres is already writing the commit (which ignores it) or after, a window
// of milliseconds that a test cannot hit reliably.
func TestPostgresWriteSurvivesCallerCancel(t *testing.T) {
	pool := testPool(t)
	slowWrites(t, pool)
	for _, strategy := range dbStrategies {
		t.Run(string(strategy), func(t *testing.T) {
			db, err := NewPostgresStock(pool, strategy, 10)
			if err != nil {
				t.Fatal(err)
			}
			sku := testSKU(t, pool, "slow-"+string(strategy), 10)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			time.AfterFunc(100*time.Millisecond, cancel) // mid-write: it takes 300 ms

			res, err := db.Deduct(ctx, sku)
			// Read only after any write Postgres may still be running has had
			// time to finish (the trigger holds it for 300 ms): a dropped reply
			// shows up as a failure from Deduct and the stock still going down.
			time.Sleep(400 * time.Millisecond)
			stock, _ := readRow(t, pool, sku)
			if err != nil || res != resultOK {
				t.Errorf("Deduct = %q, %v; want %q (the write finished), stock now %d", res, err, resultOK, stock)
			}
			if stock != 9 {
				t.Errorf("stock = %d, want 9", stock)
			}
		})
	}
}

// The other half: waiting for the row lock must still stop when the caller
// gives up, so the request does not outlive the Order API's timeout.
func TestPostgresLockWaitIsCancelable(t *testing.T) {
	pool := testPool(t)
	db, err := NewPostgresStock(pool, StrategyDBLock, 0)
	if err != nil {
		t.Fatal(err)
	}
	sku := testSKU(t, pool, "lockwait", 10)

	// Another transaction holds the row lock.
	holder, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(context.Background(), `SELECT 1 FROM inventory WHERE sku_id = $1 FOR UPDATE`, sku); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	res, err := db.Deduct(ctx, sku)
	waited := time.Since(start)
	holder.Rollback(context.Background())

	if err == nil {
		t.Errorf("Deduct = %q, nil; want an error after the caller gave up", res)
	}
	if waited > time.Second {
		t.Errorf("Deduct waited %v after a 100 ms deadline, want it to stop promptly", waited)
	}
	if stock, _ := readRow(t, pool, sku); stock != 10 {
		t.Errorf("stock = %d, want 10 (nothing deducted)", stock)
	}
}
