package schedule

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

func testStorage(t *testing.T) PGStorage {
	t.Helper()
	dsn := os.Getenv("SLOTTER_TEST_DSN")
	if dsn == "" {
		t.Skip("SLOTTER_TEST_DSN не задан, тесты с базой пропущены")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := pgx.Identifier{"slotter_test_" + rand.Text()}.Sanitize()
	config.RuntimeParams["search_path"] = name
	db := stdlib.OpenDB(*config)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := db.ExecContext(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	return PGStorage{DB: db}
}

func TestPGFillRollback(t *testing.T) {
	store := testStorage(t)
	s := New(store)
	mustAdd(t, s, "09:00")
	mustBook(t, s, "09:00", "Анна")
	if _, err := store.DB.ExecContext(t.Context(),
		`ALTER TABLE slots ADD CONSTRAINT reject_middle CHECK (at <> TIME '10:30')`); err != nil {
		t.Fatal(err)
	}

	n, err := store.Fill(t.Context(), []string{"10:00", "10:30", "11:00"})
	var pgErr *pgconn.PgError
	if n != 0 || !errors.As(err, &pgErr) || pgErr.ConstraintName != "reject_middle" {
		t.Fatalf("Fill = %d, %v, ждали 0 и ошибку ограничения reject_middle", n, err)
	}
	assertSlots(t, s, Slot{Time: "09:00", Client: "Анна"})
}

func TestPGListTimeoutWhileLocked(t *testing.T) {
	store := testStorage(t)
	hold, release := context.WithTimeout(t.Context(), 5*time.Second)
	defer release()
	tx, err := store.DB.BeginTx(hold, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := tx.ExecContext(hold, `LOCK TABLE slots IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(hold, 250*time.Millisecond)
	defer cancel()
	if _, err := store.List(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("List под блокировкой: %v, ждали истечения таймаута", err)
	}
}

func TestPGBookOnce(t *testing.T) {
	store := testStorage(t)
	s := New(store)

	for round := 0; round < 20; round++ {
		slot := fmt.Sprintf("10:%02d", round)
		mustAdd(t, s, slot)

		var wg sync.WaitGroup
		var mu sync.Mutex
		booked, taken := 0, 0
		for i := 0; i < 20; i++ {
			wg.Go(func() {
				err := store.Book(t.Context(), slot, fmt.Sprintf("клиент%d", i))
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					booked++
				case errors.Is(err, ErrTaken):
					taken++
				default:
					t.Errorf("Book: %v", err)
				}
			})
		}
		wg.Wait()
		if booked != 1 || taken != 19 {
			t.Fatalf("раунд %d: записались %d, отказ %d, ждали 1 и 19", round, booked, taken)
		}
	}
}

func TestPGMoveTowardEachOther(t *testing.T) {
	store := testStorage(t)
	s := New(store)
	mustAdd(t, s, "10:00", "11:00")
	mustBook(t, s, "10:00", "Анна")
	mustBook(t, s, "11:00", "Борис")

	for round := 0; round < 20; round++ {
		var wg sync.WaitGroup
		for _, m := range [][2]string{{"10:00", "11:00"}, {"11:00", "10:00"}} {
			wg.Go(func() {
				_, err := store.Move(t.Context(), m[0], m[1])
				if !errors.Is(err, ErrTaken) {
					t.Errorf("Move %s → %s: %v", m[0], m[1], err)
				}
			})
		}
		wg.Wait()
		if t.Failed() {
			return
		}
	}
	assertSlots(t, s, Slot{Time: "10:00", Client: "Анна"}, Slot{Time: "11:00", Client: "Борис"})
}
