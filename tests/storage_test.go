package tests

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/events"
	"vyshmarket/internal/orders"
	"vyshmarket/internal/outbox"
	"vyshmarket/internal/payments"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func database(t *testing.T, schema string) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL or run docker compose run --rm tests")
	}
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig(url)
	check(t, err)
	name := pgx.Identifier{"test_" + rand.Text()}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(db.Close)
	_, err = db.Exec(ctx, "CREATE SCHEMA "+name)
	check(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE")
		if err != nil {
			t.Error(err)
		}
	})
	_, err = db.Exec(ctx, schema+outbox.Schema)
	check(t, err)
	return db
}

func TestOrderAndOutbox(t *testing.T) {
	ctx := t.Context()
	db := database(t, orders.Schema)
	s := orders.Service{DB: db}
	_, err := db.Exec(ctx, "ALTER TABLE outbox ADD CONSTRAINT fail_write CHECK (false)")
	check(t, err)
	if _, err := s.Create(ctx, "u", 100, "test"); err == nil {
		t.Fatal("expected outbox insert failure")
	}
	list, err := s.List(ctx, "u", 50, 0)
	check(t, err)
	if len(list) != 0 {
		t.Fatal("order survived rollback")
	}
	_, err = db.Exec(ctx, "ALTER TABLE outbox DROP CONSTRAINT fail_write")
	check(t, err)
	order, err := s.Create(ctx, "u", 100, "test")
	check(t, err)
	offline := errors.New("broker offline")
	var firstID string
	err = outbox.SendOne(ctx, db, func(_ context.Context, subject, id string, data []byte) error {
		firstID = id
		return offline
	})
	if !errors.Is(err, offline) {
		t.Fatalf("expected publish failure, got %v", err)
	}
	check(t, outbox.SendOne(ctx, db, func(_ context.Context, subject, id string, data []byte) error {
		var req events.Request
		if err := json.Unmarshal(data, &req); err != nil {
			return err
		}
		if subject != events.PaymentRequested || id != firstID || id == "" || req.OrderID != order.ID || req.Amount != 100 || req.UserID != "u" {
			return fmt.Errorf("unexpected retry %s %s %s", subject, id, data)
		}
		return nil
	}))
	if err := outbox.SendOne(ctx, db, nil); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unexpected outbox state: %v", err)
	}
	paid, _ := json.Marshal(events.Result{OrderID: order.ID, Paid: true})
	failed, _ := json.Marshal(events.Result{OrderID: order.ID, Reason: events.InsufficientFunds})
	for _, data := range [][]byte{paid, paid, failed} {
		check(t, s.ApplyResult(ctx, data))
	}
	got, err := s.Get(ctx, "u", order.ID)
	check(t, err)
	if got.Status != "FINISHED" || got.FailureReason != nil {
		t.Fatalf("terminal status changed: %+v", got)
	}
}

func TestPaymentRollbackAndDuplicate(t *testing.T) {
	ctx := t.Context()
	db := database(t, payments.Schema)
	s := payments.Service{DB: db}
	_, err := s.Create(ctx, "u")
	check(t, err)
	_, err = s.TopUp(ctx, "u", 1000)
	check(t, err)
	req := events.Request{OrderID: "172c498f-587e-4260-b3f9-0177bd4c8dd0", UserID: "u", Amount: 300}
	data, err := json.Marshal(req)
	check(t, err)
	check(t, s.Receive(ctx, data))
	_, err = db.Exec(ctx, "ALTER TABLE outbox ADD CONSTRAINT fail_write CHECK (false)")
	check(t, err)
	if err := s.ProcessOne(ctx); err == nil {
		t.Fatal("expected outbox insert failure")
	}
	account, err := s.Balance(ctx, "u")
	check(t, err)
	if account.Balance != 1000 {
		t.Fatalf("debit survived rollback: %d", account.Balance)
	}
	_, err = db.Exec(ctx, "ALTER TABLE outbox DROP CONSTRAINT fail_write")
	check(t, err)
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() {
			if err := s.Receive(ctx, data); err != nil {
				t.Error(err)
			}
			if err := s.ProcessOne(ctx); err != nil && !errors.Is(err, pgx.ErrNoRows) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	check(t, s.Receive(ctx, data))
	if err := s.ProcessOne(ctx); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("duplicate task: %v", err)
	}
	account, err = s.Balance(ctx, "u")
	check(t, err)
	if account.Balance != 700 {
		t.Fatalf("balance = %d, want 700", account.Balance)
	}
	var n int
	check(t, db.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE payload->>'paid' = 'true'").Scan(&n))
	if n != 1 {
		t.Fatalf("expected one success event, got %d", n)
	}
}

func TestConcurrentBalance(t *testing.T) {
	ctx := t.Context()
	db := database(t, payments.Schema)
	s := payments.Service{DB: db}
	_, err := s.Create(ctx, "u")
	check(t, err)
	_, err = s.TopUp(ctx, "u", 1000)
	check(t, err)
	_, err = db.Exec(ctx, `
        INSERT INTO accounts(user_id, balance) VALUES ('limited', 50);
        INSERT INTO inbox(order_id, user_id, amount)
        SELECT gen_random_uuid(), 'u', 10 FROM generate_series(1, 80);
        INSERT INTO inbox(order_id, user_id, amount)
        SELECT gen_random_uuid(), 'limited', 10 FROM generate_series(1, 20);`)
	check(t, err)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				err := s.ProcessOne(ctx)
				if errors.Is(err, pgx.ErrNoRows) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
		wg.Go(func() {
			for range 10 {
				if _, err := s.TopUp(ctx, "u", 5); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	account, err := s.Balance(ctx, "u")
	check(t, err)
	if account.Balance != 600 {
		t.Fatalf("balance = %d, want 600", account.Balance)
	}
	limited, err := s.Balance(ctx, "limited")
	check(t, err)
	var paid, declined int
	check(t, db.QueryRow(ctx, `
        SELECT count(*) FILTER (WHERE result = 'PAID'),
               count(*) FILTER (WHERE result = 'INSUFFICIENT_FUNDS')
        FROM inbox WHERE user_id = 'limited'`).Scan(&paid, &declined))
	if limited.Balance != 0 || paid != 5 || declined != 15 {
		t.Fatalf("balance=%d paid=%d declined=%d, want 0/5/15", limited.Balance, paid, declined)
	}
}
