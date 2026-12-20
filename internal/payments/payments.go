package payments

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/events"
	"vyshmarket/internal/outbox"
)

const Schema = `
    CREATE TABLE IF NOT EXISTS accounts (
        user_id varchar(64) PRIMARY KEY,
        balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0)
    );
    CREATE TABLE IF NOT EXISTS inbox (
        order_id uuid PRIMARY KEY,
        user_id varchar(64) NOT NULL,
        amount bigint NOT NULL CHECK (amount > 0),
        received_at timestamptz NOT NULL DEFAULT now(),
        processed_at timestamptz,
        result text
    );
    CREATE INDEX IF NOT EXISTS inbox_pending ON inbox(received_at, order_id) WHERE processed_at IS NULL;
`

type Account struct {
	UserID  string `json:"user_id"`
	Balance int64  `json:"balance"`
}

type Service struct {
	DB *pgxpool.Pool
}

func (s Service) Create(ctx context.Context, user string) (Account, error) {
	var a Account
	err := s.DB.QueryRow(ctx, `
        INSERT INTO accounts(user_id) VALUES ($1) ON CONFLICT DO NOTHING
        RETURNING user_id, balance`, user).Scan(&a.UserID, &a.Balance)
	return a, err
}

func (s Service) Balance(ctx context.Context, user string) (Account, error) {
	var a Account
	err := s.DB.QueryRow(ctx, `SELECT user_id, balance FROM accounts WHERE user_id = $1`,
		user).Scan(&a.UserID, &a.Balance)
	return a, err
}

func (s Service) TopUp(ctx context.Context, user string, amount int64) (Account, error) {
	var a Account
	err := s.DB.QueryRow(ctx, `
        UPDATE accounts SET balance = balance + $2 WHERE user_id = $1 AND $2::bigint > 0
        RETURNING user_id, balance`, user, amount).Scan(&a.UserID, &a.Balance)
	return a, err
}

func (s Service) Receive(ctx context.Context, data []byte) error {
	var req events.Request
	if err := json.Unmarshal(data, &req); err != nil || !req.Valid() {
		return events.ErrInvalid
	}
	_, err := s.DB.Exec(ctx, `
        INSERT INTO inbox(order_id, user_id, amount) VALUES ($1, $2, $3)
        ON CONFLICT (order_id) DO NOTHING`, req.OrderID, req.UserID, req.Amount)
	return err
}

func (s Service) ProcessOne(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var req events.Request
		err := tx.QueryRow(ctx, `
            SELECT order_id::text, user_id, amount FROM inbox
            WHERE processed_at IS NULL ORDER BY received_at, order_id
            LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&req.OrderID, &req.UserID, &req.Amount)
		if err != nil {
			return err
		}

		reason, err := debit(ctx, tx, req)
		if err != nil {
			return err
		}
		result := events.Result{OrderID: req.OrderID, Paid: reason == "", Reason: reason}
		_, err = tx.Exec(ctx, `
            UPDATE inbox SET processed_at = now(), result = COALESCE(NULLIF($2, ''), 'PAID')
            WHERE order_id = $1`, req.OrderID, reason)
		if err != nil {
			return err
		}
		return outbox.Add(ctx, tx, events.PaymentCompleted, req.OrderID, result)
	})
}

func debit(ctx context.Context, tx pgx.Tx, req events.Request) (string, error) {
	var balance int64
	err := tx.QueryRow(ctx, `SELECT balance FROM accounts WHERE user_id = $1 FOR UPDATE`,
		req.UserID).Scan(&balance)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return events.NoAccount, nil
	case err != nil:
		return "", err
	case balance < req.Amount:
		return events.InsufficientFunds, nil
	}
	_, err = tx.Exec(ctx, `UPDATE accounts SET balance = balance - $2 WHERE user_id = $1`,
		req.UserID, req.Amount)
	return "", err
}
