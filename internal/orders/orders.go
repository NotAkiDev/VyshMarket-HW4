package orders

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/events"
	"vyshmarket/internal/outbox"
)

const Schema = `
    CREATE TABLE IF NOT EXISTS orders (
        id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        user_id varchar(64) NOT NULL,
        amount bigint NOT NULL CHECK (amount > 0),
        description varchar(500) NOT NULL,
        status text NOT NULL DEFAULT 'NEW' CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
        failure_reason text,
        created_at timestamptz NOT NULL DEFAULT now(),
        CHECK ((status = 'CANCELLED') = (failure_reason IS NOT NULL))
    );
    CREATE INDEX IF NOT EXISTS orders_by_user ON orders(user_id, created_at DESC, id DESC);
`

type Order struct {
	ID            string    `json:"id"`
	UserID        string    `json:"user_id"`
	Amount        int64     `json:"amount"`
	Description   string    `json:"description"`
	Status        string    `json:"status"`
	FailureReason *string   `json:"failure_reason,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

type Service struct {
	DB *pgxpool.Pool
}

const columns = "id::text, user_id, amount, description, status, failure_reason, created_at"

func scan(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.UserID, &o.Amount, &o.Description, &o.Status, &o.FailureReason, &o.CreatedAt)
	return o, err
}

func (s Service) Create(ctx context.Context, user string, amount int64, description string) (Order, error) {
	var order Order
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `
            INSERT INTO orders(user_id, amount, description)
            VALUES ($1, $2, $3) RETURNING `+columns, user, amount, description)
		var err error
		order, err = scan(row)
		if err != nil {
			return err
		}
		request := events.Request{OrderID: order.ID, UserID: user, Amount: amount}
		return outbox.Add(ctx, tx, events.PaymentRequested, order.ID, request)
	})
	return order, err
}

func (s Service) Get(ctx context.Context, user, id string) (Order, error) {
	return scan(s.DB.QueryRow(ctx, "SELECT "+columns+" FROM orders WHERE user_id = $1 AND id = $2", user, id))
}

func (s Service) List(ctx context.Context, user string, limit, offset int) ([]Order, error) {
	rows, err := s.DB.Query(ctx, `SELECT `+columns+`
        FROM orders WHERE user_id = $1
        ORDER BY created_at DESC, id DESC LIMIT $2 OFFSET $3`, user, limit, offset)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Order])
}

func (s Service) ApplyResult(ctx context.Context, data []byte) error {
	var result events.Result
	if err := json.Unmarshal(data, &result); err != nil || !result.Valid() {
		return events.ErrInvalid
	}
	status := "CANCELLED"
	if result.Paid {
		status = "FINISHED"
	}
	_, err := s.DB.Exec(ctx, `
        UPDATE orders SET status = $2, failure_reason = NULLIF($3, '')
        WHERE id = $1 AND status = 'NEW'`, result.OrderID, status, result.Reason)
	return err
}
