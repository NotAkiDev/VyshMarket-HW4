package outbox

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const Schema = `
    CREATE TABLE IF NOT EXISTS outbox (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        order_id uuid NOT NULL UNIQUE,
        subject text NOT NULL,
        payload jsonb NOT NULL
    );
`

type Publish func(ctx context.Context, subject, id string, data []byte) error

func Add(ctx context.Context, tx pgx.Tx, subject, orderID string, event any) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox(order_id, subject, payload) VALUES ($1, $2, $3)`,
		orderID, subject, data)
	return err
}

func SendOne(ctx context.Context, db *pgxpool.Pool, publish Publish) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		var id int64
		var subject, orderID string
		var data []byte
		err := tx.QueryRow(ctx, `
            SELECT id, subject, order_id::text, payload FROM outbox
            ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id, &subject, &orderID, &data)
		if err != nil {
			return err
		}
		if err := publish(ctx, subject, subject+":"+orderID, data); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "DELETE FROM outbox WHERE id = $1", id)
		return err
	})
}
