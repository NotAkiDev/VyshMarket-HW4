package main

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/events"
	"vyshmarket/internal/orders"
	"vyshmarket/internal/server"
)

func main() {
	server.Main(func(ctx context.Context) error {
		return server.Run(ctx, "orders", orders.Schema, events.PaymentCompleted, func(db *pgxpool.Pool) server.Service {
			s := orders.Service{DB: db}
			return server.Service{Handler: s.Handler(), Receive: s.ApplyResult}
		})
	})
}
