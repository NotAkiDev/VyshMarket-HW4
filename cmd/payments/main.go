package main

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/events"
	"vyshmarket/internal/payments"
	"vyshmarket/internal/server"
)

func main() {
	server.Main(func(ctx context.Context) error {
		return server.Run(ctx, "payments", payments.Schema, events.PaymentRequested, func(db *pgxpool.Pool) server.Service {
			s := payments.Service{DB: db}
			return server.Service{Handler: s.Handler(), Receive: s.Receive, ProcessOne: s.ProcessOne}
		})
	})
}
