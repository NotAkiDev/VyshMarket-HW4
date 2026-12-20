package main

import (
	"context"

	"vyshmarket/internal/gateway"
	"vyshmarket/internal/server"
)

func main() {
	server.Main(func(ctx context.Context) error {
		handler, err := gateway.Handler(
			server.Env("ORDERS_URL", "http://localhost:8081"),
			server.Env("PAYMENTS_URL", "http://localhost:8082"),
			server.Env("SWAGGER_URL", "http://localhost:8083"),
		)
		if err != nil {
			return err
		}
		return server.Serve(ctx, handler)
	})
}
