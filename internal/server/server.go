package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/broker"
	"vyshmarket/internal/outbox"
)

func Env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func Main(run func(context.Context) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func Serve(ctx context.Context, handler http.Handler) error {
	mux := http.NewServeMux()
	mux.Handle("/", handler)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	srv := &http.Server{
		Addr:              Env("HTTP_ADDR", ":8080"),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	slog.Info("listening", "addr", srv.Addr)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdown)
	}
}

type Service struct {
	Handler    http.Handler
	Receive    broker.Handler
	ProcessOne func(context.Context) error
}

func Run(ctx context.Context, name, schema, subject string, build func(*pgxpool.Pool) Service) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := db.Exec(ctx, schema+outbox.Schema); err != nil {
		return err
	}
	bus, err := broker.Open(Env("NATS_URL", "nats://localhost:4222"), name)
	if err != nil {
		return err
	}
	defer bus.Close()

	svc := build(db)
	var workers sync.WaitGroup
	workers.Go(func() { bus.Listen(ctx, name, subject, svc.Receive) })
	workers.Go(func() {
		poll(ctx, "outbox", func(ctx context.Context) error {
			return outbox.SendOne(ctx, db, bus.Publish)
		})
	})
	if svc.ProcessOne != nil {
		workers.Go(func() { poll(ctx, "inbox", svc.ProcessOne) })
	}
	err = Serve(ctx, svc.Handler)
	cancel()
	workers.Wait()
	return err
}

func poll(ctx context.Context, name string, work func(context.Context) error) {
	for ctx.Err() == nil {
		task, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := work(task)
		cancel()
		if err == nil {
			continue
		}
		delay := 100 * time.Millisecond
		if !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil {
			slog.Warn("retry task", "worker", name, "error", err)
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
