package broker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"vyshmarket/internal/events"
)

const streamName = "MARKET"

type Bus struct {
	conn *nats.Conn
	js   jetstream.JetStream
}

type Handler func(context.Context, []byte) error

func Open(url, name string) (*Bus, error) {
	nc, err := nats.Connect(url, nats.Name(name), nats.Timeout(3*time.Second),
		nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second),
		nats.ReconnectBufSize(0))
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	return &Bus{conn: nc, js: js}, nil
}

func (b *Bus) Close() { b.conn.Close() }

func (b *Bus) Publish(ctx context.Context, subject, id string, data []byte) error {
	_, err := b.js.Publish(ctx, subject, data, jetstream.WithMsgID(id), jetstream.WithExpectStream(streamName))
	return err
}

func (b *Bus) Listen(ctx context.Context, name, subject string, handle Handler) {
	for ctx.Err() == nil {
		sub, err := b.subscribe(ctx, name, subject, handle)
		if err == nil {
			select {
			case <-ctx.Done():
				sub.Stop()
				<-sub.Closed()
				return
			case <-sub.Closed():
				err = errors.New("consumer stopped")
			}
		}
		if ctx.Err() == nil {
			slog.Warn("retry subscription", "error", err, "subject", subject)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (b *Bus) subscribe(ctx context.Context, name, subject string, handle Handler) (jetstream.ConsumeContext, error) {
	setup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stream, err := b.js.CreateOrUpdateStream(setup, jetstream.StreamConfig{
		Name:       streamName,
		Subjects:   []string{events.PaymentRequested, events.PaymentCompleted},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.WorkQueuePolicy,
		Discard:    jetstream.DiscardNew,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		return nil, err
	}
	consumer, err := stream.CreateOrUpdateConsumer(setup, jetstream.ConsumerConfig{
		Durable:       name,
		FilterSubject: subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxDeliver:    -1,
	})
	if err != nil {
		return nil, err
	}
	return consumer.Consume(func(msg jetstream.Msg) {
		process(ctx, msg, handle)
	}, jetstream.PullMaxMessages(16))
}

func process(ctx context.Context, msg jetstream.Msg, handle Handler) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := handle(ctx, msg.Data())
	switch {
	case errors.Is(err, events.ErrInvalid):
		slog.Error("invalid message", "subject", msg.Subject())
		err = msg.Term()
	case err != nil:
		slog.Warn("retry message", "error", err, "subject", msg.Subject())
		err = msg.NakWithDelay(time.Second)
	default:
		err = msg.DoubleAck(ctx)
	}
	if err != nil {
		slog.Warn("message acknowledgement", "error", err)
	}
}
