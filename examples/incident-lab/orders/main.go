// Command orders is the service the incident lab breaks. It runs as two
// services from one binary:
//
//	orders api       HTTP: POST /orders writes the order to PostgreSQL and
//	                 publishes it to Kafka; POST /_lab/scenario/<name> breaks things.
//	orders billing   consumes the orders topic, charges each order into the
//	                 charges table, and sends the ones it cannot read to orders.dlq.
//
// Both write what happens to an order to the order_events collection in MongoDB.
//
// Spans go to Tempo, logs to Loki with the trace id, and the trace context
// travels from the api to billing in Kafka headers.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const (
	topicOrders = "orders"
	topicDLQ    = "orders.dlq"
	group       = "billing"
)

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "api" && os.Args[1] != "billing") {
		fmt.Fprintln(os.Stderr, "usage: orders api|billing")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1]); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "orders:", err)
		os.Exit(1)
	}
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func run(ctx context.Context, role string) error {
	service := map[string]string{"api": "orders-api", "billing": "billing"}[role]
	tp, err := tracing(ctx, service, env("OTLP_ENDPOINT", "http://tempo:4318"))
	if err != nil {
		return err
	}
	defer func() { _ = tp.Shutdown(context.WithoutCancel(ctx)) }()
	log, push := newLogger(service, env("LOKI_URL", "http://loki:3100"))
	defer push.flush()

	cfg, err := pgxpool.ParseConfig(env("DATABASE_URL", "postgres://orders:orders@postgres:5432/orders"))
	if err != nil {
		return err
	}
	cfg.MaxConns = 20
	cfg.ConnConfig.RuntimeParams["application_name"] = service
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()

	mc, err := mongo.Connect(options.Client().ApplyURI(env("MONGO_URL", "mongodb://orders:orders@mongo:27017/shop")).SetAppName(service))
	if err != nil {
		return err
	}
	defer func() { _ = mc.Disconnect(context.WithoutCancel(ctx)) }()
	events := mc.Database("shop").Collection("order_events")

	tracer := kotel.NewTracer(kotel.TracerProvider(tp), kotel.TracerPropagator(propagation.TraceContext{}), kotel.ConsumerGroup(group))
	opts := []kgo.Opt{
		kgo.SeedBrokers(env("KAFKA_BROKERS", "kafka:9092")),
		kgo.ClientID(service),
		kgo.WithHooks(kotel.NewKotel(kotel.WithTracer(tracer)).Hooks()...),
	}
	if role == "billing" {
		// Offsets are committed for records billing has handled, not for every
		// record fetched: a restart redelivers what was not charged yet.
		opts = append(opts, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topicOrders), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.AutoCommitMarks())
	}
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer kc.Close()
	if err := topics(ctx, kc); err != nil {
		return err
	}

	tr := otel.Tracer(service)
	if role == "api" {
		return (&api{db: db, events: events, kafka: kc, log: log, tr: tr}).serve(ctx, env("LISTEN", ":8081"))
	}
	return (&billing{db: db, events: events, kafka: kc, log: log, tr: tr, kotel: tracer}).consume(ctx)
}

// topics creates the topics, waiting for the broker to be up.
func topics(ctx context.Context, kc *kgo.Client) error {
	adm := kadm.NewClient(kc)
	for {
		_, err := adm.CreateTopic(ctx, 3, 1, nil, topicOrders)
		if err == nil || errors.Is(err, kerr.TopicAlreadyExists) {
			_, err = adm.CreateTopic(ctx, 1, 1, nil, topicDLQ)
			if err == nil || errors.Is(err, kerr.TopicAlreadyExists) {
				return nil
			}
		}
		slog.Warn("kafka is not ready", "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
