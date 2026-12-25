package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type billing struct {
	db     *pgxpool.Pool
	events *mongo.Collection
	kafka  *kgo.Client
	log    *slog.Logger
	tr     trace.Tracer
	kotel  *kotel.Tracer
}

func (b *billing) consume(ctx context.Context) error {
	b.log.Info("consuming", "topic", topicOrders, "group", group)
	for {
		fs := b.kafka.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		fs.EachError(func(t string, p int32, err error) {
			b.log.Error("fetch failed", "topic", t, "partition", p, "error", err)
		})
		fs.EachRecord(func(r *kgo.Record) {
			b.handle(r)
			b.kafka.MarkCommitRecords(r)
		})
	}
}

// handle charges one order. The span continues the trace the api started: its
// context came in the record's headers.
func (b *billing) handle(r *kgo.Record) {
	ctx, span := b.kotel.WithProcessSpan(r)
	defer span.End()
	var o struct {
		ID          int64           `json:"order_id"`
		CardNumber  string          `json:"card_number"`
		Cardholder  string          `json:"cardholder"`
		AmountCents json.RawMessage `json:"amount_cents"`
	}
	var cents int64
	err := json.Unmarshal(r.Value, &o)
	if err == nil {
		if err = json.Unmarshal(o.AmountCents, &cents); err != nil {
			err = fmt.Errorf("amount_cents is not a number: %s", o.AmountCents)
		}
	}
	if err != nil {
		b.reject(ctx, span, r, err)
		return
	}

	if o.CardNumber == expiredCard {
		span.SetStatus(codes.Error, "card declined")
		b.log.ErrorContext(ctx, fmt.Sprintf("charge declined for %s: card expired", o.Cardholder),
			"order_id", o.ID, "cardholder", o.Cardholder, "decline_code", "expired_card")
		return
	}

	var delay int
	_ = b.db.QueryRow(ctx, `SELECT value FROM lab_settings WHERE key = 'charge_delay_ms'`).Scan(&delay)
	start := time.Now()
	_, psp := b.tr.Start(ctx, "POST psp /charge", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("server.address", "psp.lab"), attribute.Int64("order_id", o.ID)))
	time.Sleep(time.Duration(delay) * time.Millisecond)
	if delay >= 1000 {
		psp.SetStatus(codes.Error, "timeout")
		b.log.ErrorContext(ctx, fmt.Sprintf("psp call failed: timeout after %dms, retrying", delay), "order_id", o.ID)
	}
	psp.End()

	// The bug the double-charge scenario shows: the charge is recorded without
	// asking whether the order has a succeeded charge already.
	ref := pspRef()
	ctx2, upd := b.tr.Start(ctx, "INSERT charges", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("db.system", "postgresql")))
	_, err = b.db.Exec(ctx2, `
		WITH c AS (
			INSERT INTO charges (order_id, attempt, psp_ref, amount_cents, status)
			SELECT $1, count(*) + 1, $2, $3, 'succeeded' FROM charges WHERE order_id = $1
		)
		UPDATE orders SET status = 'charged' WHERE id = $1`, o.ID, ref, cents)
	upd.End()
	if err == nil {
		_, err = b.events.InsertOne(ctx, bson.D{{Key: "order_id", Value: o.ID}, {Key: "type", Value: "charge_succeeded"},
			{Key: "psp_ref", Value: ref}, {Key: "amount_cents", Value: cents}, {Key: "at", Value: time.Now()}})
	}
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		b.log.ErrorContext(ctx, "charge failed", "order_id", o.ID, "error", err)
		return
	}
	b.log.InfoContext(ctx, "order charged", "order_id", o.ID, "psp_ref", ref, "amount_cents", cents, "took_ms", time.Since(start).Milliseconds())
}

func pspRef() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "ch_" + hex.EncodeToString(b)
}

// reject sends an order billing cannot read to the dead letter topic, with the
// reason in a header and the trace context carried on.
func (b *billing) reject(ctx context.Context, span trace.Span, r *kgo.Record, err error) {
	span.SetStatus(codes.Error, err.Error())
	span.AddEvent("exception", trace.WithAttributes(attribute.String("exception.type", "ValidationError"), attribute.String("exception.message", err.Error())))
	dlq := &kgo.Record{
		Topic: topicDLQ, Key: r.Key, Value: r.Value, Context: ctx,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(err.Error())},
			{Key: "source.topic", Value: []byte(r.Topic)},
			{Key: "source.offset", Value: fmt.Appendf(nil, "%d/%d", r.Partition, r.Offset)},
		},
	}
	if perr := b.kafka.ProduceSync(ctx, dlq).FirstErr(); perr != nil {
		b.log.ErrorContext(ctx, "dead letter failed", "error", perr)
		return
	}
	b.log.ErrorContext(ctx, "order rejected: "+err.Error(), "order_id", "unknown", "dlq", topicDLQ)
}
