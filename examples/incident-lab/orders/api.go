package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type api struct {
	db     *pgxpool.Pool
	events *mongo.Collection
	kafka  *kgo.Client
	log    *slog.Logger
	tr     trace.Tracer

	mu       sync.Mutex
	held     pgx.Tx             // the transaction the lock scenario leaves open
	stopScan context.CancelFunc // ends the lookups of the mongo-scan scenario
	stopSlow context.CancelFunc // ends the lookups of the slow-query scenario
}

func (a *api) serve(ctx context.Context, listen string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", a.order)
	mux.HandleFunc("POST /_lab/scenario/{name}", a.scenario)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	srv := &http.Server{Addr: listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.WithoutCancel(ctx))
	}()
	a.log.Info("listening", "addr", listen)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}
	return nil
}

// Order is what a client posts and what the api publishes. The card number in
// the event is the mistake the lab is about: it ends up in the dead letter topic.
type Order struct {
	ID            int64           `json:"order_id"`
	CustomerEmail string          `json:"customer_email"`
	CardNumber    string          `json:"card_number"`
	Cardholder    string          `json:"cardholder,omitempty"`
	AmountCents   json.RawMessage `json:"amount_cents"`
}

func (a *api) order(w http.ResponseWriter, r *http.Request) {
	ctx, span := a.tr.Start(r.Context(), "POST /orders", trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("http.route", "/orders")))
	defer span.End()
	var o Order
	if err := json.NewDecoder(r.Body).Decode(&o); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := a.create(ctx, &o); err != nil {
		span.SetStatus(codes.Error, err.Error())
		a.log.ErrorContext(ctx, "order failed", "error", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{"order_id": o.ID, "trace_id": span.SpanContext().TraceID().String()})
}

// create stores the order and publishes it. An amount that is not a number is
// stored as 0 and published as it came: billing is the one that chokes on it.
func (a *api) create(ctx context.Context, o *Order) error {
	var cents int64
	_ = json.Unmarshal(o.AmountCents, &cents)
	ctx2, span := a.tr.Start(ctx, "INSERT orders", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system", "postgresql")))
	err := a.db.QueryRow(ctx2, `INSERT INTO orders (customer_email, amount_cents) VALUES ($1, $2) RETURNING id`, o.CustomerEmail, cents).Scan(&o.ID)
	span.End()
	if err != nil {
		return err
	}
	body, _ := json.Marshal(o)
	if _, err := a.events.InsertOne(ctx, bson.D{{Key: "order_id", Value: o.ID}, {Key: "type", Value: "order_created"},
		{Key: "amount_cents", Value: cents}, {Key: "at", Value: time.Now()}}); err != nil {
		return err
	}
	if err := a.publish(ctx, o.ID, body); err != nil {
		return err
	}
	a.log.InfoContext(ctx, "order created", "order_id", o.ID, "amount_cents", cents)
	return nil
}

func (a *api) publish(ctx context.Context, id int64, body []byte) error {
	return a.kafka.ProduceSync(ctx, &kgo.Record{Topic: topicOrders, Key: fmt.Appendf(nil, "order-%d", id), Value: body, Context: ctx}).FirstErr()
}

// scenario breaks one thing, or with reset, mends them.
func (a *api) scenario(w http.ResponseWriter, r *http.Request) {
	ctx := context.WithoutCancel(r.Context())
	var err error
	out := map[string]any{"scenario": r.PathValue("name")}
	switch r.PathValue("name") {
	case "lock":
		err = a.lock(ctx)
	case "lag":
		err = a.lag(ctx, out)
	case "poison":
		err = a.poison(ctx, out)
	case "slow-query":
		a.slowQuery(ctx)
	case "double-charge":
		err = a.doubleCharge(ctx, out)
	case "mongo-scan":
		a.mongoScan(ctx)
	case "declined":
		err = a.declined(ctx, out)
	case "reset":
		err = a.reset(ctx)
	default:
		http.Error(w, "scenarios: lock, lag, poison, slow-query, double-charge, mongo-scan, declined, reset", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// lock leaves a transaction open after an UPDATE, the way a request that died
// between its writes and its commit does, and sends two more updates of the same
// order to queue behind it.
func (a *api) lock(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.held != nil {
		return nil
	}
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE orders SET status = 'refunding' WHERE id = 1`); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	a.held = tx
	for i := range 2 {
		go func() {
			time.Sleep(time.Duration(i) * 300 * time.Millisecond)
			if _, err := a.db.Exec(ctx, `UPDATE orders SET status = 'paid' WHERE id = 1`); err != nil {
				a.log.ErrorContext(ctx, "update failed", "order_id", 1, "error", err)
			}
		}()
	}
	return nil
}

// lag makes billing slow and sends it more orders than it can keep up with.
func (a *api) lag(ctx context.Context, out map[string]any) error {
	if _, err := a.db.Exec(ctx, `UPDATE lab_settings SET value = 1500 WHERE key = 'charge_delay_ms'`); err != nil {
		return err
	}
	for i := range 60 {
		o := Order{CustomerEmail: fmt.Sprintf("lag%d@example.com", i), CardNumber: "5555555555554444", AmountCents: json.RawMessage("1999")}
		if err := a.create(ctx, &o); err != nil {
			return err
		}
	}
	out["orders"] = 60
	return nil
}

// poison publishes an order whose amount is not a number, with a card number in
// it. Billing cannot charge it and sends it to the dead letter topic.
func (a *api) poison(ctx context.Context, out map[string]any) error {
	ctx, span := a.tr.Start(ctx, "POST /orders", trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("http.route", "/orders")))
	defer span.End()
	o := Order{CustomerEmail: "jane.doe@example.com", CardNumber: "4111 1111 1111 1111", AmountCents: json.RawMessage(`"twelve"`)}
	if err := a.create(ctx, &o); err != nil {
		return err
	}
	out["order_id"] = o.ID
	out["trace_id"] = span.SpanContext().TraceID().String()
	return nil
}

// slowQuery looks orders up by email for a minute, two at a time. The column
// has no index, so each lookup reads the whole table.
func (a *api) slowQuery(ctx context.Context) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stopSlow != nil {
		a.stopSlow()
	}
	ctx, a.stopSlow = context.WithTimeout(ctx, time.Minute)
	for range 2 {
		go func() {
			for i := 0; ctx.Err() == nil; i++ {
				_, err := a.db.Exec(ctx, `SELECT id, status FROM orders WHERE customer_email = $1`, fmt.Sprintf("customer%d@example.com", i*997))
				if err != nil && ctx.Err() == nil {
					a.log.ErrorContext(ctx, "order lookup failed", "error", err)
					time.Sleep(time.Second)
				}
			}
		}()
	}
}

// doubleCharge publishes one order twice, the way a producer does when the
// broker took the first send but the acknowledgement timed out and the
// producer sent it again. Billing does not check whether the order was
// charged already, so the customer pays twice.
func (a *api) doubleCharge(ctx context.Context, out map[string]any) error {
	ctx, span := a.tr.Start(ctx, "POST /orders", trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("http.route", "/orders")))
	defer span.End()
	o := Order{CustomerEmail: "john.roe@example.com", CardNumber: "5555555555554444", AmountCents: json.RawMessage("4999")}
	if err := a.create(ctx, &o); err != nil {
		return err
	}
	body, _ := json.Marshal(o)
	a.log.WarnContext(ctx, "publish timed out, retrying", "order_id", o.ID)
	if err := a.publish(ctx, o.ID, body); err != nil {
		return err
	}
	out["order_id"] = o.ID
	out["trace_id"] = span.SpanContext().TraceID().String()
	return nil
}

// expiredCard is the public test card that providers decline as expired.
const expiredCard = "4000000000000069"

// declined places three orders paid with an expired card. Billing names the
// cardholder in the line it logs, as code often does.
func (a *api) declined(ctx context.Context, out map[string]any) error {
	var ids []int64
	for i, name := range []string{"Maria Lopez", "Ana Silva", "Tom Hardy"} {
		o := Order{CustomerEmail: fmt.Sprintf("buyer%d@example.com", i), CardNumber: expiredCard, Cardholder: name, AmountCents: json.RawMessage("2500")}
		if err := a.create(ctx, &o); err != nil {
			return err
		}
		ids = append(ids, o.ID)
	}
	out["order_ids"] = ids
	return nil
}

// mongoScan looks order events up by PSP reference for a minute, eight at a
// time. order_events has no index on psp_ref, so each lookup reads all 300k
// events.
func (a *api) mongoScan(ctx context.Context) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stopScan != nil {
		return
	}
	ctx, a.stopScan = context.WithTimeout(ctx, time.Minute)
	for range 8 {
		go func() {
			for i := 0; ctx.Err() == nil; i++ {
				err := a.events.FindOne(ctx, bson.D{{Key: "psp_ref", Value: fmt.Sprintf("ch_%016x", i)}}).Err()
				if err != nil && err != mongo.ErrNoDocuments && ctx.Err() == nil {
					a.log.ErrorContext(ctx, "event lookup failed", "error", err)
				}
			}
		}()
	}
}

// reset ends the open transaction and the lookups, and makes billing fast again.
func (a *api) reset(ctx context.Context) error {
	a.mu.Lock()
	if a.held != nil {
		_ = a.held.Rollback(ctx)
		a.held = nil
	}
	if a.stopScan != nil {
		a.stopScan()
		a.stopScan = nil
	}
	if a.stopSlow != nil {
		a.stopSlow()
		a.stopSlow = nil
	}
	a.mu.Unlock()
	_, err := a.db.Exec(ctx, `UPDATE lab_settings SET value = 0 WHERE key = 'charge_delay_ms'`)
	return err
}
