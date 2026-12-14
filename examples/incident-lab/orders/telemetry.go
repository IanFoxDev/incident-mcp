package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// tracing sends spans to Tempo over OTLP HTTP and propagates W3C trace context,
// which kotel writes into Kafka headers.
func tracing(ctx context.Context, service, endpoint string) (*sdktrace.TracerProvider, error) {
	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint+"/v1/traces"))
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp, sdktrace.WithBatchTimeout(500*time.Millisecond)),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return tp, nil
}

// lokiHandler writes JSON log lines to stdout and pushes them to Loki with the
// trace id of the span in the context, so a line can be found from a trace.
type lokiHandler struct {
	slog.Handler
	push *pusher
}

func newLogger(service, lokiURL string) (*slog.Logger, *pusher) {
	p := &pusher{url: lokiURL + "/loki/api/v1/push", service: service}
	go p.loop()
	return slog.New(&lokiHandler{Handler: slog.NewJSONHandler(os.Stdout, nil), push: p}), p
}

func (h *lokiHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()))
	}
	var b bytes.Buffer
	if err := slog.NewJSONHandler(&b, nil).Handle(ctx, r); err != nil {
		return err
	}
	h.push.add(r.Time, bytes.TrimSpace(b.Bytes()))
	return h.Handler.Handle(ctx, r)
}

func (h *lokiHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return &lokiHandler{Handler: h.Handler.WithAttrs(as), push: h.push}
}

// pusher batches lines and sends them to Loki twice a second.
type pusher struct {
	url, service string
	mu           sync.Mutex
	lines        [][2]string
}

func (p *pusher) add(at time.Time, line []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lines = append(p.lines, [2]string{strconv.FormatInt(at.UnixNano(), 10), string(line)})
}

func (p *pusher) loop() {
	for range time.Tick(500 * time.Millisecond) {
		p.flush()
	}
}

func (p *pusher) flush() {
	p.mu.Lock()
	lines := p.lines
	p.lines = nil
	p.mu.Unlock()
	if len(lines) == 0 {
		return
	}
	body, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{
		"stream": map[string]string{"service_name": p.service, "env": "lab"},
		"values": lines,
	}}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}
