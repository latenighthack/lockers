// Package telemetry is the optional OpenTelemetry layer: W3C trace-context
// extraction on every RPC (unary and stream) and spans around RPCs, commits
// and delivery. It is disabled unless a TracerProvider is configured.
//
// Privacy rule (the handoff's): traces carry no peer labels, payloads or
// object capabilities, and no session, room, locker, write-request or
// delivery identifiers, not even hashed. Span names are RPC "service/method"
// pairs or fixed operation names; attributes come from the fixed allow-list
// below (counts, outcomes and gRPC status codes). The package never reads
// request bodies, query strings (apart from the traceparent and tracestate
// parameters of a websocket upgrade), client addresses or user agents.
package telemetry

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	scope = "github.com/latenighthack/lockers/go"
	// maxCarrierValue mirrors the Kotlin Main: a traceparent or tracestate
	// longer than 512 characters is ignored.
	maxCarrierValue = 512
	apiPrefix       = "/api/com.latenighthack.lockers."
)

// Allowed attribute keys. Anything else would need a privacy review.
const (
	AttrRPCSystem   = attribute.Key("rpc.system")
	AttrRPCService  = attribute.Key("rpc.service")
	AttrRPCMethod   = attribute.Key("rpc.method")
	AttrGRPCStatus  = attribute.Key("rpc.grpc.status_code")
	AttrTransport   = attribute.Key("lockers.transport")
	AttrQueue       = attribute.Key("lockers.queue")
	AttrOutcome     = attribute.Key("lockers.outcome")
	AttrEventsCount = attribute.Key("lockers.events")
)

// Tracing builds spans with one tracer provider and propagator.
type Tracing struct {
	tracer trace.Tracer
	prop   propagation.TextMapPropagator
}

// New returns the tracing layer, or nil (everything a no-op) when tp is nil.
// A nil prop defaults to W3C trace context (traceparent and tracestate).
func New(tp trace.TracerProvider, prop propagation.TextMapPropagator) *Tracing {
	if tp == nil {
		return nil
	}
	if prop == nil {
		prop = propagation.TraceContext{}
	}
	return &Tracing{tracer: tp.Tracer(scope), prop: prop}
}

type carrier map[string]string

func (c carrier) Get(k string) string { return c[k] }
func (c carrier) Set(k, v string)     { c[k] = v }
func (c carrier) Keys() []string {
	out := make([]string, 0, len(c))
	for k := range c {
		out = append(out, k)
	}
	return out
}

// Extract returns ctx with the remote span context of the request's W3C
// trace headers. Like Kotlin it also reads a websocket upgrade's query
// parameters, and ignores values over 512 characters.
func (t *Tracing) Extract(ctx context.Context, r *http.Request) context.Context {
	c := carrier{}
	upgrade := strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
	for _, k := range []string{"traceparent", "tracestate"} {
		v := r.Header.Get(k)
		if v == "" && upgrade {
			v = r.URL.Query().Get(k)
		}
		if v != "" && len(v) <= maxCarrierValue {
			c[k] = v
		}
	}
	return t.prop.Extract(ctx, c)
}

// Middleware serves next with a SERVER span per RPC call. Paths that are not
// RPC routes (health, metrics, extension routes) pass through untouched.
func (t *Tracing) Middleware(next http.Handler) http.Handler {
	if t == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		service, method, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, apiPrefix), "/")
		if !strings.HasPrefix(r.URL.Path, apiPrefix) || !ok || method == "" || strings.Contains(method, "/") {
			next.ServeHTTP(w, r)
			return
		}
		transport := "http"
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			transport = "websocket"
		}
		ctx, span := t.tracer.Start(t.Extract(r.Context(), r), service+"/"+method,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(AttrRPCSystem.String("ktbuf"), AttrRPCService.String(service), AttrRPCMethod.String(method),
				AttrTransport.String(transport)))
		sw := &statusWriter{ResponseWriter: w}
		defer func() {
			if v := recover(); v != nil {
				span.SetStatus(codes.Error, "")
				span.End()
				panic(v)
			}
			if code := sw.Header().Get("Grpc-Status"); code != "" {
				if n, err := strconv.Atoi(code); err == nil {
					span.SetAttributes(AttrGRPCStatus.Int(n))
					if n != 0 {
						span.SetStatus(codes.Error, "")
					}
				}
			}
			span.End()
		}()
		next.ServeHTTP(sw, r.WithContext(ctx))
	})
}

// Span starts a child span named op (an operation name, never an identifier)
// and returns the span's context and its end function; a non-nil error marks
// the span failed without recording the error text.
func (t *Tracing) Span(ctx context.Context, op string) (context.Context, func(error)) {
	if t == nil {
		return ctx, func(error) {}
	}
	ctx, span := t.tracer.Start(ctx, op)
	return ctx, func(err error) {
		if err != nil {
			span.SetStatus(codes.Error, "")
		}
		span.End()
	}
}

// Event records an already-completed operation as a span with the given
// allow-listed attributes (used where the producer has no context to carry).
func (t *Tracing) Event(op string, attrs ...attribute.KeyValue) {
	if t == nil {
		return
	}
	_, span := t.tracer.Start(context.Background(), op, trace.WithAttributes(attrs...))
	span.End()
}

// statusWriter keeps http.Hijacker, http.Flusher and Unwrap working for
// websocket upgrades and streaming replies.
type statusWriter struct{ http.ResponseWriter }

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("telemetry: underlying writer cannot hijack")
	}
	return h.Hijack()
}

// Metrics is the host metrics sink.
type Metrics interface {
	Inc(name string, labels ...string)
	Observe(name string, value float64, labels ...string)
}

// WrapMetrics returns a sink that forwards to inner and turns delivery
// outcomes into spans. Delivery runs on background workers without a request
// context, so these are root spans (instantaneous: the metric reports an
// outcome, not a start time) carrying the queue kind, outcome and a count.
func (t *Tracing) WrapMetrics(inner Metrics) Metrics {
	if t == nil {
		return inner
	}
	return &tracedMetrics{inner: inner, t: t}
}

type tracedMetrics struct {
	inner Metrics
	t     *Tracing
}

func (m *tracedMetrics) Inc(name string, labels ...string) {
	m.inner.Inc(name, labels...)
	switch name {
	case "lockers.delivery.completed", "lockers.delivery.parked", "lockers.delivery.failures":
		outcome := strings.TrimPrefix(name, "lockers.delivery.")
		attrs := []attribute.KeyValue{AttrOutcome.String(outcome)}
		for i := 0; i+1 < len(labels); i += 2 {
			if labels[i] == "queue" { // a fixed queue kind ("delivery", "agent", ...)
				attrs = append(attrs, AttrQueue.String(labels[i+1]))
			}
		}
		m.t.Event("lockers.delivery", attrs...)
	}
}

func (m *tracedMetrics) Observe(name string, value float64, labels ...string) {
	m.inner.Observe(name, value, labels...)
	if name == "lockers.delivery.accepted" {
		attrs := []attribute.KeyValue{AttrOutcome.String("accepted"), AttrEventsCount.Int(int(value))}
		for i := 0; i+1 < len(labels); i += 2 {
			if labels[i] == "queue" {
				attrs = append(attrs, AttrQueue.String(labels[i+1]))
			}
		}
		m.t.Event("lockers.delivery.batch", attrs...)
	}
}

// GaugeFunc forwards to the inner sink when it registers gauges (the
// lockers.GaugeRegistrar contract), so tracing never hides them.
func (m *tracedMetrics) GaugeFunc(name string, fn func() float64) {
	if g, ok := m.inner.(interface {
		GaugeFunc(string, func() float64)
	}); ok {
		g.GaugeFunc(name, fn)
	}
}
