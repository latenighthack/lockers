package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	traceID  = "4bf92f3577b34da6a3ce929d0e0e4736"
	parentTP = "00-" + traceID + "-00f067aa0ba902b7-01"
)

func newTracing(t *testing.T) (*Tracing, *tracetest.InMemoryExporter) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return New(tp, nil), exp
}

func TestDisabledIsANoOp(t *testing.T) {
	var tr *Tracing = New(nil, nil)
	if tr != nil {
		t.Fatal("a nil provider must disable tracing")
	}
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	if got := tr.Middleware(next); got == nil {
		t.Fatal("nil middleware")
	}
	ctx, end := tr.Span(context.Background(), "lockers.commit")
	end(nil)
	if ctx == nil {
		t.Fatal("nil ctx")
	}
	tr.Event("x")
	var m recorder
	if tr.WrapMetrics(&m) != Metrics(&m) {
		t.Fatal("a disabled layer must not wrap the metrics sink")
	}
}

type recorder struct{ incs []string }

func (r *recorder) Inc(n string, _ ...string)          { r.incs = append(r.incs, n) }
func (r *recorder) Observe(string, float64, ...string) {}

func TestExtractLimits(t *testing.T) {
	tr, _ := newTracing(t)
	req := func(h map[string]string, target string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, target, nil)
		for k, v := range h {
			r.Header.Set(k, v)
		}
		return r
	}
	sc := func(r *http.Request) trace.SpanContext {
		return trace.SpanContextFromContext(tr.Extract(context.Background(), r))
	}
	if got := sc(req(map[string]string{"traceparent": parentTP}, "/x")); !got.IsValid() || !got.IsRemote() || got.TraceID().String() != traceID {
		t.Fatalf("header traceparent: %+v", got)
	}
	// Over 512 characters is ignored (Kotlin Main).
	long := parentTP + strings.Repeat("a", 600)
	if sc(req(map[string]string{"traceparent": long}, "/x")).IsValid() {
		t.Fatal("an oversized traceparent must be ignored")
	}
	// An oversized tracestate is dropped, the traceparent is kept.
	got := sc(req(map[string]string{"traceparent": parentTP, "tracestate": "a=" + strings.Repeat("b", 600)}, "/x"))
	if !got.IsValid() || got.TraceState().Len() != 0 {
		t.Fatalf("oversized tracestate: %+v", got)
	}
	if sc(req(map[string]string{"traceparent": "garbage"}, "/x")).IsValid() {
		t.Fatal("garbage must not parse")
	}
	// The query is consulted only for websocket upgrades.
	q := "/x?traceparent=" + parentTP
	if sc(req(nil, q)).IsValid() {
		t.Fatal("a plain call must not read the query")
	}
	if !sc(req(map[string]string{"Upgrade": "websocket"}, q)).IsValid() {
		t.Fatal("a websocket upgrade reads the query")
	}
	// The header wins over the query.
	other := "00-11111111111111111111111111111111-00f067aa0ba902b7-01"
	if got := sc(req(map[string]string{"Upgrade": "websocket", "traceparent": other}, q)); got.TraceID().String() != "11111111111111111111111111111111" {
		t.Fatalf("header must win: %+v", got)
	}
}

func TestMiddlewareOnlyTracesRPCRoutes(t *testing.T) {
	tr, exp := newTracing(t)
	h := tr.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("grpc-status", "5")
		w.WriteHeader(200)
	}))
	for _, path := range []string{"/healthz", "/metrics", "/api/other.Thing/X", "/api/com.latenighthack.lockers.room.v1.Room", "/api/com.latenighthack.lockers.room.v1.Room/A/B"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	if n := len(exp.GetSpans()); n != 0 {
		t.Fatalf("%d spans for non-RPC paths", n)
	}
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost,
		"/api/com.latenighthack.lockers.room.v1.Room/GetLocker?room=SECRET", nil))
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Name != "room.v1.Room/GetLocker" || spans[0].Status.Code.String() != "Error" {
		t.Fatalf("%+v", spans)
	}
	for _, kv := range spans[0].Attributes {
		if strings.Contains(kv.Value.Emit(), "SECRET") {
			t.Fatalf("query leaked into %s", kv.Key)
		}
	}
}

func TestMetricsBridgeEmitsOnlyDeliveryOutcomes(t *testing.T) {
	tr, exp := newTracing(t)
	var rec recorder
	m := tr.WrapMetrics(&rec)
	m.Inc("lockers.delivery.completed", "queue", "delivery")
	m.Inc("lockers.delivery.parked", "queue", "delivery", "session", "SECRET")
	m.Inc("lockers.session.destroy", "result", "OK")
	m.Observe("lockers.delivery.accepted", 3, "queue", "delivery")
	m.Observe("lockers.push.send.duration", 1, "backend", "fcm")
	if len(rec.incs) != 3 {
		t.Fatalf("the inner sink must see every call: %v", rec.incs)
	}
	spans := exp.GetSpans()
	if len(spans) != 3 {
		t.Fatalf("%d spans", len(spans))
	}
	for _, s := range spans {
		for _, kv := range s.Attributes {
			if strings.Contains(kv.Value.Emit(), "SECRET") {
				t.Fatalf("label leaked into %s", kv.Key)
			}
		}
	}
}
