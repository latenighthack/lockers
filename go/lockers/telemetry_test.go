package lockers_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/testkit"
	"github.com/latenighthack/lockers/go/lockers"
	"github.com/latenighthack/lockers/go/lockerstest"
)

const tracePrefix = "/api/com.latenighthack.lockers."

// tracedPost is a unary call carrying extra request headers.
func tracedPost(t *testing.T, url string, req, resp proto.Message, hdr map[string]string) string {
	t.Helper()
	body, _ := proto.Marshal(req)
	r, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	st := res.Header.Get("Grpc-Status")
	if st == "0" && resp != nil {
		if err := proto.Unmarshal(b, resp); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func startTraced(t *testing.T) (*lockerstest.Server, *tracetest.InMemoryExporter) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	s := lockerstest.Start(t, lockerstest.WithConfig(func(c *lockers.Config) {
		c.Telemetry.TracerProvider = tp
		c.Limits.RoomWritesPerSecond = -1
	}))
	return s, exp
}

func spanNamed(spans tracetest.SpanStubs, name string) *tracetest.SpanStub {
	for i := range spans {
		if spans[i].Name == name {
			return &spans[i]
		}
	}
	return nil
}

// allowedAttrs is the complete attribute vocabulary of Config.Telemetry.
var allowedAttrs = map[attribute.Key]bool{
	"rpc.system": true, "rpc.service": true, "rpc.method": true, "rpc.grpc.status_code": true,
	"lockers.transport": true, "lockers.queue": true, "lockers.outcome": true, "lockers.events": true,
}

// TestTraceparentPropagationAndPrivacy drives a real host through sessions,
// a subscription, a write and live delivery with tracing on. It proves the
// W3C parent is extracted (header on unary calls, query on a websocket
// upgrade), commit and delivery spans exist, and no span carries an
// identifier: every attribute is on the allow-list and no session, room,
// locker or write-request id appears in any name, key or value, in raw, hex
// or base64 form.
func TestTraceparentPropagationAndPrivacy(t *testing.T) {
	srv, exp := startTraced(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	room := []byte("room-SECRET-0123456789abcdef")
	locker := []byte("locker-SECRET-fedcba9876543210")
	payload := []byte("payload-SECRET-bytes")
	op := []byte("op-SECRET-write-request")
	sa, sb := testkit.NewWireSession(t), testkit.NewWireSession(t)

	// A websocket upgrade whose trace context rides in the query, like Kotlin.
	const wsTrace = "0af7651916cd43dd8448eb211c80319c"
	wsParent := fmt.Sprintf("00-%s-b7ad6b7169203331-01", wsTrace)
	u := "ws" + strings.TrimPrefix(srv.URL, "http") + tracePrefix + "session.v1.Session/WatchSession?traceparent=" + wsParent
	conn, _, err := websocket.Dial(ctx, u, &websocket.DialOptions{Subprotocols: []string{"ktbuf.stream.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := proto.Marshal(&sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Create_{Create: &sessionv1.WatchSessionRequest_Create{
		SessionId: sa.SessionID(), PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: sa.Key.Public()}}}})
	if err := conn.Write(ctx, websocket.MessageBinary, first); err != nil {
		t.Fatal(err)
	}
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}
	_ = conn.CloseNow()

	wb, err := sb.Create(ctx, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer wb.Close()
	now := srv.Clock.Now()
	for _, s := range []*testkit.WireSession{sa, sb} {
		if _, err := s.Subscribe(t, ctx, srv.URL, room, 1, now); err != nil {
			t.Fatal(err)
		}
	}

	// A unary write carrying a traceparent header.
	const rpcTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	rpcParent := fmt.Sprintf("00-%s-00f067aa0ba902b7-01", rpcTrace)
	req := &roomv1.PostLockerChangesRequest{RoomId: &commonv1.RoomId{RawValue: room}, WriteRequestId: op,
		Changes: []*roomv1.PostLockerChangeRequest{{LockerId: &commonv1.LockerId{RawValue: locker}, Locker: testkit.OpenLocker(payload)}}}
	resp := &roomv1.PostLockerChangesResponse{}
	if st := tracedPost(t, srv.URL+tracePrefix+"room.v1.Room/PostLockerChanges", req, resp,
		map[string]string{"traceparent": rpcParent, "tracestate": "vendor=opaque"}); st != "0" || resp.Result != roomv1.PostLockerChangesResponse_OK {
		t.Fatalf("write: %s %v", st, resp)
	}
	// B receives it live, which exercises delivery.
	evs, err := wb.Events(10 * time.Second)
	if err != nil || len(evs) == 0 {
		t.Fatalf("live delivery: %v %v", evs, err)
	}
	// An admin call on the privileged handler is traced too.
	var qs pushv1.GetQueueStatsResponse
	if st := tracedPost(t, srv.PrivilegedURL+tracePrefix+"push.v1.PushAdmin/GetQueueStats", &pushv1.GetQueueStatsRequest{}, &qs,
		map[string]string{"x-admin-token": srv.AdminToken}); st != "0" {
		t.Fatalf("admin call: %s", st)
	}
	if st := tracedPost(t, srv.URL+tracePrefix+"room.v1.Room/GetLockers", &roomv1.GetLockersRequest{}, nil, nil); st == "0" {
		t.Fatal("an invalid request should fail")
	}

	var spans tracetest.SpanStubs
	testkit.Eventually(t, "WatchSession, delivery and RPC spans ended", func() bool {
		spans = exp.GetSpans()
		return spanNamed(spans, "session.v1.Session/WatchSession") != nil && spanNamed(spans, "lockers.delivery") != nil
	})

	// --- propagation ---
	post := spanNamed(spans, "room.v1.Room/PostLockerChanges")
	if post == nil {
		t.Fatalf("no RPC span; got %v", names(spans))
	}
	if got := post.SpanContext.TraceID().String(); got != rpcTrace {
		t.Fatalf("unary span trace %s, want the extracted %s", got, rpcTrace)
	}
	if !post.Parent.IsRemote() || post.Parent.SpanID().String() != "00f067aa0ba902b7" || post.SpanKind != trace.SpanKindServer {
		t.Fatalf("parent %+v kind %v", post.Parent, post.SpanKind)
	}
	if post.SpanContext.TraceState().String() != "vendor=opaque" {
		t.Fatalf("tracestate %q", post.SpanContext.TraceState())
	}
	var watch *tracetest.SpanStub
	for i := range spans {
		if spans[i].Name == "session.v1.Session/WatchSession" && spans[i].SpanContext.TraceID().String() == wsTrace {
			watch = &spans[i]
		}
	}
	if watch == nil || !watch.Parent.IsRemote() {
		t.Fatalf("the websocket upgrade's query traceparent must parent the stream span; got %v", names(spans))
	}
	// A commit span hangs off the RPC span.
	var commit *tracetest.SpanStub
	for i := range spans {
		if spans[i].Name == "lockers.commit" && spans[i].Parent.SpanID() == post.SpanContext.SpanID() {
			commit = &spans[i]
		}
	}
	if commit == nil || commit.SpanContext.TraceID() != post.SpanContext.TraceID() {
		t.Fatalf("no lockers.commit child of the PostLockerChanges span; got %v", names(spans))
	}
	if sp := spanNamed(spans, "push.v1.PushAdmin/GetQueueStats"); sp == nil {
		t.Fatal("privileged calls are traced")
	}
	if sp := spanNamed(spans, "room.v1.Room/GetLockers"); sp == nil || sp.Status.Code.String() != "Error" {
		t.Fatalf("a failed call marks its span failed: %+v", sp)
	}

	// --- privacy ---
	secrets := [][]byte{room, locker, payload, op, sa.ID, sb.ID, []byte(srv.AdminToken), []byte(srv.PeerToken)}
	forms := func(b []byte) []string {
		return []string{string(b), hex.EncodeToString(b), strings.ToUpper(hex.EncodeToString(b)), base64.StdEncoding.EncodeToString(b),
			base64.RawStdEncoding.EncodeToString(b), base64.URLEncoding.EncodeToString(b), base64.RawURLEncoding.EncodeToString(b)}
	}
	idLike := regexp.MustCompile(`[0-9a-fA-F]{16,}|[A-Za-z0-9+/_-]{22,}={0,2}|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-`)
	nameShape := regexp.MustCompile(`^[a-z]+\.v1\.[A-Za-z]+/[A-Za-z]+$|^lockers\.[a-z.]+$`)
	check := func(where, s string) {
		for _, secret := range secrets {
			for _, f := range forms(secret) {
				if len(f) >= 4 && strings.Contains(s, f) {
					t.Errorf("%s %q leaks an identifier or capability", where, s)
				}
			}
		}
		if where != "span name" && idLike.MatchString(s) {
			t.Errorf("%s %q looks like an identifier", where, s)
		}
	}
	if len(spans) < 5 {
		t.Fatalf("only %d spans: %v", len(spans), names(spans))
	}
	for _, sp := range spans {
		check("span name", sp.Name)
		if !nameShape.MatchString(sp.Name) {
			t.Errorf("span name %q is neither an RPC service/method nor a fixed operation", sp.Name)
		}
		check("status description", sp.Status.Description)
		if sp.Status.Description != "" {
			t.Errorf("span %s records a status description %q (error text may carry detail)", sp.Name, sp.Status.Description)
		}
		var all []attribute.KeyValue
		all = append(all, sp.Attributes...)
		for _, ev := range sp.Events {
			t.Errorf("span %s records event %s (events are not allow-listed)", sp.Name, ev.Name)
			all = append(all, ev.Attributes...)
		}
		for _, l := range sp.Links {
			t.Errorf("span %s has links", sp.Name)
			all = append(all, l.Attributes...)
		}
		for _, kv := range all {
			if !allowedAttrs[kv.Key] {
				t.Errorf("span %s: attribute %s is not on the allow-list", sp.Name, kv.Key)
			}
			check("attribute key", string(kv.Key))
			check("attribute "+string(kv.Key), kv.Value.Emit())
		}
	}
}

func names(spans tracetest.SpanStubs) []string {
	var out []string
	for _, s := range spans {
		out = append(out, s.Name)
	}
	return out
}

// TestTracingIsOffByDefault: with no TracerProvider the host installs no
// wrapper and the global provider is never consulted.
func TestTracingIsOffByDefault(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer tp.Shutdown(context.Background())
	srv := lockerstest.Start(t) // Telemetry left at its zero value
	resp := &roomv1.CapabilitiesResponse{}
	if st := tracedPost(t, srv.URL+tracePrefix+"room.v1.Room/Capabilities", &roomv1.CapabilitiesRequest{}, resp,
		map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}); st != "0" {
		t.Fatalf("status %s", st)
	}
	if n := len(exp.GetSpans()); n != 0 {
		t.Fatalf("%d spans without a configured provider", n)
	}
}
