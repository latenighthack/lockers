package lockers

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

func TestPrometheusExposition(t *testing.T) {
	m := NewPrometheusMetrics()
	m.Inc("lockers.a.b", "z", "1", "kind", "x")
	m.Inc("lockers.a.b", "kind", "x", "z", "1") // same series, labels sorted
	m.Inc("lockers.a.b", "kind", "q\"u\\o\nte")
	m.Inc("9bad-name", "odd")
	m.Inc("done_total")
	m.Observe("lockers.lat", 0.5, "r", "ok")
	m.Observe("lockers.lat", 1.5, "r", "ok")
	m.GaugeFunc("lockers.g", func() float64 { return 7 })
	want := `# TYPE _9bad_name_total counter
_9bad_name_total{odd=""} 1
# TYPE done_total counter
done_total 1
# TYPE lockers_a_b_total counter
lockers_a_b_total{kind="q\"u\\o\nte"} 1
lockers_a_b_total{kind="x",z="1"} 2
# TYPE lockers_lat summary
lockers_lat_sum{r="ok"} 2
lockers_lat_count{r="ok"} 2
# TYPE lockers_g gauge
lockers_g 7
`
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if got := rec.Body.String(); got != want {
		t.Fatalf("exposition:\n%s\nwant:\n%s", got, want)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content type %q", ct)
	}
}

func TestIDLikeDetector(t *testing.T) {
	id := []byte{0xde, 0xad, 0xbe, 0xef, 1, 2, 3, 4, 5, 6, 7, 8}
	for _, v := range []string{hex.EncodeToString(id), base64.StdEncoding.EncodeToString(id), "123e4567-e89b-12d3-a456-426614174000",
		"sess-" + base64.RawURLEncoding.EncodeToString(id)} {
		if idLike(v, [][]byte{id}) == "" {
			t.Errorf("%q not flagged", v)
		}
	}
	for _, v := range []string{"delivery", "push_delivery", "epoch_stale", "OK", "fcm", "INVALID_SEQUENCE", "lockers.expiry"} {
		if why := idLike(v, nil); why != "" {
			t.Errorf("%q flagged: %s", v, why)
		}
	}
}

func randID(t *testing.T) []byte {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// series is one parsed exposition sample.
type series struct {
	name   string
	labels map[string]string
	value  float64
}

var sampleRE = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})? (\S+)$`)
var labelRE = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"`)

func parseExposition(t *testing.T, r io.Reader) []series {
	t.Helper()
	var out []series
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		m := sampleRE.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("unparseable sample %q", line)
		}
		v, err := strconv.ParseFloat(m[4], 64)
		if err != nil {
			t.Fatalf("value in %q: %v", line, err)
		}
		s := series{name: m[1], labels: map[string]string{}, value: v}
		for _, l := range labelRE.FindAllStringSubmatch(m[3], -1) {
			s.labels[l[1]] = l[2]
		}
		out = append(out, s)
	}
	return out
}

var (
	hexRun    = regexp.MustCompile(`[0-9a-fA-F]{12,}`)
	base64Run = regexp.MustCompile(`[A-Za-z0-9+/_-]{16,}={0,2}`)
	uuidRE    = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
)

// idLike reports why v looks like an identity, or "".
func idLike(v string, ids [][]byte) string {
	switch {
	case uuidRE.MatchString(v):
		return "uuid"
	case hexRun.MatchString(v):
		return "hex run"
	case base64Run.MatchString(v) && strings.ContainsAny(v, "0123456789"):
		return "base64 run"
	}
	for _, id := range ids {
		for _, enc := range []string{string(id), hex.EncodeToString(id), base64.StdEncoding.EncodeToString(id),
			base64.RawURLEncoding.EncodeToString(id), base64.RawStdEncoding.EncodeToString(id)} {
			if enc != "" && strings.Contains(v, enc) {
				return "contains a test identity"
			}
		}
	}
	return ""
}

// TestMetricsExportNoIdentities drives sessions, a room write, live and
// offline delivery and a push through a host wired to PrometheusMetrics,
// scrapes /metrics and asserts no label value looks like an identity while
// the expected families are populated.
func TestMetricsExportNoIdentities(t *testing.T) {
	for _, name := range []string{"memory", "sqlite"} {
		t.Run(name, func(t *testing.T) {
			m := NewPrometheusMetrics()
			cfg := Config{Metrics: m, MetricsHandler: m, AdminToken: "a", PeerToken: "p"}
			if name == "sqlite" {
				cfg.Storage, cfg.DSN = StorageSQLite, filepath.Join(t.TempDir(), "m.db")
			}
			h, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if err := h.Open(ctx); err != nil {
				t.Fatal(err)
			}
			defer h.Shutdown(ctx)
			srv := httptest.NewServer(h.Handler())
			defer srv.Close()

			room := randID(t)
			locker := randID(t)
			ids := [][]byte{room, locker}

			type sess struct {
				id  []byte
				key testkit.Key
				s   *testkit.Stream
			}
			create := func() sess {
				id, key := randID(t), testkit.NewKey(t)
				ids = append(ids, id)
				s := testkit.NewStream(t)
				s.Push(&sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Create_{Create: &sessionv1.WatchSessionRequest_Create{
					SessionId: &commonv1.SessionId{RawValue: id}, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: key.Public()}}}})
				go func() { _ = h.session.session.WatchSession(s) }()
				if o := s.Next(t).GetOpen(); o == nil || o.Result != sessionv1.WatchSessionResponse_Open_OK {
					t.Fatalf("create: %v", o)
				}
				return sess{id, key, s}
			}
			live, offline := create(), create()
			offline.s.Disconnect()
			testkit.Eventually(t, "offline stream closed", func() bool { return !h.session.hub.Live(offline.id) })

			st := h.domainStore()
			reg, _ := proto.Marshal(&pushv1.PushRegistration{Backend: &pushv1.PushRegistration_Fcm{Fcm: &pushv1.FcmRegistration{RegistrationToken: "tok"}}})
			if err := st.InTx(ctx, func(tx store.Tx) error {
				_, err := tx.ApplyPushCredential(offline.id, 2, reg, 1)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			for _, s := range []sess{live, offline} {
				req := &roomv1.SubscribeAndSnapshotRequest{RoomId: &commonv1.RoomId{RawValue: room},
					SessionId: &commonv1.SessionId{RawValue: s.id}, IntentRevision: 1}
				req.Proof = s.key.Proof(t, signing.OpSnapshot, req, time.Now().UnixMilli())
				if r, err := h.room.SubscribeAndSnapshot(ctx, req); err != nil || r.Result != roomv1.SubscriptionResponse_OK {
					t.Fatalf("subscribe: %v %v", r, err)
				}
			}
			op := randID(t)
			ids = append(ids, op)
			resp, err := h.room.PostLockerChanges(ctx, &roomv1.PostLockerChangesRequest{RoomId: &commonv1.RoomId{RawValue: room},
				WriteRequestId: op, Changes: []*roomv1.PostLockerChangeRequest{{
					LockerId:     &commonv1.LockerId{RawValue: locker, Keyspace: &commonv1.LockerKeyspace{}},
					Locker:       &commonv1.Locker{Open: &commonv1.Locker_OpenLocker{EncodedPayload: []byte{1}}},
					Notification: &commonv1.Notification{Push: &commonv1.Push{Title: "t"}}}}})
			if err != nil || resp.Result != roomv1.PostLockerChangesResponse_OK {
				t.Fatalf("write: %v %v", resp, err)
			}
			ev := live.s.Next(t)
			for len(ev.GetEvents().GetEvent()) == 0 {
				ev = live.s.Next(t)
			}
			testkit.Eventually(t, "push sink attempt", func() bool { return len(h.PushSinkAttempts()) == 1 })
			for _, e := range ev.GetEvents().GetEvent() {
				ids = append(ids, e.GetEventId().GetRawValue())
			}

			var samples []series
			testkit.Eventually(t, "metric families", func() bool {
				res, err := http.Get(srv.URL + "/metrics")
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				samples = parseExposition(t, res.Body)
				need := map[string]bool{"lockers_sched_wakes_total": false, "lockers_store_sql_statements": false,
					"lockers_work_queue_age_seconds_count": false, "lockers_work_settled_total": false,
					"lockers_gateway_misses_total": false, "lockers_delivery_completed_total": false}
				kinds := map[string]bool{}
				for _, s := range samples {
					if _, ok := need[s.name]; ok && s.value > 0 {
						need[s.name] = true
					}
					if s.name == "lockers_work_queue_age_seconds_count" {
						kinds[s.labels["kind"]] = true
					}
				}
				for _, ok := range need {
					if !ok {
						return false
					}
				}
				return kinds[store.KindDelivery] && kinds[store.KindPush]
			})
			for _, s := range samples {
				for k, v := range s.labels {
					if why := idLike(v, ids); why != "" {
						t.Errorf("%s{%s=%q}: label value looks like an identity (%s)", s.name, k, v, why)
					}
				}
			}
		})
	}
}
