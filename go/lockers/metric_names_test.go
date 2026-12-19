package lockers

import (
	"context"
	"net/http"
	"net/http/httptest"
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

func TestPrometheusTimerFamiliesGetSecondsSuffix(t *testing.T) {
	m := NewPrometheusMetrics()
	m.Observe("lockers.push.send.duration", 0.25, "backend", "fcm", "result", "ok")
	m.Observe("lockers.room.dispatcher.time", 0.5)
	m.Observe("lockers.work.queue_age_seconds", 1, "kind", "push")
	m.Observe("lockers.delivery.accepted", 3, "queue", "delivery")
	text := m.Text()
	for _, want := range []string{
		`lockers_push_send_duration_seconds_count{backend="fcm",result="ok"} 1`,
		`lockers_push_send_duration_seconds_sum{backend="fcm",result="ok"} 0.25`,
		`lockers_room_dispatcher_time_seconds_count 1`,
		`lockers_work_queue_age_seconds_count{kind="push"} 1`, // already ends in _seconds: unchanged
		`lockers_delivery_accepted_sum{queue="delivery"} 3`,   // not a timer: unchanged
	} {
		if !strings.Contains(text, want+"\n") {
			t.Errorf("missing %q in:\n%s", want, text)
		}
	}
	if strings.Contains(text, "seconds_seconds") {
		t.Fatal("double suffix")
	}
}

// TestKotlinCompatibleMetricNames drives a real flow and asserts that the
// series PARITY.md lists as name-and-label compatible with Kotlin's Micrometer
// export exist in the Go exposition.
func TestKotlinCompatibleMetricNames(t *testing.T) {
	m := NewPrometheusMetrics()
	h, err := New(Config{Metrics: m, MetricsHandler: m})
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

	room, locker := randID(t), randID(t)
	type sess struct {
		id  []byte
		key testkit.Key
		s   *testkit.Stream
	}
	create := func() sess {
		id, key := randID(t), testkit.NewKey(t)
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
	reg, _ := proto.Marshal(&pushv1.PushRegistration{Backend: &pushv1.PushRegistration_Fcm{Fcm: &pushv1.FcmRegistration{RegistrationToken: "tok"}}})
	if err := h.domainStore().InTx(ctx, func(tx store.Tx) error {
		_, err := tx.ApplyPushCredential(offline.id, 2, reg, 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, s := range []sess{live, offline} {
		req := &roomv1.SubscribeAndSnapshotRequest{RoomId: &commonv1.RoomId{RawValue: room}, SessionId: &commonv1.SessionId{RawValue: s.id}, IntentRevision: 1}
		req.Proof = s.key.Proof(t, signing.OpSnapshot, req, time.Now().UnixMilli())
		if r, err := h.room.SubscribeAndSnapshot(ctx, req); err != nil || r.Result != roomv1.SubscriptionResponse_OK {
			t.Fatalf("subscribe: %v %v", r, err)
		}
	}
	if resp, err := h.room.PostLockerChanges(ctx, &roomv1.PostLockerChangesRequest{RoomId: &commonv1.RoomId{RawValue: room}, WriteRequestId: randID(t),
		Changes: []*roomv1.PostLockerChangeRequest{{LockerId: &commonv1.LockerId{RawValue: locker, Keyspace: &commonv1.LockerKeyspace{}},
			Locker:       &commonv1.Locker{Open: &commonv1.Locker_OpenLocker{EncodedPayload: []byte{1}}},
			Notification: &commonv1.Notification{Push: &commonv1.Push{Title: "t"}}}}}); err != nil || resp.Result != roomv1.PostLockerChangesResponse_OK {
		t.Fatalf("write: %v %v", resp, err)
	}
	testkit.Eventually(t, "push sink attempt", func() bool { return len(h.PushSinkAttempts()) == 1 })

	// name -> required label set (a subset of the series' labels).
	want := map[string]map[string]string{
		"lockers_session_creates_total":            {"result": "OK"},
		"lockers_session_events_delivered_sum":     {"delivery_type": "live"},
		"lockers_push_enqueued_total":              {"backend": "fcm"},
		"lockers_push_sent_total":                  {"backend": "fcm"},
		"lockers_push_send_duration_seconds_count": {"backend": "fcm", "result": "accepted"},
		"lockers_delivery_accepted_sum":            {"queue": store.KindDelivery},
		"lockers_session_streams_opened_total":     {},
		"lockers_session_events_preopen_total":     nil, // optional: only on a race
		"lockers_session_inbox_saves_sum":          {},
		"lockers_session_inbox_deletes_sum":        nil,
		"lockers_push_registrations_total":         nil, // no RegisterSession call in this flow
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("exposition:\n%s", m.Text())
		}
	})
	testkit.Eventually(t, "Kotlin-compatible series", func() bool {
		res, err := http.Get(srv.URL + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		samples := parseExposition(t, res.Body)
	next:
		for name, labels := range want {
			if labels == nil {
				continue
			}
			for _, s := range samples {
				if s.name != name || s.value <= 0 {
					continue
				}
				ok := true
				for k, v := range labels {
					ok = ok && s.labels[k] == v
				}
				if ok {
					continue next
				}
			}
			return false
		}
		return true
	})
}
