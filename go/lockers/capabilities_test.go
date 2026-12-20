package lockers_test

import (
	"bytes"
	"io"
	"net/http"
	"testing"

	"google.golang.org/protobuf/proto"

	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/lockers"
	"github.com/latenighthack/lockers/go/lockerstest"
)

const capsPath = "/api/com.latenighthack.lockers.room.v1.Room/Capabilities"

func post(t *testing.T, url string, body []byte, hdr map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

// Mirrors the Kotlin RoomServiceImpl.capabilities defaults (outbox enabled,
// default store, LOCKERS_MAX_LOCKER_BYTES = 1 MiB).
func TestCapabilitiesOverHTTP(t *testing.T) {
	s := lockerstest.Start(t)
	resp, body := post(t, s.URL+capsPath, nil, nil) // empty body == CapabilitiesRequest{}
	if resp.StatusCode != 200 || resp.Header.Get("grpc-status") != "0" {
		t.Fatalf("status %d grpc-status %q body %q", resp.StatusCode, resp.Header.Get("grpc-status"), body)
	}
	var got roomv1.CapabilitiesResponse
	if err := proto.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	want := &roomv1.CapabilitiesResponse{
		SubscriptionRevisions: true, AuthorityV2: true, DeleteReceipts: true, SnapshotPaging: true,
		WriteOutcomes: true, SubscribeAndSnapshot: true, GetLockers: true, PostLockerChanges: true,
		WriteReceipts: true, MaxBatchItems: 64, MaxBatchBytes: 1 << 20, WatchChallengeVersion: 1,
	}
	if !proto.Equal(&got, want) {
		t.Fatalf("got %v want %v", &got, want)
	}
}

func TestCapabilitiesConfig(t *testing.T) {
	s := lockerstest.Start(t, lockerstest.WithConfig(func(c *lockers.Config) {
		c.DisableDeliveryOutbox = true
		c.Limits.MaxLockerPayloadBytes = 16 << 20
	}))
	_, body := post(t, s.URL+capsPath, nil, nil)
	var got roomv1.CapabilitiesResponse
	if err := proto.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.SubscribeAndSnapshot || got.PostLockerChanges || got.WriteReceipts {
		t.Fatalf("outbox flags should be off: %v", &got)
	}
	if got.MaxBatchBytes != 8<<20 { // min(8 MiB, payload cap)
		t.Fatalf("MaxBatchBytes = %d", got.MaxBatchBytes)
	}
}

func TestRouting(t *testing.T) {
	s := lockerstest.Start(t)
	// Room is served once storage is open: an empty GetLockers is INVALID_ARGUMENT.
	resp, _ := post(t, s.URL+"/api/com.latenighthack.lockers.room.v1.Room/GetLockers", nil, nil)
	if resp.Header.Get("grpc-status") != "3" {
		t.Fatalf("want INVALID_ARGUMENT(3), got %v %v", resp.StatusCode, resp.Header)
	}
	if r, _ := http.Get(s.URL + "/api/nope.Nope/X"); r.StatusCode != 404 {
		t.Fatalf("unknown route: %d", r.StatusCode)
	}
	// Admin and peer services are not on the public listener.
	if r, _ := post(t, s.URL+"/api/com.latenighthack.lockers.cluster.v1.Cluster/GetTopology", nil, nil); r.StatusCode != 404 {
		t.Fatalf("cluster on public: %d", r.StatusCode)
	}
	for _, p := range []string{"/healthz", "/readyz"} {
		if r, _ := http.Get(s.URL + p); r.StatusCode != 200 {
			t.Fatalf("%s: %d", p, r.StatusCode)
		}
	}
}

func TestPrivilegedAuth(t *testing.T) {
	s := lockerstest.Start(t)
	adminURL := s.PrivilegedURL + "/api/com.latenighthack.lockers.push.v1.PushAdmin/"
	grpcStatus := func(r *http.Response) string { return r.Header.Get("grpc-status") }
	r, _ := post(t, s.PrivilegedURL+capsPath, nil, nil)
	if grpcStatus(r) != "16" {
		t.Fatalf("peer route without token: %v", r.Header)
	}
	r, _ = post(t, s.PrivilegedURL+capsPath, nil, map[string]string{lockers.PeerTokenHeader: s.PeerToken})
	if r.StatusCode != 200 {
		t.Fatalf("peer route with token: %d", r.StatusCode)
	}
	// An admin token must not open peer routes, nor the reverse.
	r, _ = post(t, s.PrivilegedURL+capsPath, nil, map[string]string{lockers.AdminTokenHeader: s.AdminToken})
	if grpcStatus(r) != "16" {
		t.Fatalf("admin token on peer route: %v", r.Header)
	}
	r, _ = post(t, adminURL+"Nope", nil, map[string]string{lockers.AdminTokenHeader: s.AdminToken})
	if r.StatusCode != 404 { // authenticated route lookup happens first; unknown method is 404
		t.Fatalf("unknown admin method: %d", r.StatusCode)
	}
}
