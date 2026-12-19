package push

import (
	"context"
	"crypto/sha256"
	"testing"

	"google.golang.org/protobuf/proto"

	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

func protoMarshal(m proto.Message) ([]byte, error) { return proto.Marshal(m) }

func sha256Sum(b []byte) []byte { s := sha256.Sum256(b); return s[:] }

func mustReg(t *testing.T, r store.PushRegistration) *pushv1.PushRegistration {
	t.Helper()
	out := new(pushv1.PushRegistration)
	if err := proto.Unmarshal(r.Registration, out); err != nil {
		t.Fatal(err)
	}
	return out
}

func statsOf(t *testing.T, e *env) *pushv1.GetQueueStatsResponse { return statsOfEnv(t, e) }

func statsOfEnv(t *testing.T, e *env) *pushv1.GetQueueStatsResponse {
	t.Helper()
	r, err := e.svc.Admin().GetQueueStats(context.Background(), &pushv1.GetQueueStatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return r
}
