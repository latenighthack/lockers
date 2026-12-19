package signing

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"google.golang.org/protobuf/proto"

	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
)

// TestOwnerReadFixtures checks docs/protocol/owner-read-v1.json, produced by
// the Kotlin connector encoder (server OwnerReadFixturesTest): preimages,
// attestation verification and the ktbuf encoding of the unsigned requests
// (what the session proof digests) all agree byte for byte.
func TestOwnerReadFixtures(t *testing.T) {
	raw, err := os.ReadFile("../../../docs/protocol/owner-read-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Domain    string `json:"domain"`
		Whole     int32  `json:"whole_room_keyspace"`
		Preimages []struct {
			Name                             string
			Room, SessionID, Nonce, Preimage string
			Keyspace                         int32
		} `json:"preimages"`
		Attestations []struct {
			Name                           string
			PublicKey, Preimage, Signature string
			Valid                          bool
		} `json:"attestations"`
		Requests []struct {
			Operation, Type, UnsignedRequest, RequestDigest string
		} `json:"requests"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	var loose struct {
		Preimages []map[string]any `json:"preimages"`
		Attest    []map[string]any `json:"attestations"`
		Requests  []map[string]any `json:"requests"`
	}
	if err := json.Unmarshal(raw, &loose); err != nil {
		t.Fatal(err)
	}
	h := func(m map[string]any, k string) []byte {
		b, err := hex.DecodeString(m[k].(string))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if f.Domain != DomainOwnerRead || f.Whole != OwnerReadWholeRoom {
		t.Fatalf("domain %q whole %d", f.Domain, f.Whole)
	}
	if len(loose.Preimages) == 0 || len(loose.Attest) == 0 || len(loose.Requests) == 0 {
		t.Fatal("empty fixture")
	}
	for _, p := range loose.Preimages {
		got := OwnerReadContext(h(p, "room"), int32(p["keyspace"].(float64)), h(p, "session_id"), h(p, "nonce"))
		if !bytes.Equal(got, h(p, "preimage")) {
			t.Errorf("preimage %s:\n go     %x\n kotlin %x", p["name"], got, h(p, "preimage"))
		}
	}
	for _, a := range loose.Attest {
		if got := VerifyP256(h(a, "public_key"), h(a, "preimage"), h(a, "signature")); got != a["valid"].(bool) {
			t.Errorf("attestation %s: verify = %v", a["name"], got)
		}
	}
	for _, r := range loose.Requests {
		wire := h(r, "unsigned_request")
		var msg proto.Message
		switch r["type"] {
		case "GetLockerRequest":
			msg = &roomv1.GetLockerRequest{}
		case "GetLockersRequest":
			msg = &roomv1.GetLockersRequest{}
		case "GetAllLockersRequest":
			msg = &roomv1.GetAllLockersRequest{}
		case "SubscriptionRequest":
			msg = &roomv1.SubscriptionRequest{}
		case "SubscribeAndSnapshotRequest":
			msg = &roomv1.SubscribeAndSnapshotRequest{}
		default:
			t.Fatalf("type %v", r["type"])
		}
		if err := proto.Unmarshal(wire, msg); err != nil {
			t.Fatal(err)
		}
		// The server re-encodes the decoded protobuf-go message.
		goWire, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := DecodeProofRequest(r["operation"].(string), goWire)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(pr.EncodedRequest, wire) {
			t.Errorf("%s (%s): canonical encoding\n go     %x\n kotlin %x", r["type"], r["operation"], pr.EncodedRequest, wire)
		}
		if pr.SessionID == nil {
			t.Errorf("%s: session id not found", r["type"])
		}
	}
}
