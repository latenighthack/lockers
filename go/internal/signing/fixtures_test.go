package signing

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// Fixtures are produced by Kotlin: signing-v1.json by api SigningGoldenTest and
// signing-v1-cases.json by server GoSigningFixturesTest.
var protocolDir = filepath.Join("..", "..", "..", "docs", "protocol")

func load(t *testing.T, name string, v any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(protocolDir, name))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatalf("decode fixture %s: %v", name, err)
	}
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

type jsonScope struct {
	Kind     int32  `json:"kind"`
	Keyspace *int64 `json:"keyspace"`
	Locker   string `json:"locker"`
}

func (s *jsonScope) scope(t *testing.T) *Scope {
	if s == nil {
		return nil
	}
	out := &Scope{Kind: s.Kind, LockerRaw: unhex(t, s.Locker)}
	if s.Keyspace != nil {
		out.Keyspace = *s.Keyspace
	}
	return out
}

type jsonLocker struct {
	Raw      string `json:"raw"`
	Keyspace *int64 `json:"keyspace"`
}

func (l jsonLocker) id(t *testing.T) LockerID {
	out := LockerID{Raw: unhex(t, l.Raw)}
	if l.Keyspace != nil {
		out.Keyspace = *l.Keyspace
	}
	return out
}

type jsonSig struct {
	Version   int32   `json:"version"`
	Bytes     string  `json:"bytes"`
	PublicKey *string `json:"publicKey"`
}

func (s *jsonSig) sig(t *testing.T) *Signature {
	if s == nil {
		return nil
	}
	if s.PublicKey != nil {
		return NewSignature(unhex(t, s.Bytes), s.Version, unhex(t, *s.PublicKey), true)
	}
	return NewSignature(unhex(t, s.Bytes), s.Version, nil, false)
}

func TestLegacyGoldenPreimages(t *testing.T) {
	var g struct {
		RoomHex, LockerHex, ContentHashHex, NewPublicKeyHex string
		Keyspace, Version                                   int64
		Preimages                                           map[string]string
	}
	load(t, "signing-v1.json", &g)
	room, locker := unhex(t, g.RoomHex), LockerID{Raw: unhex(t, g.LockerHex), Keyspace: g.Keyspace}
	scope := Scope{Kind: ScopeRoom}
	got := map[string][]byte{
		"write":   WriteContext(room, locker, g.Version, unhex(t, g.ContentHashHex)),
		"ratchet": RatchetContext(room, locker, g.Version, unhex(t, g.NewPublicKeyHex)),
		"grant":   GrantContext(room, scope, unhex(t, g.NewPublicKeyHex)),
		"unlock":  UnlockContext(room, scope),
	}
	for name, want := range g.Preimages {
		if hex.EncodeToString(got[name]) != want {
			t.Errorf("%s preimage:\n got %x\nwant %s", name, got[name], want)
		}
	}
}

type cases struct {
	Preimages []struct {
		Fn               string     `json:"fn"`
		Room             string     `json:"room"`
		Locker           jsonLocker `json:"locker"`
		Scope            *jsonScope `json:"scope"`
		Version          int64      `json:"version"`
		ParentVersion    int64      `json:"parentVersion"`
		LockVersion      int64      `json:"lockVersion"`
		AuthorityVersion int64      `json:"authorityVersion"`
		ScopeVersion     int64      `json:"scopeVersion"`
		ContentHash      string     `json:"contentHash"`
		NewPublicKey     string     `json:"newPublicKey"`
		ChildPublicKey   string     `json:"childPublicKey"`
		NotificationWire *string    `json:"notificationWire"`
		SharedKeysWire   []string   `json:"sharedKeysWire"`
		Operation        string     `json:"operation"`
		SessionID        string     `json:"sessionId"`
		RequestDigest    string     `json:"requestDigest"`
		IssuedAtMs       int64      `json:"issuedAtMs"`
		Nonce            string     `json:"nonce"`
		Hex              string     `json:"hex"`
	} `json:"preimages"`
	Canonical []struct {
		Message string  `json:"message"`
		Input   string  `json:"input"`
		Output  *string `json:"output"`
	} `json:"canonical"`
	Verify []struct {
		Name      string `json:"name"`
		PublicKey string `json:"publicKey"`
		Message   string `json:"message"`
		Signature string `json:"signature"`
		OK        bool   `json:"ok"`   // ktcrypto (Kotlin server)
		GoOK      bool   `json:"goOk"` // Go server: also rejects high-S
	} `json:"verify"`
	PublicKeys []struct {
		Hex   string `json:"hex"`
		Valid bool   `json:"valid"`
		Shape bool   `json:"shape"`
	} `json:"publicKeys"`
	Rooms []struct {
		Hex          string  `json:"hex"`
		Valid        bool    `json:"valid"`
		AuthorityKey *string `json:"authorityKey"`
	} `json:"rooms"`
	SignatureShapes []struct {
		Wire     *string `json:"wire"`
		Required bool    `json:"required"`
		Shape    bool    `json:"shape"`
		Valid    bool    `json:"valid"`
	} `json:"signatureShapes"`
	LockScenarios []struct {
		Name  string     `json:"name"`
		Room  string     `json:"room"`
		Steps []lockStep `json:"steps"`
	} `json:"lockScenarios"`
	ProofRequests []struct {
		Operation string `json:"operation"`
		Variant   string `json:"variant"`
		Now       int64  `json:"now"`
		PublicKey string `json:"publicKey"`
		Wire      string `json:"wire"`
		Decoded   *struct {
			EncodedRequest string  `json:"encodedRequest"`
			SessionID      *string `json:"sessionId"`
			Proof          *string `json:"proof"`
		} `json:"decoded"`
		Outcome string `json:"outcome"`
	} `json:"proofRequests"`
	SessionScenarios []struct {
		Name                           string        `json:"name"`
		MaxOutstandingProofs           int64         `json:"maxOutstandingProofs"`
		MaxOutstandingProofsPerSession int64         `json:"maxOutstandingProofsPerSession"`
		Steps                          []sessionStep `json:"steps"`
	} `json:"sessionScenarios"`
	WatchChallenge struct {
		Domain    string `json:"domain"`
		Version   int32  `json:"version"`
		SessionID string `json:"sessionId"`
		Material  string `json:"material"`
		PublicKey string `json:"publicKey"`
		Preimage  string `json:"preimage"`
		Cases     []struct {
			Name      string `json:"name"`
			Signature string `json:"signature"`
			RawOK     bool   `json:"rawOk"`
			V1OK      bool   `json:"v1Ok"`
		} `json:"cases"`
	} `json:"watchChallenge"`
}

type lockSnapshot struct {
	Kind        int64      `json:"kind"`
	Keyspace    int64      `json:"keyspace"`
	Locker      string     `json:"locker"`
	Version     int64      `json:"version"`
	Locked      bool       `json:"locked"`
	Scope       *jsonScope `json:"scope"`
	PublicKey   *string    `json:"publicKey"`
	LockVersion int64      `json:"lockVersion"`
	Chain       []string   `json:"chain"`
	RatchetKeys []string   `json:"ratchetKeys"`
}

type lockStep struct {
	Op                string          `json:"op"`
	Note              string          `json:"note"`
	Scope             *jsonScope      `json:"scope"`
	PublicKey         *string         `json:"publicKey"`
	Signature         *jsonSig        `json:"signature"`
	AuthorityVersion  int64           `json:"authorityVersion"`
	ScopeVersion      int64           `json:"scopeVersion"`
	ParentLockVersion int64           `json:"parentLockVersion"`
	Locker            json.RawMessage `json:"locker"`
	ParentVersion     int64           `json:"parentVersion"`
	ContentHash       string          `json:"contentHash"`
	NotificationWire  *string         `json:"notificationWire"`
	NewPublicKey      *string         `json:"newPublicKey"`
	SharedKeysWire    []string        `json:"sharedKeysWire"`
	Kind              int64           `json:"kind"`
	Keyspace          int64           `json:"keyspace"`
	Version           int64           `json:"version"`
	Locked            bool            `json:"locked"`
	LockVersion       int64           `json:"lockVersion"`
	Outcome           string          `json:"outcome"`
	GoOutcome         *string         `json:"goOutcome"` // set where the Go server deliberately differs
	Locks             []lockSnapshot  `json:"locks"`
}

func (s *lockStep) locker(t *testing.T) LockerID {
	var l jsonLocker
	if err := json.Unmarshal(s.Locker, &l); err != nil {
		t.Fatalf("locker: %v", err)
	}
	return l.id(t)
}

func (s *lockStep) seedLocker(t *testing.T) []byte {
	var h string
	if err := json.Unmarshal(s.Locker, &h); err != nil {
		t.Fatalf("seed locker: %v", err)
	}
	return unhex(t, h)
}

func loadCases(t *testing.T) *cases {
	t.Helper()
	var c cases
	raw, err := os.ReadFile(filepath.Join(protocolDir, "signing-v1-cases.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	return &c
}

func TestKotlinPreimages(t *testing.T) {
	c := loadCases(t)
	if len(c.Preimages) == 0 {
		t.Fatal("no preimage cases")
	}
	for i, p := range c.Preimages {
		room := unhex(t, p.Room)
		var got []byte
		switch p.Fn {
		case "write1":
			got = WriteContext(room, p.Locker.id(t), p.Version, unhex(t, p.ContentHash))
		case "ratchet1":
			got = RatchetContext(room, p.Locker.id(t), p.Version, unhex(t, p.NewPublicKey))
		case "grant1":
			got = GrantContext(room, *p.Scope.scope(t), unhex(t, p.ChildPublicKey))
		case "unlock1":
			got = UnlockContext(room, *p.Scope.scope(t))
		case "grant2":
			got = GrantContextV2(room, *p.Scope.scope(t), unhex(t, p.ChildPublicKey), p.AuthorityVersion, p.ScopeVersion)
		case "unlock2":
			got = UnlockContextV2(room, *p.Scope.scope(t), p.LockVersion)
		case "write2":
			var notification []byte
			if p.NotificationWire != nil {
				n, err := ParseNotification(unhex(t, *p.NotificationWire))
				if err != nil {
					t.Fatalf("case %d: notification: %v", i, err)
				}
				notification = n.Encoded
			}
			got = WriteContextV2(room, p.Locker.id(t), p.ParentVersion, p.LockVersion, unhex(t, p.ContentHash), notification)
		case "ratchet2":
			var keys [][]byte
			for _, w := range p.SharedKeysWire {
				k, err := ParseSharedKey(unhex(t, w))
				if err != nil {
					t.Fatalf("case %d: shared key: %v", i, err)
				}
				keys = append(keys, k.Encoded)
			}
			got = RatchetContextV2(room, p.Locker.id(t), p.ParentVersion, p.LockVersion, unhex(t, p.NewPublicKey), keys)
		case "session":
			got = SessionContext(p.Operation, unhex(t, p.SessionID), unhex(t, p.RequestDigest), p.IssuedAtMs, unhex(t, p.Nonce))
		default:
			t.Fatalf("unknown fn %q", p.Fn)
		}
		if hex.EncodeToString(got) != p.Hex {
			t.Errorf("case %d (%s):\n got %x\nwant %s", i, p.Fn, got, p.Hex)
		}
	}
}

func TestKotlinCanonicalEncodings(t *testing.T) {
	descs := map[string]*msgDesc{"Notification": descNotification, "SharedKey": descSharedKey, "Signature": descSignature,
		"SessionProof": descSessionProof, "SessionId": descRawValue}
	for _, c := range loadCases(t).Canonical {
		got, err := canonical(descs[c.Message], unhex(t, c.Input))
		switch {
		case c.Output == nil && err == nil:
			t.Errorf("%s %s: Kotlin rejects, Go produced %x", c.Message, c.Input, got)
		case c.Output != nil && err != nil:
			t.Errorf("%s %s: Kotlin produced %s, Go rejected: %v", c.Message, c.Input, *c.Output, err)
		case c.Output != nil && hex.EncodeToString(got) != *c.Output:
			t.Errorf("%s %s:\n got %x\nwant %s", c.Message, c.Input, got, *c.Output)
		}
		if err == nil {
			again, err := canonical(descs[c.Message], got)
			if err != nil || !bytes.Equal(again, got) {
				t.Errorf("%s %s: re-encoding is not a fixed point", c.Message, c.Input)
			}
		}
	}
}

func TestKotlinVerifyCases(t *testing.T) {
	for _, c := range loadCases(t).Verify {
		if got := VerifyP256(unhex(t, c.PublicKey), unhex(t, c.Message), unhex(t, c.Signature)); got != c.GoOK {
			t.Errorf("%s: got %v want %v (Kotlin %v)", c.Name, got, c.GoOK, c.OK)
		}
	}
}

func TestKotlinValidation(t *testing.T) {
	c := loadCases(t)
	for _, k := range c.PublicKeys {
		raw := unhex(t, k.Hex)
		if ValidPublicKey(raw) != k.Valid || KeyShape(raw) != k.Shape {
			t.Errorf("public key %s: valid=%v shape=%v, want %v %v", k.Hex, ValidPublicKey(raw), KeyShape(raw), k.Valid, k.Shape)
		}
	}
	for _, r := range c.Rooms {
		raw := unhex(t, r.Hex)
		key := RoomAuthorityKey(raw)
		if ValidRoom(raw) != r.Valid || (key == nil) != (r.AuthorityKey == nil) ||
			(key != nil && hex.EncodeToString(key) != *r.AuthorityKey) {
			t.Errorf("room %s: valid=%v key=%x, want %v %v", r.Hex, ValidRoom(raw), key, r.Valid, r.AuthorityKey)
		}
	}
	for _, s := range c.SignatureShapes {
		var sig *Signature
		if s.Wire != nil {
			var err error
			if sig, err = ParseSignature(unhex(t, *s.Wire)); err != nil {
				t.Fatalf("signature %s: %v", *s.Wire, err)
			}
		}
		if SignatureShape(sig, s.Required) != s.Shape || ValidSignature(sig, s.Required) != s.Valid {
			t.Errorf("signature %v required=%v: shape=%v valid=%v, want %v %v", s.Wire, s.Required,
				SignatureShape(sig, s.Required), ValidSignature(sig, s.Required), s.Shape, s.Valid)
		}
	}
}

// memLockStore is a map-backed LockStore for replaying Kotlin scenarios.
type memLockStore struct{ rows map[string]Lock }

func lockKey(kind, keyspace int64, locker []byte) string {
	return fmt.Sprintf("%d/%d/%x", kind, keyspace, locker)
}

func (m *memLockStore) GetLock(_ context.Context, _ []byte, kind, keyspace int64, locker []byte) (*Lock, error) {
	if l, ok := m.rows[lockKey(kind, keyspace, locker)]; ok {
		return &l, nil
	}
	return nil, nil
}

func (m *memLockStore) AllLocksInRoom(context.Context, []byte) ([]Lock, error) {
	out := make([]Lock, 0, len(m.rows))
	for _, l := range m.rows {
		out = append(out, l)
	}
	return out, nil
}

func (m *memLockStore) SaveLock(_ context.Context, _ []byte, l Lock) error {
	m.rows[lockKey(l.Kind, l.Keyspace, l.LockerRaw)] = l
	return nil
}

func (m *memLockStore) snapshot() []lockSnapshot {
	locks := make([]Lock, 0, len(m.rows))
	for _, l := range m.rows {
		locks = append(locks, l)
	}
	sort.Slice(locks, func(i, j int) bool {
		a, b := locks[i], locks[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.Keyspace != b.Keyspace {
			return a.Keyspace < b.Keyspace
		}
		return hex.EncodeToString(a.LockerRaw) < hex.EncodeToString(b.LockerRaw)
	})
	out := []lockSnapshot{}
	for _, l := range locks {
		s := lockSnapshot{Kind: l.Kind, Keyspace: l.Keyspace, Locker: hex.EncodeToString(l.LockerRaw), Version: l.Version,
			Locked: l.State.Locked, LockVersion: l.State.LockVersion, Chain: []string{}, RatchetKeys: []string{}}
		if l.State.Scope != nil {
			ks := l.State.Scope.Keyspace
			s.Scope = &jsonScope{Kind: l.State.Scope.Kind, Keyspace: &ks, Locker: hex.EncodeToString(l.State.Scope.LockerRaw)}
		}
		if l.State.HasPublicKey {
			pk := hex.EncodeToString(l.State.PublicKey)
			s.PublicKey = &pk
		}
		for _, g := range l.State.Chain {
			s.Chain = append(s.Chain, hex.EncodeToString(g.PublicKey))
		}
		for _, k := range l.State.RatchetKeys {
			s.RatchetKeys = append(s.RatchetKeys, hex.EncodeToString(k.Encoded))
		}
		out = append(out, s)
	}
	return out
}

func normalizeSnapshots(in []lockSnapshot) string {
	for i := range in {
		if in[i].Scope != nil && in[i].Scope.Keyspace == nil {
			zero := int64(0)
			in[i].Scope.Keyspace = &zero
		}
		if in[i].Chain == nil {
			in[i].Chain = []string{}
		}
		if in[i].RatchetKeys == nil {
			in[i].RatchetKeys = []string{}
		}
	}
	b, _ := json.Marshal(in)
	return string(b)
}

func TestKotlinLockScenarios(t *testing.T) {
	ctx := context.Background()
	for _, sc := range loadCases(t).LockScenarios {
		t.Run(sc.Name, func(t *testing.T) {
			store := &memLockStore{rows: map[string]Lock{}}
			v := &LockVerifier{Store: store}
			room := unhex(t, sc.Room)
			for i, st := range sc.Steps {
				var got string
				switch st.Op {
				case "seed":
					l := Lock{Kind: st.Kind, Keyspace: st.Keyspace, LockerRaw: st.seedLocker(t), Version: st.Version,
						State: LockState{Locked: st.Locked, Scope: st.Scope.scope(t), LockVersion: st.LockVersion}}
					if st.PublicKey != nil {
						l.State.HasPublicKey, l.State.PublicKey = true, unhex(t, *st.PublicKey)
					}
					_ = store.SaveLock(ctx, room, l)
				case "lock":
					grant := LockGrant{Scope: st.Scope.scope(t), HasPublicKey: true, PublicKey: unhex(t, *st.PublicKey),
						ParentSignature: st.Signature.sig(t), AuthorityVersion: st.AuthorityVersion, ScopeVersion: st.ScopeVersion}
					out, err := v.ApplyLock(ctx, room, grant, st.ParentLockVersion)
					if err != nil {
						t.Fatalf("step %d: %v", i, err)
					}
					got = out.Result.String()
				case "unlock":
					out, err := v.ApplyUnlock(ctx, room, st.Scope.scope(t), st.Signature.sig(t), st.ParentLockVersion)
					if err != nil {
						t.Fatalf("step %d: %v", i, err)
					}
					got = out.String()
				case "write":
					id := st.locker(t)
					lock, err := v.ResolveEffective(ctx, room, id.Keyspace, id.Raw)
					if err != nil {
						t.Fatal(err)
					}
					var n *Notification
					if st.NotificationWire != nil {
						if n, err = ParseNotification(unhex(t, *st.NotificationWire)); err != nil {
							t.Fatal(err)
						}
					}
					got = "Open"
					if lock != nil {
						got = VerifyWrite(lock, room, id, st.ParentVersion, unhex(t, st.ContentHash), st.Signature.sig(t), n).String()
					}
				case "ratchet":
					id := st.locker(t)
					lock, err := v.ResolveEffective(ctx, room, id.Keyspace, id.Raw)
					if err != nil {
						t.Fatal(err)
					}
					r := Ratchet{Signature: st.Signature.sig(t), NewSharedKeys: []SharedKey{}}
					if st.NewPublicKey != nil {
						r.NewPublicKey = unhex(t, *st.NewPublicKey)
					}
					for _, w := range st.SharedKeysWire {
						k, err := ParseSharedKey(unhex(t, w))
						if err != nil {
							t.Fatal(err)
						}
						r.NewSharedKeys = append(r.NewSharedKeys, k)
					}
					got = "Open"
					if lock != nil {
						out, err := v.ApplyRatchet(ctx, lock, room, id, st.ParentVersion, r)
						if err != nil {
							t.Fatal(err)
						}
						got = map[bool]string{true: "Ok", false: "Invalid"}[out.OK]
					}
				default:
					t.Fatalf("unknown op %q", st.Op)
				}
				want := st.Outcome
				if st.GoOutcome != nil {
					want = *st.GoOutcome
				}
				if st.Op != "seed" && got != want {
					t.Errorf("step %d %s %q: got %s want %s (Kotlin %s)", i, st.Op, st.Note, got, want, st.Outcome)
				}
				if g, w := normalizeSnapshots(store.snapshot()), normalizeSnapshots(st.Locks); g != w {
					t.Errorf("step %d %s %q: lock rows differ\n got %s\nwant %s", i, st.Op, st.Note, g, w)
				}
			}
		})
	}
}

type sessionStep struct {
	Op            string  `json:"op"`
	Note          string  `json:"note"`
	SessionID     string  `json:"sessionId"`
	PublicKey     string  `json:"publicKey"`
	Now           int64   `json:"now"`
	Operation     string  `json:"operation"`
	SessionIDWire *string `json:"sessionIdWire"`
	ProofWire     *string `json:"proofWire"`
	Request       string  `json:"request"`
	Outcome       string  `json:"outcome"`
}

type usedProof struct {
	owner   string
	expires int64
}

// memProofStore mirrors the Kotlin in-memory session, revocation and replay tables.
type memProofStore struct {
	sessions, revoked map[string][]byte
	used              map[[32]byte]usedProof
}

func (m *memProofStore) AuthorizedKey(_ context.Context, sid []byte) ([]byte, error) {
	return m.sessions[string(sid)], nil
}

func (m *memProofStore) RevokedKey(_ context.Context, sid []byte) ([]byte, error) {
	return m.revoked[string(sid)], nil
}

func (m *memProofStore) ProofUsed(_ context.Context, id [32]byte) (bool, error) {
	_, ok := m.used[id]
	return ok, nil
}

func (m *memProofStore) PruneExpired(_ context.Context, now int64) error {
	for id, u := range m.used {
		if u.expires < now {
			delete(m.used, id)
		}
	}
	return nil
}

func (m *memProofStore) ProofCounts(_ context.Context, sid []byte) (int64, int64, int64, error) {
	var per int64
	for _, u := range m.used {
		if u.owner == string(sid) {
			per++
		}
	}
	return int64(len(m.used)), int64(len(m.used)), per, nil
}

func (m *memProofStore) RecordProof(_ context.Context, id [32]byte, sid []byte, expires int64) error {
	m.used[id] = usedProof{string(sid), expires}
	return nil
}

func TestKotlinSessionScenarios(t *testing.T) {
	ctx := context.Background()
	for _, sc := range loadCases(t).SessionScenarios {
		t.Run(sc.Name, func(t *testing.T) {
			store := &memProofStore{sessions: map[string][]byte{}, revoked: map[string][]byte{}, used: map[[32]byte]usedProof{}}
			limits := ProofLimits{sc.MaxOutstandingProofs, sc.MaxOutstandingProofsPerSession}
			for i, st := range sc.Steps {
				switch st.Op {
				case "register":
					store.sessions[string(unhex(t, st.SessionID))] = unhex(t, st.PublicKey)
				case "destroy":
					sid := string(unhex(t, st.SessionID))
					if key := store.sessions[sid]; ValidPublicKey(key) {
						store.revoked[sid] = key
					}
					delete(store.sessions, sid)
				case "authorize":
					req := ProofRequest{Operation: st.Operation, EncodedRequest: unhex(t, st.Request)}
					var err error
					if st.SessionIDWire != nil {
						if req.SessionID, err = ParseSessionID(unhex(t, *st.SessionIDWire)); err != nil {
							t.Fatal(err)
						}
					}
					if st.ProofWire != nil {
						if req.Proof, err = ParseSessionProof(unhex(t, *st.ProofWire)); err != nil {
							t.Fatal(err)
						}
					}
					decision, err := Authorize(ctx, store, req, st.Now, limits)
					got := map[bool]string{true: "accepted", false: "rejected"}[decision.Accepted]
					if err == ErrProofCapacityExhausted {
						got = "RESOURCE_EXHAUSTED"
					} else if err != nil {
						t.Fatal(err)
					}
					if got != st.Outcome {
						t.Errorf("step %d %q: got %s want %s", i, st.Note, got, st.Outcome)
					}
				default:
					t.Fatalf("unknown op %q", st.Op)
				}
			}
		})
	}
}

func TestKotlinProofRequests(t *testing.T) {
	ctx := context.Background()
	for i, c := range loadCases(t).ProofRequests {
		req, err := DecodeProofRequest(c.Operation, unhex(t, c.Wire))
		if c.Decoded == nil {
			if err == nil {
				t.Errorf("case %d %s: Kotlin rejects the encoding, Go decoded it", i, c.Operation)
			}
			continue
		}
		if err != nil {
			t.Fatalf("case %d %s: %v", i, c.Operation, err)
		}
		if got := hex.EncodeToString(req.EncodedRequest); got != c.Decoded.EncodedRequest {
			t.Errorf("case %d %s: request encoding\n got %s\nwant %s", i, c.Operation, got, c.Decoded.EncodedRequest)
		}
		if (req.SessionID == nil) != (c.Decoded.SessionID == nil) ||
			req.SessionID != nil && hex.EncodeToString(req.SessionID.Encoded) != *c.Decoded.SessionID {
			t.Errorf("case %d %s: session id %+v want %v", i, c.Operation, req.SessionID, c.Decoded.SessionID)
		}
		if req.Proof != nil {
			raw, _ := hex.DecodeString(*c.Decoded.Proof)
			if req.Proof.EncodedSize != len(raw) {
				t.Errorf("case %d %s: proof size %d want %d", i, c.Operation, req.Proof.EncodedSize, len(raw))
			}
		}
		store := &memProofStore{sessions: map[string][]byte{}, revoked: map[string][]byte{}, used: map[[32]byte]usedProof{}}
		if req.SessionID != nil && ValidIdentity(req.SessionID.Raw) {
			store.sessions[string(req.SessionID.Raw)] = unhex(t, c.PublicKey)
		}
		d, err := Authorize(ctx, store, req, c.Now, DefaultProofLimits)
		if err != nil {
			t.Fatal(err)
		}
		if got := map[bool]string{true: "accepted", false: "rejected"}[d.Accepted]; got != c.Outcome {
			t.Errorf("case %d %s %s: got %s want %s", i, c.Operation, c.Variant, got, c.Outcome)
		}
	}
}

// TestKotlinWatchChallenge checks the WatchSession Open challenge fixture: the
// version-1 preimage matches the connector's WatchChallengeSigning byte for byte,
// the Go server accepts exactly the cases marked v1Ok, and the raw (Kotlin server)
// check agrees with ktcrypto.
func TestKotlinWatchChallenge(t *testing.T) {
	wc := loadCases(t).WatchChallenge
	if wc.Domain != DomainWatchChallenge || wc.Version != WatchChallengeVersion || len(wc.Cases) == 0 {
		t.Fatalf("fixture header: %q v%d (%d cases)", wc.Domain, wc.Version, len(wc.Cases))
	}
	sid, material, key := unhex(t, wc.SessionID), unhex(t, wc.Material), unhex(t, wc.PublicKey)
	if got := WatchChallengeContext(sid, material); !bytes.Equal(got, unhex(t, wc.Preimage)) {
		t.Fatalf("preimage\n go     %x\n kotlin %s", got, wc.Preimage)
	}
	for _, c := range wc.Cases {
		sig := &Signature{Bytes: unhex(t, c.Signature)}
		if got := VerifySequenceSignature(key, sid, material, sig); got != c.V1OK {
			t.Errorf("%s: v1 got %v want %v", c.Name, got, c.V1OK)
		}
		// The raw check is ktcrypto plus Go's low-S rule.
		if got, want := VerifyRawSequenceSignature(key, material, sig), c.RawOK && IsLowS(sig.Bytes); got != want {
			t.Errorf("%s: raw got %v want %v", c.Name, got, want)
		}
	}
}
