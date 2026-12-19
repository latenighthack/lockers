package signing

import (
	"encoding/binary"
	"errors"
	"unicode/utf8"
)

// This file reproduces ktbuf 1.1.12's decode → re-encode ("toByteArray") for the few
// messages whose encoding is signed, hashed or size-limited by the verifiers:
// Notification (V2 write preimage), SharedKey (V2 ratchet preimage), SessionId (replay
// identity), Signature and SessionProof (size limits). The Kotlin server never signs or
// hashes received bytes directly: it decodes into generated classes and re-encodes, so
// Go must canonicalize the same way to verify the same bytes.
//
// ktbuf semantics reproduced here:
//   - a known field is decoded only when its wire type matches; otherwise the whole field
//     is kept as unknown;
//   - repeated occurrences: scalars/bytes/strings are last-wins, sub-messages merge;
//   - unknown fields are re-encoded with minimal varints (tags, values, lengths) and
//     appended after all known fields, in arrival order (merged sub-messages keep their
//     earlier unknown bytes first);
//   - known fields are emitted in declaration order and omitted when they hold the
//     proto3 default; present sub-messages are always emitted, even when empty;
//   - int32 values are truncated from the 64-bit varint and re-encoded sign-extended;
//   - strings must be valid UTF-8 (decodeToString(throwOnInvalidSequence = true));
//   - tags must fit in 32 bits, have a non-zero field number and wire type ≤ 5; a stray
//     end-group is an error; varints are at most 10 bytes with a final byte ≤ 1.

// ErrMalformed reports bytes that ktbuf would refuse to decode.
var ErrMalformed = errors.New("signing: malformed protobuf encoding")

const maxDecodeDepth = 64

type fieldKind int

const (
	kindBytes fieldKind = iota
	kindString
	kindInt32 // also enums: unknown values are kept and re-encoded sign-extended
	kindInt64
	kindBool
	kindMessage
)

type fieldDesc struct {
	num      uint64
	kind     fieldKind
	sub      *msgDesc
	oneof    int  // >0: member of that oneof group
	repeated bool // repeated message field
}

// msgDesc lists fields in .proto declaration order, which is ktbuf's emission order
// (not field-number order). ktbuf emits every oneof group before the other fields.
type msgDesc struct{ fields []fieldDesc }

func f(num uint64, kind fieldKind) fieldDesc { return fieldDesc{num: num, kind: kind} }

func fm(num uint64, sub *msgDesc) fieldDesc { return fieldDesc{num: num, kind: kindMessage, sub: sub} }

var (
	descEmpty        = &msgDesc{}
	descRawValue     = &msgDesc{fields: []fieldDesc{f(1, kindBytes)}} // KeyId, SessionId, RoomId, Payload, PublicKey
	descPush         = &msgDesc{fields: []fieldDesc{f(1, kindString), f(2, kindString)}}
	descNotification = &msgDesc{fields: []fieldDesc{fm(1, descPush), fm(2, descRawValue)}}
	descSharedKey    = &msgDesc{fields: []fieldDesc{fm(1, descRawValue), f(2, kindBytes)}}
	descSignature    = &msgDesc{fields: []fieldDesc{fm(1, descRawValue), f(2, kindBytes), f(3, kindInt32)}}
	descSessionProof = &msgDesc{fields: []fieldDesc{f(1, kindInt64), f(2, kindBytes), fm(3, descSignature)}}
	descKeyspace     = &msgDesc{fields: []fieldDesc{f(1, kindInt64)}}
	descLockerID     = &msgDesc{fields: []fieldDesc{f(1, kindBytes), fm(2, descKeyspace)}}
	descOwnerAttest  = &msgDesc{fields: []fieldDesc{fm(1, descSignature)}}

	descSubscriptionRequest = &msgDesc{fields: []fieldDesc{fm(20, descSessionProof), fm(1, descRawValue), fm(2, descRawValue),
		{num: 10, kind: kindMessage, sub: descEmpty, oneof: 1}, {num: 11, kind: kindMessage, sub: descEmpty, oneof: 1},
		f(3, kindInt64), fm(21, descOwnerAttest)}}
	descSnapshotRequest = &msgDesc{fields: []fieldDesc{fm(20, descSessionProof), fm(1, descRawValue), fm(2, descRawValue),
		{num: 3, kind: kindMessage, sub: descKeyspace, repeated: true}, f(10, kindInt32), f(11, kindBytes), f(4, kindInt64),
		fm(21, descOwnerAttest)}}
	// Owner-read unary requests (declaration order of room_service.proto).
	descGetLockerRequest = &msgDesc{fields: []fieldDesc{fm(1, descRawValue), fm(2, descLockerID), fm(3, descRawValue),
		fm(4, descSessionProof), fm(5, descOwnerAttest)}}
	descGetLockersRequest = &msgDesc{fields: []fieldDesc{fm(1, descRawValue),
		{num: 2, kind: kindMessage, sub: descLockerID, repeated: true}, fm(3, descRawValue), fm(4, descSessionProof),
		fm(5, descOwnerAttest)}}
	descGetAllLockersRequest = &msgDesc{fields: []fieldDesc{fm(1, descRawValue), fm(2, descKeyspace), f(10, kindInt32),
		f(11, kindBytes), fm(12, descRawValue), fm(13, descSessionProof), fm(14, descOwnerAttest)}}
	descPushRegistration = &msgDesc{fields: []fieldDesc{
		{num: 1, kind: kindMessage, oneof: 1, sub: &msgDesc{fields: []fieldDesc{f(1, kindBytes), f(2, kindString), f(3, kindBool)}}},
		{num: 2, kind: kindMessage, oneof: 1, sub: &msgDesc{fields: []fieldDesc{f(1, kindString)}}},
		{num: 3, kind: kindMessage, oneof: 1, sub: &msgDesc{fields: []fieldDesc{f(1, kindString), f(2, kindBytes), f(3, kindBytes)}}}}}
	descRegisterPushRequest   = &msgDesc{fields: []fieldDesc{f(3, kindInt64), fm(20, descSessionProof), fm(1, descRawValue), fm(2, descPushRegistration)}}
	descUnregisterPushRequest = &msgDesc{fields: []fieldDesc{f(3, kindInt64), fm(20, descSessionProof), fm(1, descRawValue), f(2, kindInt32)}}
	descDestroySessionRequest = &msgDesc{fields: []fieldDesc{fm(20, descSessionProof), fm(1, descRawValue), fm(2, descSignature)}}
)

type message struct {
	desc    *msgDesc
	bytes   map[uint64][]byte
	ints    map[uint64]int64
	msgs    map[uint64]*message
	lists   map[uint64][]*message
	oneofs  map[int]uint64 // group → field number currently set
	unknown []byte
}

func newMessage(d *msgDesc) *message {
	return &message{desc: d, bytes: map[uint64][]byte{}, ints: map[uint64]int64{}, msgs: map[uint64]*message{},
		lists: map[uint64][]*message{}, oneofs: map[int]uint64{}}
}

type reader struct {
	b   []byte
	pos int
}

func (r *reader) varint() (uint64, error) {
	var result uint64
	for i := 0; i < 10; i++ {
		if r.pos >= len(r.b) {
			return 0, ErrMalformed
		}
		c := r.b[r.pos]
		r.pos++
		if i == 9 && c > 1 {
			return 0, ErrMalformed
		}
		result |= uint64(c&0x7f) << (7 * i)
		if c&0x80 == 0 {
			return result, nil
		}
	}
	return 0, ErrMalformed
}

func (r *reader) tag() (num uint64, wire uint64, err error) {
	t, err := r.varint()
	if err != nil {
		return 0, 0, err
	}
	if t > 0xffffffff || t>>3 == 0 || t&7 > 5 {
		return 0, 0, ErrMalformed
	}
	return t >> 3, t & 7, nil
}

func (r *reader) length() ([]byte, error) {
	n, err := r.varint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)-r.pos) {
		return nil, ErrMalformed
	}
	v := r.b[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return v, nil
}

func (r *reader) fixed(n int) ([]byte, error) {
	if len(r.b)-r.pos < n {
		return nil, ErrMalformed
	}
	v := r.b[r.pos : r.pos+n]
	r.pos += n
	return v, nil
}

func appendVarint(out []byte, v uint64) []byte { return binary.AppendUvarint(out, v) }

func appendTag(out []byte, num, wire uint64) []byte { return appendVarint(out, num<<3|wire) }

// skipField re-encodes one unknown field (whose tag was just read) canonically.
func (r *reader) skipField(out []byte, num, wire uint64, depth, groupDepth int) ([]byte, error) {
	switch wire {
	case 0:
		v, err := r.varint()
		if err != nil {
			return nil, err
		}
		return appendVarint(appendTag(out, num, 0), v), nil
	case 1:
		v, err := r.fixed(8)
		if err != nil {
			return nil, err
		}
		return append(appendTag(out, num, 1), v...), nil
	case 5:
		v, err := r.fixed(4)
		if err != nil {
			return nil, err
		}
		return append(appendTag(out, num, 5), v...), nil
	case 2:
		v, err := r.length()
		if err != nil {
			return nil, err
		}
		return append(appendVarint(appendTag(out, num, 2), uint64(len(v))), v...), nil
	case 3:
		if depth+groupDepth >= maxDecodeDepth {
			return nil, ErrMalformed
		}
		out = appendTag(out, num, 3)
		for {
			if r.pos >= len(r.b) {
				return nil, ErrMalformed
			}
			n, w, err := r.tag()
			if err != nil {
				return nil, err
			}
			if w == 4 {
				if n != num {
					return nil, ErrMalformed
				}
				return appendTag(out, num, 4), nil
			}
			if out, err = r.skipField(out, n, w, depth, groupDepth+1); err != nil {
				return nil, err
			}
		}
	default:
		return nil, ErrMalformed
	}
}

func expectedWire(k fieldKind) uint64 {
	if k == kindInt32 || k == kindInt64 || k == kindBool {
		return 0
	}
	return 2
}

// decodeInto merges b into m (mergeFrom semantics).
func decodeInto(m *message, b []byte, depth int) error {
	r := &reader{b: b}
	for r.pos < len(r.b) {
		num, wire, err := r.tag()
		if err != nil {
			return err
		}
		if wire == 4 {
			return ErrMalformed
		}
		var field *fieldDesc
		for i := range m.desc.fields {
			if f := &m.desc.fields[i]; f.num == num && expectedWire(f.kind) == wire {
				field = f
			}
		}
		if field == nil {
			if m.unknown, err = r.skipField(m.unknown, num, wire, depth, 0); err != nil {
				return err
			}
			if m.unknown == nil {
				m.unknown = []byte{}
			}
			continue
		}
		switch field.kind {
		case kindInt32:
			v, err := r.varint()
			if err != nil {
				return err
			}
			m.ints[num] = int64(int32(uint32(v)))
		case kindInt64:
			v, err := r.varint()
			if err != nil {
				return err
			}
			m.ints[num] = int64(v)
		case kindBool:
			v, err := r.varint()
			if err != nil {
				return err
			}
			m.ints[num] = 0
			if v != 0 {
				m.ints[num] = 1
			}
		case kindBytes, kindString:
			v, err := r.length()
			if err != nil {
				return err
			}
			if field.kind == kindString && !utf8.Valid(v) {
				return ErrMalformed
			}
			m.bytes[num] = append([]byte{}, v...)
		case kindMessage:
			if depth >= maxDecodeDepth {
				return ErrMalformed
			}
			v, err := r.length()
			if err != nil {
				return err
			}
			if field.repeated {
				sub := newMessage(field.sub)
				if err := decodeInto(sub, v, depth+1); err != nil {
					return err
				}
				m.lists[num] = append(m.lists[num], sub)
				continue
			}
			// Setting a oneof member replaces the other members; the same member merges.
			if field.oneof > 0 && m.oneofs[field.oneof] != num {
				delete(m.msgs, m.oneofs[field.oneof])
			}
			sub := m.msgs[num]
			if sub == nil {
				sub = newMessage(field.sub)
			}
			if err := decodeInto(sub, v, depth+1); err != nil {
				return err
			}
			m.msgs[num] = sub
			if field.oneof > 0 {
				m.oneofs[field.oneof] = num
			}
		}
	}
	return nil
}

func decode(d *msgDesc, b []byte) (*message, error) {
	m := newMessage(d)
	if err := decodeInto(m, b, 0); err != nil {
		return nil, err
	}
	return m, nil
}

func appendMessage(out []byte, num uint64, sub *message) []byte {
	body := sub.encode(nil)
	return append(appendVarint(appendTag(out, num, 2), uint64(len(body))), body...)
}

func (m *message) encode(out []byte) []byte {
	for _, f := range m.desc.fields { // oneof groups first
		if f.oneof > 0 && m.oneofs[f.oneof] == f.num {
			out = appendMessage(out, f.num, m.msgs[f.num])
		}
	}
	for _, f := range m.desc.fields {
		if f.oneof > 0 {
			continue
		}
		if f.repeated {
			for _, sub := range m.lists[f.num] {
				out = appendMessage(out, f.num, sub)
			}
			continue
		}
		switch f.kind {
		case kindBytes, kindString:
			if v := m.bytes[f.num]; len(v) > 0 {
				out = append(appendVarint(appendTag(out, f.num, 2), uint64(len(v))), v...)
			}
		case kindInt32, kindInt64, kindBool:
			if v := m.ints[f.num]; v != 0 {
				out = appendVarint(appendTag(out, f.num, 0), uint64(v))
			}
		case kindMessage:
			if sub := m.msgs[f.num]; sub != nil {
				out = appendMessage(out, f.num, sub)
			}
		}
	}
	return append(out, m.unknown...)
}

func canonical(d *msgDesc, b []byte) ([]byte, error) {
	m, err := decode(d, b)
	if err != nil {
		return nil, err
	}
	return m.encode([]byte{}), nil
}

// Notification is a decoded common.v1.Notification.
type Notification struct {
	// Encoded is the ktbuf re-encoding: the bytes bound into WriteContextV2.
	Encoded []byte
	// TitleBytes and BodyBytes are the UTF-8 sizes of push.title and push.body.
	TitleBytes, BodyBytes int
}

// ParseNotification decodes Notification wire bytes as ktbuf does. To canonicalize a
// notification field that occurred several times in a request, pass the concatenation
// of every occurrence's payload (protobuf merge semantics).
func ParseNotification(wire []byte) (*Notification, error) {
	m, err := decode(descNotification, wire)
	if err != nil {
		return nil, err
	}
	n := &Notification{Encoded: m.encode([]byte{})}
	if push := m.msgs[1]; push != nil {
		n.TitleBytes, n.BodyBytes = len(push.bytes[1]), len(push.bytes[2])
	}
	return n, nil
}

// CanonicalNotification returns the ktbuf re-encoding of Notification wire bytes.
func CanonicalNotification(wire []byte) ([]byte, error) { return canonical(descNotification, wire) }

// SharedKey is a decoded common.v1.SharedKey.
type SharedKey struct {
	HasKeyID     bool
	KeyID        []byte
	EncryptedKey []byte
	// Encoded is the ktbuf re-encoding: the bytes bound into RatchetContextV2.
	Encoded []byte
}

// ParseSharedKey decodes SharedKey wire bytes as ktbuf does.
func ParseSharedKey(wire []byte) (SharedKey, error) {
	m, err := decode(descSharedKey, wire)
	if err != nil {
		return SharedKey{}, err
	}
	k := SharedKey{EncryptedKey: m.bytes[2], Encoded: m.encode([]byte{})}
	if id := m.msgs[1]; id != nil {
		k.HasKeyID, k.KeyID = true, id.bytes[1]
	}
	return k, nil
}

// Signature is a decoded common.v1.Signature.
type Signature struct {
	HasPublicKey bool
	PublicKey    []byte
	Bytes        []byte
	Version      int32
	// EncodedSize is len(toByteArray()) as Kotlin computes it, unknown fields included.
	EncodedSize int
}

// ParseSignature decodes Signature wire bytes as ktbuf does.
func ParseSignature(wire []byte) (*Signature, error) {
	m, err := decode(descSignature, wire)
	if err != nil {
		return nil, err
	}
	return signatureOf(m), nil
}

func signatureOf(m *message) *Signature {
	s := &Signature{Bytes: m.bytes[2], Version: int32(m.ints[3]), EncodedSize: len(m.encode(nil))}
	if pk := m.msgs[1]; pk != nil {
		s.HasPublicKey, s.PublicKey = true, pk.bytes[1]
	}
	return s
}

// NewSignature builds a Signature without unknown fields (as a Go encoder would emit).
func NewSignature(bytes []byte, version int32, publicKey []byte, hasPublicKey bool) *Signature {
	m := newMessage(descSignature)
	if hasPublicKey {
		pk := newMessage(descRawValue)
		pk.bytes[1] = publicKey
		m.msgs[1] = pk
	}
	m.bytes[2], m.ints[3] = bytes, int64(version)
	return signatureOf(m)
}

// SessionProof is a decoded common.v1.SessionProof.
type SessionProof struct {
	IssuedAtMs int64
	Nonce      []byte
	Signature  *Signature
	// EncodedSize is len(toByteArray()) as Kotlin computes it, unknown fields included.
	EncodedSize int
}

// ParseSessionProof decodes SessionProof wire bytes as ktbuf does.
func ParseSessionProof(wire []byte) (*SessionProof, error) {
	m, err := decode(descSessionProof, wire)
	if err != nil {
		return nil, err
	}
	return sessionProofOf(m), nil
}

func sessionProofOf(m *message) *SessionProof {
	p := &SessionProof{IssuedAtMs: m.ints[1], Nonce: m.bytes[2], EncodedSize: len(m.encode(nil))}
	if sig := m.msgs[3]; sig != nil {
		p.Signature = signatureOf(sig)
	}
	return p
}

// SessionID is a decoded common.v1.SessionId.
type SessionID struct {
	Raw []byte
	// Encoded is the ktbuf re-encoding (unknown fields included), hashed into the replay
	// identity of a session proof.
	Encoded []byte
}

// ParseSessionID decodes SessionId wire bytes as ktbuf does.
func ParseSessionID(wire []byte) (*SessionID, error) {
	m, err := decode(descRawValue, wire)
	if err != nil {
		return nil, err
	}
	return &SessionID{Raw: m.bytes[1], Encoded: m.encode([]byte{})}, nil
}

// NewSessionID builds a SessionId without unknown fields.
func NewSessionID(raw []byte) *SessionID {
	m := newMessage(descRawValue)
	m.bytes[1] = raw
	return &SessionID{Raw: raw, Encoded: m.encode([]byte{})}
}

// proofRequestDescs maps each proof-guarded RPC operation to its request message and the
// field numbers of its session_id and proof.
var proofRequestDescs = map[string]struct {
	desc             *msgDesc
	session, proofNo uint64
}{
	OpSubscription:   {descSubscriptionRequest, 1, 20},
	OpSnapshot:       {descSnapshotRequest, 2, 20},
	OpRegisterPush:   {descRegisterPushRequest, 1, 20},
	OpUnregisterPush: {descUnregisterPushRequest, 1, 20},
	OpDestroy:        {descDestroySessionRequest, 1, 20},
	OpGetLocker:      {descGetLockerRequest, 3, 4},
	OpGetLockers:     {descGetLockersRequest, 3, 4},
	OpGetAllLockers:  {descGetAllLockersRequest, 12, 13},
}

// DecodeProofRequest decodes the wire bytes of a proof-guarded request
// (room.v1.SubscriptionRequest, room.v1.SubscribeAndSnapshotRequest,
// push.v1.RegisterSessionRequest, push.v1.UnregisterSessionRequest or
// session.v1.DestroySessionRequest, selected by operation) and returns the
// ProofRequest the Kotlin Authorized*Server wrappers build: its session id and proof,
// and EncodedRequest = request.copy(proof = null).toByteArray() under ktbuf rules
// (declaration-order fields, oneofs first, unknown fields kept and canonicalized).
// Note that ktbuf's order is not field-number order, so a protobuf-go re-marshal of
// the same request generally hashes differently.
func DecodeProofRequest(operation string, wire []byte) (ProofRequest, error) {
	d, ok := proofRequestDescs[operation]
	if !ok {
		return ProofRequest{}, errors.New("signing: unknown proof operation " + operation)
	}
	m, err := decode(d.desc, wire)
	if err != nil {
		return ProofRequest{}, err
	}
	req := ProofRequest{Operation: operation}
	if sid := m.msgs[d.session]; sid != nil {
		req.SessionID = &SessionID{Raw: sid.bytes[1], Encoded: sid.encode([]byte{})}
	}
	if p := m.msgs[d.proofNo]; p != nil {
		req.Proof = sessionProofOf(p)
		delete(m.msgs, d.proofNo)
	}
	req.EncodedRequest = m.encode([]byte{})
	return req, nil
}
