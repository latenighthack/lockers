package room

import (
	"bytes"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
)

// Protocol limits (ProtocolValidation).
const (
	maxEnvelopeBytes     = signing.MaxEnvelopeBytes
	maxNotificationBytes = signing.MaxNotificationBytes
	maxBatchItems        = 64
	maxGrantBytes        = 1024
)

// ---------- LockerEnvelope ----------

// envelopeSupported is LockerEnvelope.isSupported: exactly one of open/sealed,
// and a sealed locker is a signed enclosure with no legacy sealing fields.
func envelopeSupported(l *commonv1.Locker) bool {
	if l == nil || (l.Open == nil) == (l.Sealed == nil) {
		return false
	}
	if l.Open != nil {
		return true
	}
	p := l.Sealed.GetPayload()
	if p == nil {
		return false
	}
	return p.Enclosure != nil && len(p.SealedPayload) == 0 && p.PublicKey == nil && len(p.SharedKeys) == 0
}

// ---------- LockerWireValidation ----------

type wireShape int

const (
	shapeLocker wireShape = iota
	shapeOpen
	shapeSealed
	shapePayload
	shapeEnclosure
	shapeSignature
	shapeSharedKey
	shapeKey
)

// wireValid is LockerWireValidation.valid: a length-checked scan of stored
// Locker bytes before decoding them.
func wireValid(b []byte) bool { return len(b) <= maxEnvelopeBytes && scanWire(b, shapeLocker) }

func scanWire(b []byte, shape wireShape) bool {
	pos := 0
	varint := func() (uint64, bool) {
		var result uint64
		for i := 0; i < 10; i++ {
			if pos >= len(b) {
				return 0, false
			}
			v := b[pos]
			pos++
			if i == 9 && v > 1 {
				return 0, false
			}
			result |= uint64(v&127) << (7 * i)
			if v&128 == 0 {
				return result, true
			}
		}
		return 0, false
	}
	for pos < len(b) {
		tag, ok := varint()
		// Kotlin compares the signed Long: a 10-byte varint with the top bit set
		// is negative and rejected by tag <= 0.
		if !ok || int64(tag) <= 0 || tag > 0xffffffff || tag>>3 == 0 {
			return false
		}
		field := tag >> 3
		wire := tag & 7
		child := wireShape(-1)
		switch shape {
		case shapeLocker:
			switch field {
			case 1:
				child = shapeOpen
			case 2:
				child = shapeSealed
			}
		case shapeSealed:
			if field == 2 {
				child = shapePayload
			}
		case shapePayload:
			switch field {
			case 1:
				child = shapeKey
			case 3:
				child = shapeEnclosure
			case 5:
				child = shapeSharedKey
			}
		case shapeEnclosure:
			if field == 1 {
				child = shapeSignature
			}
		case shapeSignature, shapeSharedKey:
			if field == 1 {
				child = shapeKey
			}
		}
		knownBytes := false
		switch shape {
		case shapeOpen, shapeKey:
			knownBytes = field == 1
		case shapePayload:
			knownBytes = field == 2 || field == 4
		case shapeEnclosure, shapeSignature, shapeSharedKey:
			knownBytes = field == 2
		}
		if (child >= 0 || knownBytes) && wire != 2 {
			return false
		}
		switch wire {
		case 0:
			if _, ok := varint(); !ok {
				return false
			}
		case 1:
			if len(b)-pos < 8 {
				return false
			}
			pos += 8
		case 2:
			n, ok := varint()
			if !ok || int64(n) < 0 || n > uint64(len(b)-pos) {
				return false
			}
			end := pos + int(n)
			if child >= 0 && !scanWire(b[pos:end], child) {
				return false
			}
			pos = end
		case 5:
			if len(b)-pos < 4 {
				return false
			}
			pos += 4
		default:
			return false
		}
	}
	return pos == len(b)
}

// ---------- ProtocolValidation over generated messages ----------

func validIdentity(raw []byte) bool { return signing.ValidIdentity(raw) }

func validLockerID(id *commonv1.LockerId) bool { return id != nil && validIdentity(id.RawValue) }

func validRoom(room *commonv1.RoomId) bool { return room != nil && signing.ValidRoom(room.RawValue) }

func validScope(s *commonv1.LockScope) bool {
	if s == nil {
		return false
	}
	sc := scopeOf(s)
	return signing.ValidScope(&sc)
}

func validSignature(s *commonv1.Signature, required bool) bool {
	return signing.ValidSignature(sigOf(s), required)
}

func signatureShape(s *commonv1.Signature, required bool) bool {
	return signing.SignatureShape(sigOf(s), required)
}

func keyShape(k *commonv1.Secp256R1Key_PublicKey) bool {
	return k != nil && signing.KeyShape(k.RawValue)
}

func validPublicKey(k *commonv1.Secp256R1Key_PublicKey) bool {
	return k != nil && signing.ValidPublicKey(k.RawValue)
}

func validNotification(n *commonv1.Notification) bool {
	if n == nil {
		return true
	}
	return proto.Size(n) <= maxNotificationBytes &&
		len(n.GetPush().GetTitle()) <= signing.MaxPushTitleBytes && len(n.GetPush().GetBody()) <= signing.MaxPushBodyBytes
}

func validSharedKeys(keys []*commonv1.SharedKey) bool {
	if len(keys) > signing.MaxSharedKeys {
		return false
	}
	for _, k := range keys {
		if k.GetKeyId() == nil || !validIdentity(k.GetKeyId().GetRawValue()) || len(k.GetEncryptedKey()) < 1 ||
			len(k.GetEncryptedKey()) > signing.MaxEncryptedKeyBytes {
			return false
		}
	}
	return true
}

func validGrant(g *commonv1.LockGrant) bool {
	return g != nil && validScope(g.Scope) && proto.Size(g) <= maxGrantBytes && validPublicKey(g.PublicKey) &&
		validSignature(g.ParentSignature, false) && g.AuthorityVersion >= 0 && g.ScopeVersion >= 0
}

// validChange is ProtocolValidation.change.
func validChange(c *roomv1.PostLockerChangeRequest, room *commonv1.RoomId) bool {
	body := c.GetLocker()
	if body == nil {
		return false
	}
	if c.RoomId != nil && !bytes.Equal(c.RoomId.RawValue, room.RawValue) {
		return false
	}
	if !validLockerID(c.LockerId) || c.ParentVersion < 0 || !envelopeSupported(body) || !validNotification(c.Notification) ||
		!validSignature(c.WriteSignature, false) {
		return false
	}
	if p := body.GetSealed().GetPayload(); p != nil {
		if len(p.Checksum) != 0 && len(p.Checksum) != 32 || !validSignature(p.GetEnclosure().GetSignature(), false) {
			return false
		}
	}
	r := c.Ratchet
	return r == nil || validPublicKey(r.NewPublicKey) && validSharedKeys(r.NewSharedKeys) && validSignature(r.Signature, true)
}

// validEvent is ProtocolValidation.event.
func validEvent(e *commonv1.Event) bool {
	if e == nil || e.EventId == nil || !validIdentity(e.EventId.RawValue) || e.RoomId == nil || e.RoomSequence < 0 ||
		proto.Size(e) > maxEnvelopeBytes-16*1024 || !validNotification(e.Notification) {
		return false
	}
	if len(e.RoomId.RawValue) != 0 && !validRoom(e.RoomId) {
		return false
	}
	il := e.Locker
	if il == nil {
		return true
	}
	return validLockerID(il.LockerId) && il.Version >= 0 && (il.Locker == nil || envelopeSupported(il.Locker))
}

// ---------- conversions to the signing package ----------

func sigOf(s *commonv1.Signature) *signing.Signature {
	if s == nil {
		return nil
	}
	pk := s.GetPublicKey()
	return &signing.Signature{HasPublicKey: pk != nil, PublicKey: pk.GetRawValue(), Bytes: s.Signature,
		Version: s.SigningVersion, EncodedSize: proto.Size(s)}
}

func protoSig(s *signing.Signature) *commonv1.Signature {
	if s == nil {
		return nil
	}
	out := &commonv1.Signature{Signature: s.Bytes, SigningVersion: s.Version}
	if s.HasPublicKey {
		out.PublicKey = &commonv1.Secp256R1Key_PublicKey{RawValue: s.PublicKey}
	}
	return out
}

func scopeOf(s *commonv1.LockScope) signing.Scope {
	return signing.Scope{Kind: int32(s.Kind), Keyspace: s.GetKeyspace().GetValue(), LockerRaw: s.LockerRawValue}
}

func lockerIDOf(id *commonv1.LockerId) signing.LockerID {
	return signing.LockerID{Raw: id.GetRawValue(), Keyspace: id.GetKeyspace().GetValue()}
}

// notificationOf converts a request notification into the ktbuf-canonical form
// bound by V2 write signatures. nil stays nil (absent).
func notificationOf(n *commonv1.Notification) (*signing.Notification, error) {
	if n == nil {
		return nil, nil
	}
	wire, err := proto.Marshal(n)
	if err != nil {
		return nil, err
	}
	return signing.ParseNotification(wire)
}

func sharedKeyOf(k *commonv1.SharedKey) (signing.SharedKey, error) {
	wire, err := proto.Marshal(k)
	if err != nil {
		return signing.SharedKey{}, err
	}
	return signing.ParseSharedKey(wire)
}

func ratchetOf(r *roomv1.PostLockerChangeRequest_Ratchet) (signing.Ratchet, error) {
	out := signing.Ratchet{Signature: sigOf(r.Signature)}
	if r.NewPublicKey != nil {
		out.NewPublicKey = r.NewPublicKey.RawValue
		if out.NewPublicKey == nil {
			out.NewPublicKey = []byte{}
		}
	}
	for _, k := range r.NewSharedKeys {
		sk, err := sharedKeyOf(k)
		if err != nil {
			return signing.Ratchet{}, err
		}
		out.NewSharedKeys = append(out.NewSharedKeys, sk)
	}
	return out, nil
}

// canonicalLockerID is LockerId(raw, LockerKeyspace(keyspace ?: 0)).
func canonicalLockerID(id *commonv1.LockerId) *commonv1.LockerId {
	return &commonv1.LockerId{RawValue: id.GetRawValue(), Keyspace: &commonv1.LockerKeyspace{Value: id.GetKeyspace().GetValue()}}
}

func lockerKeyString(keyspace int64, raw []byte) string {
	var b [8]byte
	for i := 0; i < 8; i++ {
		b[i] = byte(uint64(keyspace) >> (56 - 8*i))
	}
	return string(b[:]) + string(raw)
}
