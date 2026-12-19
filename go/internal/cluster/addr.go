package cluster

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

// ValidatePeerAddr accepts a schemeless host:port.
func ValidatePeerAddr(addr string) error {
	if addr == "" || len(addr) > 255 || strings.Contains(addr, "://") || strings.IndexFunc(addr, unicode.IsSpace) >= 0 {
		return errors.New("invalid peer address")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return errors.New("invalid peer address")
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return errors.New("invalid peer port")
	}
	return nil
}

// ValidatePublicAddr ports PublicSessionAddresses.validate: http(s) or a
// schemeless host[:port], no credentials, query or fragment, no whitespace or
// control characters. It returns the address unchanged.
func ValidatePublicAddr(addr string) (string, error) {
	if addr == "" || len(addr) > 2048 || strings.IndexFunc(addr, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return "", errors.New("invalid public session endpoint")
	}
	raw := addr
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || strings.Contains(raw, "#") || strings.Contains(raw, "?") {
		return "", errors.New("invalid public session endpoint")
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return "", errors.New("invalid public session endpoint")
		}
	}
	return addr, nil
}

// Owner identities are "<node>#<incarnation>". A restarted process gets a new
// incarnation, so it can never mistake its predecessor's unexpired leases,
// gateway claims or work for its own, and two processes misconfigured with
// one node id cannot both own anything.
func newOwnerID(node string) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return node + "#" + hex.EncodeToString(b[:])
}

// NodeOf returns the node id of an owner identity.
func NodeOf(owner string) string {
	if i := strings.IndexByte(owner, '#'); i >= 0 {
		return owner[:i]
	}
	return owner
}

// Partition names.
const (
	roomPrefix   = "room/"
	memberPrefix = "member/"
)

// RoomPartition names the authority partition of a room shard.
func RoomPartition(ks int64, shard int) string { return fmt.Sprintf("%s%d/%d", roomPrefix, ks, shard) }

func memberPartition(node string) string { return memberPrefix + node }

// Member rows are partition_owners rows "member/<node>" whose addr carries
// the peer and public endpoints separated by a space (both forbid spaces).
func encodeMember(peer, public string) string { return peer + " " + public }

func decodeMember(addr string) (peer, public string) {
	peer, public, _ = strings.Cut(addr, " ")
	return peer, public
}
