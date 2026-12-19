package lockers

import (
	"context"
	"net/http/httptest"
	"sort"
	"testing"

	clusterv1 "github.com/latenighthack/lockers/go/gen/cluster/v1"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

func topologyOf(t *testing.T, base string, hdr map[string]string) (*clusterv1.GetTopologyResponse, string) {
	t.Helper()
	resp := &clusterv1.GetTopologyResponse{}
	st, _, err := testkit.CallHeaders(context.Background(), base, "cluster.v1.Cluster", "GetTopology", hdr, &clusterv1.GetTopologyRequest{}, resp)
	if err != nil {
		t.Fatal(err)
	}
	return resp, st
}

func ringNodes(r *clusterv1.GetTopologyResponse_Ring) map[string]string {
	out := map[string]string{}
	for _, n := range r.Nodes {
		out[n.NodeId] = n.Address
	}
	return out
}

// TestClusterGetTopologyWire calls Cluster.GetTopology on every node of a
// real 3-node PostgreSQL cluster over HTTP. Kotlin's ClusterServiceImpl
// reports each ring's epoch, default and per-keyspace shard counts and the
// member nodes with their addresses, on the admin port.
func TestClusterGetTopologyWire(t *testing.T) {
	c := newClHarness(t, "", "a", "b", "c")
	admin := map[string]string{AdminTokenHeader: "admin"}

	var epoch, sessionEpoch int64
	for _, name := range c.order {
		base := "http://" + c.addrs[name]
		got, st := topologyOf(t, base, admin)
		if st != "0" {
			t.Fatalf("%s: grpc-status %s", name, st)
		}
		for ringName, ring := range map[string]*clusterv1.GetTopologyResponse_Ring{"room": got.Room, "session": got.Session} {
			if ring == nil {
				t.Fatalf("%s: %s ring missing", name, ringName)
			}
			if ring.DefaultShardCount != 8 || len(ring.KeyspaceShardCounts) != 0 {
				t.Errorf("%s %s ring: default %d, keyspace overrides %v (RoomShards/SessionShards 8, none set)", name, ringName, ring.DefaultShardCount, ring.KeyspaceShardCounts)
			}
			nodes := ringNodes(ring)
			if len(nodes) != 3 {
				t.Errorf("%s %s ring nodes %v", name, ringName, nodes)
			}
			for peer, addr := range c.addrs {
				if nodes[peer] != addr {
					t.Errorf("%s %s ring: node %s address %q, want its peer listener %q", name, ringName, peer, nodes[peer], addr)
				}
			}
			if ring.Epoch < 1 {
				t.Errorf("%s %s ring epoch %d", name, ringName, ring.Epoch)
			}
		}
		// Every node serves the same shared topology.
		if epoch == 0 {
			epoch, sessionEpoch = got.Room.Epoch, got.Session.Epoch
		} else if got.Room.Epoch != epoch || got.Session.Epoch != sessionEpoch {
			t.Errorf("%s epochs %d/%d differ from %d/%d", name, got.Room.Epoch, got.Session.Epoch, epoch, sessionEpoch)
		}
	}

	// The service is an admin surface: no token, a wrong token and the peer
	// token are all UNAUTHENTICATED (16).
	base := "http://" + c.addrs["a"]
	for name, hdr := range map[string]map[string]string{
		"no token":      nil,
		"wrong admin":   {AdminTokenHeader: "nope"},
		"peer token":    {AdminTokenHeader: "peer-secret"},
		"peer header":   {PeerTokenHeader: "peer-secret"},
		"admin in peer": {PeerTokenHeader: "admin"},
	} {
		if _, st := topologyOf(t, base, hdr); st != "16" {
			t.Errorf("%s: grpc-status %s, want 16", name, st)
		}
	}

	// A node that leaves drops out of the live rings on the survivors.
	c.stop("c")
	c.waitSettled("a", "b")
	testkit.Eventually(t, "topology drops the departed node", func() bool {
		got, st := topologyOf(t, base, admin)
		if st != "0" {
			return false
		}
		var room, session []string
		for n := range ringNodes(got.Room) {
			room = append(room, n)
		}
		for n := range ringNodes(got.Session) {
			session = append(session, n)
		}
		sort.Strings(room)
		sort.Strings(session)
		return len(room) == 2 && room[0] == "a" && room[1] == "b" && len(session) == 2
	})
}

// TestGetTopologyOnStandaloneHost: Kotlin mounts the Cluster service only in
// cluster mode (a monolith answers 404). Go always mounts it behind the admin
// token and answers FAILED_PRECONDITION (9) on a standalone host (see PARITY.md).
func TestGetTopologyOnStandaloneHost(t *testing.T) {
	h, err := New(Config{AdminToken: "adm", PeerToken: "peer"})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	priv := httptest.NewServer(h.PrivilegedHandler())
	defer priv.Close()
	if _, st := topologyOf(t, priv.URL, map[string]string{AdminTokenHeader: "adm"}); st != "9" {
		t.Fatalf("standalone with the admin token: grpc-status %s, want 9", st)
	}
	if _, st := topologyOf(t, priv.URL, nil); st != "16" {
		t.Fatalf("standalone without a token: grpc-status %s, want 16", st)
	}
}
