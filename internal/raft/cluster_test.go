package raft

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/alabahri/raft-kv-lease-coordinator/internal/wal"
)

func buildCluster(t *testing.T, ids []string) (*SimulatedNetwork, map[string]*Node, map[string]*[]string) {
	t.Helper()
	net := NewSimulatedNetwork()
	nodes := make(map[string]*Node, len(ids))
	applied := make(map[string]*[]string, len(ids))
	var mu sync.Mutex
	tmp := t.TempDir()

	for _, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		logSlice := &[]string{}
		applied[id] = logSlice
		w, err := wal.Open(filepath.Join(tmp, id+".wal"), false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })

		nodeID := id
		n, err := NewNode(id, peers, net, w, func(e LogEntry) {
			mu.Lock()
			*applied[nodeID] = append(*applied[nodeID], string(e.Command))
			mu.Unlock()
		})
		if err != nil {
			t.Fatal(err)
		}
		net.Register(n)
		nodes[id] = n
	}
	return net, nodes, applied
}

func TestRaftElectionAndSplitBrainPartitionSafety(t *testing.T) {
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	net, nodes, applied := buildCluster(t, ids)

	if !nodes["n1"].StartElection() {
		t.Fatal("expected n1 to win initial election")
	}
	if _, err := nodes["n1"].Propose([]byte("cmd-1")); err != nil {
		t.Fatalf("propose cmd-1 failed: %v", err)
	}

	// Partition old leader n1 + n2 (minority) away from n3, n4, n5 (majority).
	net.Split([]string{"n1", "n2"}, []string{"n3", "n4", "n5"})

	// Minority leader MUST NOT be able to achieve quorum.
	if _, err := nodes["n1"].Propose([]byte("stale-minority-write")); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("expected ErrNoQuorum on minority partition, got %v", err)
	}

	// Majority side elects new leader n3 in higher term and commits cmd-2.
	if !nodes["n3"].StartElection() {
		t.Fatal("expected n3 to win majority partition election")
	}
	if nodes["n3"].Status().Term <= nodes["n1"].Status().Term {
		t.Fatal("expected higher term on new leader")
	}
	if _, err := nodes["n3"].Propose([]byte("cmd-2")); err != nil {
		t.Fatalf("majority propose cmd-2 failed: %v", err)
	}

	// Heal partition and replicate: old leader n1 must step down, drop uncommitted write, and converge!
	net.Heal()
	if err := nodes["n3"].ReplicateAll(); err != nil {
		t.Fatalf("post-heal replicate failed: %v", err)
	}
	// Trigger one more heartbeat so followers apply commit index.
	_ = nodes["n3"].ReplicateAll()

	if nodes["n1"].Status().Role != Follower {
		t.Fatalf("expected stale leader n1 to step down to Follower, got %s", nodes["n1"].Status().Role)
	}
	if nodes["n1"].Status().Term != nodes["n3"].Status().Term {
		t.Fatalf("expected term convergence, n1=%d n3=%d", nodes["n1"].Status().Term, nodes["n3"].Status().Term)
	}
	for _, id := range ids {
		got := *applied[id]
		if len(got) != 2 || got[0] != "cmd-1" || got[1] != "cmd-2" {
			t.Fatalf("node %s state machine diverged: got %v", id, got)
		}
	}
}

func TestRaftCrashAndWALRecovery(t *testing.T) {
	net := NewSimulatedNetwork()
	dir := t.TempDir()
	w1, _ := wal.Open(filepath.Join(dir, "n1.wal"), false)
	w2, _ := wal.Open(filepath.Join(dir, "n2.wal"), false)
	w3, _ := wal.Open(filepath.Join(dir, "n3.wal"), false)
	defer w1.Close()
	defer w2.Close()
	defer w3.Close()

	n1, _ := NewNode("n1", []string{"n2", "n3"}, net, w1, nil)
	n2, _ := NewNode("n2", []string{"n1", "n3"}, net, w2, nil)
	n3, _ := NewNode("n3", []string{"n1", "n2"}, net, w3, nil)
	net.Register(n1)
	net.Register(n2)
	net.Register(n3)

	n1.StartElection()
	_, _ = n1.Propose([]byte("k=1"))

	// Simulate hard crash of n3 while cluster keeps committing k=2.
	net.SetCrashed("n3", true)
	if _, err := n1.Propose([]byte("k=2")); err != nil {
		t.Fatalf("expected 2/3 majority commit while n3 crashed, got %v", err)
	}

	// Restart n3 fresh from its durable WAL and rejoin cluster.
	net.SetCrashed("n3", false)
	n3Restarted, err := NewNode("n3", []string{"n1", "n2"}, net, w3, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n3Restarted.Status().LogLength != 1 {
		t.Fatalf("expected n3 to replay 1 entry from WAL, got %d", n3Restarted.Status().LogLength)
	}
	net.Register(n3Restarted)
	if err := n1.ReplicateAll(); err != nil {
		t.Fatal(err)
	}
	if n3Restarted.Status().LogLength != 2 {
		t.Fatalf("expected n3 to catch up to 2 entries, got %d", n3Restarted.Status().LogLength)
	}
}
