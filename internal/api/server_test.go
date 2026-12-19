package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alabahri/raft-kv-lease-coordinator/internal/lease"
	"github.com/alabahri/raft-kv-lease-coordinator/internal/raft"
)

func TestAPILeaseAndStaleFenceConflict(t *testing.T) {
	lm := lease.NewManager()
	net := raft.NewSimulatedNetwork()
	n1, _ := raft.NewNode("n1", []string{}, net, nil, nil)
	net.Register(n1)
	n1.StartElection()

	ts := httptest.NewServer(NewServer(lm, []*raft.Node{n1}).Handler())
	defer ts.Close()

	// Acquire token 1.
	acqBody, _ := json.Marshal(map[string]any{"resource": "lock-1", "holder": "h1", "ttl_seconds": 30})
	resp, err := http.Post(ts.URL+"/v1/leases/acquire", "application/json", bytes.NewReader(acqBody))
	if err != nil {
		t.Fatal(err)
	}
	var l lease.Lease
	_ = json.NewDecoder(resp.Body).Decode(&l)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || l.FenceToken != 1 {
		t.Fatalf("acquire failed: status=%d lease=%+v", resp.StatusCode, l)
	}

	// Put with token 5 succeeds.
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/kv/epoch", bytes.NewReader([]byte(`{"value":"v5"}`)))
	putReq.Header.Set("X-Fence-Token", "5")
	putResp, _ := http.DefaultClient.Do(putReq)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for token 5, got %d", putResp.StatusCode)
	}

	// Stale token 2 rejected with 409 Conflict.
	staleReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/kv/epoch", bytes.NewReader([]byte(`{"value":"stale"}`)))
	staleReq.Header.Set("X-Fence-Token", "2")
	staleResp, _ := http.DefaultClient.Do(staleReq)
	_ = staleResp.Body.Close()
	if staleResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 for stale token 2, got %d", staleResp.StatusCode)
	}

	// Verify metrics output.
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer mResp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(mResp.Body)
	if !strings.Contains(buf.String(), "coordinator_stale_fence_rejections_total 1") {
		t.Fatalf("expected stale rejection metric = 1:\n%s", buf.String())
	}
}
