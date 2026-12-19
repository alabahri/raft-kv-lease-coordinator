package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/alabahri/raft-kv-lease-coordinator/internal/lease"
	"github.com/alabahri/raft-kv-lease-coordinator/internal/raft"
)

// Server exposes HTTP JSON + SSE watch APIs over the Raft-backed lease & KV coordinator.
type Server struct {
	leases       *lease.Manager
	nodes        []*raft.Node
	mux          *http.ServeMux
	acquireCount atomic.Uint64
	staleRejects atomic.Uint64
	kvPuts       atomic.Uint64
}

// NewServer constructs the coordinator HTTP server.
func NewServer(lm *lease.Manager, nodes []*raft.Node) *Server {
	s := &Server{
		leases: lm,
		nodes:  nodes,
		mux:    http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("GET /v1/cluster/status", s.handleClusterStatus)
	s.mux.HandleFunc("POST /v1/leases/acquire", s.handleAcquire)
	s.mux.HandleFunc("POST /v1/leases/renew", s.handleRenew)
	s.mux.HandleFunc("POST /v1/leases/release", s.handleRelease)
	s.mux.HandleFunc("PUT /v1/kv/{key}", s.handlePutKV)
	s.mux.HandleFunc("GET /v1/kv/{key}", s.handleGetKV)
	s.mux.HandleFunc("GET /v1/watch", s.handleWatch)
	return s
}

// Handler returns the root HTTP handler.
func (s *Server) Handler() http.Handler { return s.mux }

type leaseReq struct {
	Resource   string `json:"resource"`
	Holder     string `json:"holder"`
	FenceToken uint64 `json:"fence_token"`
	TTLSeconds int    `json:"ttl_seconds"`
}

func (s *Server) handleAcquire(w http.ResponseWriter, r *http.Request) {
	var req leaseReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	l, err := s.leases.Acquire(req.Resource, req.Holder, ttl)
	if err != nil {
		if errors.Is(err, lease.ErrLeaseHeld) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.acquireCount.Add(1)
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) handleRenew(w http.ResponseWriter, r *http.Request) {
	var req leaseReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	l, err := s.leases.Renew(req.Resource, req.Holder, req.FenceToken, ttl)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) handleRelease(w http.ResponseWriter, r *http.Request) {
	var req leaseReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	if err := s.leases.Release(req.Resource, req.Holder, req.FenceToken); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "released"})
}

func (s *Server) handlePutKV(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	var body struct {
		Value      string `json:"value"`
		FenceToken uint64 `json:"fence_token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	token := body.FenceToken
	if hdr := r.Header.Get("X-Fence-Token"); hdr != "" {
		parsed, err := strconv.ParseUint(hdr, 10, 64)
		if err != nil {
			http.Error(w, "invalid X-Fence-Token header", http.StatusBadRequest)
			return
		}
		token = parsed
	}
	if err := s.leases.PutFenced(key, body.Value, token); err != nil {
		if errors.Is(err, lease.ErrStaleFenceToken) {
			s.staleRejects.Add(1)
			writeJSON(w, http.StatusConflict, map[string]any{
				"error":       err.Error(),
				"fence_token": token,
			})
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.kvPuts.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": body.Value, "fence_token": token})
}

func (s *Server) handleGetKV(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	val, token, ok := s.leases.Get(key)
	if !ok {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": val, "fence_token": token})
}

func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch, cancel := s.leases.Subscribe()
	defer cancel()

	fmt.Fprintf(w, ": watch connected\n\n")
	flusher.Flush()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, b)
			flusher.Flush()
		}
	}
}

func (s *Server) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	statuses := make([]raft.Status, 0, len(s.nodes))
	for _, n := range s.nodes {
		statuses = append(statuses, n.Status())
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": statuses})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP coordinator_leases_acquired_total Total leases granted.\n")
	fmt.Fprintf(w, "# TYPE coordinator_leases_acquired_total counter\n")
	fmt.Fprintf(w, "coordinator_leases_acquired_total %d\n", s.acquireCount.Load())
	fmt.Fprintf(w, "# HELP coordinator_stale_fence_rejections_total Zombie writes blocked by fencing token.\n")
	fmt.Fprintf(w, "# TYPE coordinator_stale_fence_rejections_total counter\n")
	fmt.Fprintf(w, "coordinator_stale_fence_rejections_total %d\n", s.staleRejects.Load())
	fmt.Fprintf(w, "# HELP coordinator_kv_puts_total Total fenced KV writes accepted.\n")
	fmt.Fprintf(w, "# TYPE coordinator_kv_puts_total counter\n")
	fmt.Fprintf(w, "coordinator_kv_puts_total %d\n", s.kvPuts.Load())
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
