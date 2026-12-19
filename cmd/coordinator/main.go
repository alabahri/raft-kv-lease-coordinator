package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alabahri/raft-kv-lease-coordinator/internal/api"
	"github.com/alabahri/raft-kv-lease-coordinator/internal/lease"
	"github.com/alabahri/raft-kv-lease-coordinator/internal/raft"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}

	lm := lease.NewManager()
	netSim := raft.NewSimulatedNetwork()
	ids := []string{"node-1", "node-2", "node-3"}
	nodes := make([]*raft.Node, 0, len(ids))
	for _, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := raft.NewNode(id, peers, netSim, nil, nil)
		if err != nil {
			logger.Error("failed to initialize raft node", "node", id, "error", err)
			os.Exit(1)
		}
		netSim.Register(n)
		nodes = append(nodes, n)
	}
	nodes[0].StartElection()

	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				lm.ExpireStale()
			case <-stop:
				return
			}
		}
	}()

	srv := api.NewServer(lm, nodes)
	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("raft lease coordinator listening", "port", port, "cluster_nodes", len(nodes))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	close(stop)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(ctx)
	logger.Info("coordinator shutdown complete")
}
