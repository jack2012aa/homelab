package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	kvraft "github.com/jack2012aa/k8s/kv/kvraft1"
	"github.com/jack2012aa/k8s/kv/kvsrv1/rpc"
	raft "github.com/jack2012aa/k8s/kv/raft1"
	tester "github.com/jack2012aa/k8s/kv/tester1"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// runServer starts a KVRaft server node.
//
// Required environment variables:
//   ME           - this server's index in the peers list (0-based integer)
//   PEERS        - comma-separated gRPC addresses of ALL nodes including self,
//                  e.g. "kvraft-0:9000,kvraft-1:9000,kvraft-2:9000"
//
// Optional environment variables:
//   PORT          - TCP port to listen on (default: 9000)
//   MAX_RAFT_STATE - max Raft log bytes before snapshotting; -1 disables (default: -1)
func runServer() {
	meStr := mustEnv("ME")
	id := strings.Split(meStr, "-")[2]
	me, err := strconv.Atoi(id)
	if err != nil {
		slog.Error("ME must be an integer", "value", id)
		os.Exit(1)
	}

	peers := splitEnv("PEERS")
	if len(peers) == 0 {
		slog.Error("PEERS must be a non-empty comma-separated list of addresses")
		os.Exit(1)
	}

	port := envOrDefault("PORT", "9000")

	maxRaftState := -1
	if s := os.Getenv("MAX_RAFT_STATE"); s != "" {
		maxRaftState, err = strconv.Atoi(s)
		if err != nil {
			slog.Error("MAX_RAFT_STATE must be an integer", "value", s)
			os.Exit(1)
		}
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	raftClients := make([]raft.RaftServiceClient, len(peers))
	for i, addr := range peers {
		conn, dialErr := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if dialErr != nil {
			slog.Error("Failed to create gRPC client", "peer", addr, "err", dialErr)
			os.Exit(1)
		}
		defer conn.Close()
		raftClients[i] = raft.NewRaftServiceClient(conn)
	}

	persister := tester.MakePersister()
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(grpc_prometheus.UnaryServerInterceptor),
	)

	kv := kvraft.StartKVServer(ctx, raftClients, 0, me, persister, maxRaftState, grpcServer)
	kv.RegisterGRPCService(grpcServer)

	grpc_prometheus.Register(grpcServer)

	lis, lisErr := net.Listen("tcp", ":"+port)
	if lisErr != nil {
		slog.Error("Failed to listen", "port", port, "err", lisErr)
		os.Exit(1)
	}

	slog.Info("Server starting", "me", me, "port", port, "peers", peers)

	go func() {
		<-ctx.Done()
		grpcServer.GracefulStop()
	}()

	http.Handle("/metrics", promhttp.Handler())
	go func() {
		if err := http.ListenAndServe(":9090", nil); err != nil {
			slog.Error("Failed to serve Prometheus", "error", err.Error())
		}
	}()

	if serveErr := grpcServer.Serve(lis); serveErr != nil {
		slog.Error("gRPC server stopped", "err", serveErr)
	}
}

// runClient starts a KVRaft client that sends Put and Get requests at a
// constant frequency, cycling through a configurable set of keys.
//
// Required environment variables:
//   SERVERS  - comma-separated gRPC addresses of KVRaft nodes,
//              e.g. "kvraft-0:9000,kvraft-1:9000,kvraft-2:9000"
//
// Optional environment variables:
//   FREQUENCY - requests per second, may be fractional (default: 1.0)
//   NUM_KEYS  - number of distinct keys to cycle through (default: 1)
func runClient() {
	servers := splitEnv("SERVERS")
	if len(servers) == 0 {
		slog.Error("SERVERS must be a non-empty comma-separated list of addresses")
		os.Exit(1)
	}

	freq := 1.0
	if s := os.Getenv("FREQUENCY"); s != "" {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || f <= 0 {
			slog.Error("FREQUENCY must be a positive number", "value", s)
			os.Exit(1)
		}
		freq = f
	}

	numKeys := 1
	if s := os.Getenv("NUM_KEYS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 {
			slog.Error("NUM_KEYS must be a positive integer", "value", s)
			os.Exit(1)
		}
		numKeys = n
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	clients := make([]kvraft.KVServiceClient, len(servers))
	for i, addr := range servers {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			slog.Error("Failed to create gRPC client", "addr", addr, "err", err)
			os.Exit(1)
		}
		defer conn.Close()
		clients[i] = kvraft.NewKVServiceClient(conn)
	}

	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	// versions tracks the known version for each key after a successful Put.
	versions := make(map[string]uint64, numKeys)
	// putCounts tracks how many Puts have been done per key (used for values).
	putCounts := make(map[string]int, numKeys)

	leader := 0
	interval := time.Duration(float64(time.Second) / freq)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	opCount := 0

	slog.Info("Client starting", "servers", servers, "frequency", freq, "numKeys", numKeys)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			key := keys[opCount%numKeys]
			opCount++

			if opCount%2 == 1 {
				doPut(ctx, clients, &leader, key, versions, putCounts)
			} else {
				doGet(ctx, clients, &leader, key)
			}
		}
	}
}

func doPut(ctx context.Context, clients []kvraft.KVServiceClient, leader *int, key string, versions map[string]uint64, putCounts map[string]int) {
	putCounts[key]++
	value := fmt.Sprintf("value-%d", putCounts[key])
	version := versions[key]

	req := &kvraft.PutRequest{Key: key, Value: value, Version: version}
	for {
		resp, err := clients[*leader].Put(ctx, req)
		if ctx.Err() != nil {
			return
		}
		if err != nil || resp.Err == string(rpc.ErrWrongLeader) {
			*leader = (*leader + 1) % len(clients)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		switch rpc.Err(resp.Err) {
		case rpc.OK:
			versions[key] = version + 1
			slog.Info("Put OK", "key", key, "value", value, "newVersion", versions[key])
		case rpc.ErrVersion:
			// Version mismatch; refresh with a Get on the next tick.
			slog.Warn("Put ErrVersion", "key", key, "sentVersion", version)
			delete(versions, key)
		default:
			slog.Warn("Put error", "key", key, "err", resp.Err)
		}
		return
	}
}

func doGet(ctx context.Context, clients []kvraft.KVServiceClient, leader *int, key string) {
	req := &kvraft.GetRequest{Key: key}
	for {
		resp, err := clients[*leader].Get(ctx, req)
		if ctx.Err() != nil {
			return
		}
		if err != nil || resp.Err == string(rpc.ErrWrongLeader) {
			*leader = (*leader + 1) % len(clients)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		slog.Info("Get", "key", key, "value", resp.Value, "version", resp.Version, "err", resp.Err)
		return
	}
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		slog.Error("Required environment variable not set", "var", key)
		os.Exit(1)
	}
	return v
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func splitEnv(key string) []string {
	v := os.Getenv(key)
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			result = append(result, p)
		}
	}
	return result
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	slog.SetDefault(logger)
	mode := mustEnv("MODE")
	switch mode {
	case "server":
		runServer()
	case "client":
		runClient()
	default:
		slog.Error("MODE must be 'server' or 'client'", "value", mode)
		os.Exit(1)
	}
}
