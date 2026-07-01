package kvraft

import (
	"context"

	"github.com/jack2012aa/k8s/kv/kvsrv1/rpc"
	"google.golang.org/grpc"
)

type kvGRPCService struct {
	UnimplementedKVServiceServer
	kv *KVServer
}

// RegisterGRPCService registers the KV gRPC service with the given gRPC server.
// Must be called after StartKVServer.
func (kv *KVServer) RegisterGRPCService(s grpc.ServiceRegistrar) {
	RegisterKVServiceServer(s, &kvGRPCService{kv: kv})
}

func (s *kvGRPCService) Get(ctx context.Context, req *GetRequest) (*GetResponse, error) {
	args := &rpc.GetArgs{Key: req.Key}
	reply := &rpc.GetReply{}
	s.kv.Get(ctx, args, reply)
	return &GetResponse{
		Value:   reply.Value,
		Version: uint64(reply.Version),
		Err:     string(reply.Err),
	}, nil
}

func (s *kvGRPCService) Put(ctx context.Context, req *PutRequest) (*PutResponse, error) {
	args := &rpc.PutArgs{Key: req.Key, Value: req.Value, Version: rpc.Tversion(req.Version)}
	reply := &rpc.PutReply{}
	s.kv.Put(ctx, args, reply)
	return &PutResponse{Err: string(reply.Err)}, nil
}
