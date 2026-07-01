package kvraft

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/jack2012aa/k8s/kv/kvraft1/rsm"
	"github.com/jack2012aa/k8s/kv/kvsrv1/rpc"
	"github.com/jack2012aa/k8s/kv/labgob"
	raft "github.com/jack2012aa/k8s/kv/raft1"
	tester "github.com/jack2012aa/k8s/kv/tester1"
	"google.golang.org/grpc"
)

type Entry struct {
	Value   string
	Version rpc.Tversion
}

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM
	mu   sync.Mutex
	db   map[string]Entry
}

type InternalPutRequest struct {
	Key   string
	Entry Entry
}

type InternalGetRequest struct {
	Key string
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	// Perform
	// If the server is waiting for the request, reply to the channel
	kv.mu.Lock()
	defer kv.mu.Unlock()
	switch req.(type) {
	case InternalPutRequest:
		putReq := req.(InternalPutRequest)
		if v, ok := kv.db[putReq.Key]; ok {
			if v.Version != putReq.Entry.Version {
				return rpc.PutReply{Err: rpc.ErrVersion}
			}
			putReq.Entry.Version++
			kv.db[putReq.Key] = putReq.Entry
			slog.Debug(
				"Put", 
				"me", kv.me,
				"key", putReq.Key,
				"value", putReq.Entry.Value,
				"version", putReq.Entry.Version,
			)
			return rpc.PutReply{Err: rpc.OK}
		}
		if putReq.Entry.Version != 0 {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}
		slog.Debug(
			"Put", 
			"me", kv.me,
			"key", putReq.Key,
			"value", putReq.Entry.Value,
			"version", putReq.Entry.Version,
		)
		putReq.Entry.Version++
		kv.db[putReq.Key] = putReq.Entry
		return rpc.PutReply{Err: rpc.OK}
	case InternalGetRequest:
		getReq := req.(InternalGetRequest)
		entry, ok := kv.db[getReq.Key]
		if !ok {
			return rpc.GetReply{Err: rpc.ErrNoKey}
		}
		slog.Debug(
			"Get",
			"me", kv.me,
			"key", getReq.Key,
			"value", entry.Value,
			"version", entry.Version,
		)
		return rpc.GetReply{Value: entry.Value, Version: entry.Version, Err: rpc.OK}
	default:
		slog.Error(
			"Unknown request type in kvraft",
			"me", kv.me,
		)
		panic("unknown req type")
	}
}

func (kv *KVServer) Snapshot() []byte {
	buf := new(bytes.Buffer)
	enc := labgob.NewEncoder(buf)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	err := enc.Encode(kv.db)
	if err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	if len(data) == 0 {
		return
	}
	buf := bytes.NewBuffer(data)
	dec := labgob.NewDecoder(buf)
	var db map[string]Entry
	err := dec.Decode(&db)
	if err != nil {
		panic(err)
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.db = db
}

func (kv *KVServer) Get(ctx context.Context, args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: rep.(rpc.GetReply)
	req := InternalGetRequest{args.Key}
	err, result := kv.rsm.Submit(ctx, req)
	if err != rpc.OK {
		reply.Err = rpc.ErrWrongLeader
	} else {
		reply.Err = result.(rpc.GetReply).Err
		reply.Value = result.(rpc.GetReply).Value
		reply.Version = result.(rpc.GetReply).Version
	}
}

func (kv *KVServer) Put(ctx context.Context, args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: rep.(rpc.PutReply)
	req := InternalPutRequest{Key: args.Key, Entry: Entry{Value: args.Value, Version: args.Version}}
	err, result := kv.rsm.Submit(ctx, req)
	if err != rpc.OK {
		reply.Err = rpc.ErrWrongLeader
	} else {
		reply.Err = result.(rpc.PutReply).Err
	}
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(ctx context.Context, servers []raft.RaftServiceClient, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int, grpcServer grpc.ServiceRegistrar) *KVServer {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(InternalPutRequest{})
	labgob.Register(InternalGetRequest{})
	labgob.Register(Entry{})
	var buf []byte
	labgob.Register(buf)
	db := make(map[string]Entry)
	labgob.Register(db)
	labgob.Register(1)

	kv := &KVServer{me: me, mu: sync.Mutex{}, db: db}

	kv.rsm = rsm.MakeRSM(ctx, servers, me, persister, maxraftstate, kv, grpcServer)
	return kv
}
