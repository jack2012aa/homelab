package kvsrv

import (
	"github.com/jack2012aa/k8s/kv/kvsrv1/rpc"
	kvtest "github.com/jack2012aa/k8s/kv/kvtest1"
	tester "github.com/jack2012aa/k8s/kv/tester1"
)

type Clerk struct {
	clnt   *tester.Clnt
	server string
}

func MakeClerk(clnt *tester.Clnt, server string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, server: server}
	// You may add code here.
	return ck
}

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{Key: key}
	reply := rpc.GetReply{}
	ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
	if !ok {
		return ck.Get(key)
	}
	if reply.Err == rpc.ErrNoKey {
		return "", 0, rpc.ErrNoKey
	}
	return reply.Value, reply.Version, rpc.OK
}

func (ck *Clerk) putOnce(key, value string, version rpc.Tversion, retrying bool) rpc.Err {
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	reply := rpc.PutReply{}
	ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)
	if !ok {
		return ck.putOnce(key, value, version, true)
	}
	switch reply.Err {
	case rpc.ErrNoKey:
		return rpc.ErrNoKey
	case rpc.ErrVersion:
		if !retrying {
			return rpc.ErrVersion
		}
		return rpc.ErrMaybe
	case "":
		return rpc.OK
	default:
		return "Unknown Error " + reply.Err
	}
}

// Put updates key with value only if the version in the
// request matches the version of the key at the server.  If the
// versions numbers don't match, the server should return
// ErrVersion.  If Put receives an ErrVersion on its first RPC, Put
// should return ErrVersion, since the Put was definitely not
// performed at the server. If the server returns ErrVersion on a
// resend RPC, then Put must return ErrMaybe to the application, since
// its earlier RPC might have been processed by the server successfully
// but the response was lost, and the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	return ck.putOnce(key, value, version, false)
}
