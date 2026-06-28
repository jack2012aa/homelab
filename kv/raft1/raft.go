package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	//	"bytes"
	"sync/atomic"
	"time"

	"github.com/jack2012aa/k8s/kv/labgob"
	"github.com/jack2012aa/k8s/kv/raftapi"
	tester "github.com/jack2012aa/k8s/kv/tester1"
	"google.golang.org/grpc"
)

const (
	leader           raftState = "leader"
	candidate        raftState = "candidate"
	follower         raftState = "follower"
	heartbeatTimeout           = 100 * time.Millisecond
)

// A Go object implementing a single Raft peer.
type Raft struct {
	peers     []RaftServiceClient // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted raftState
	me        int32               // this peer's index into peers[]
	dead      int32               // set by Kill()
	applyCh   chan raftapi.ApplyMsg
	mu        sync.Mutex

	// Persistent states
	currentTerm int32
	votedFor    int32
	logs        []*LogEntry
	snapshot    Snapshot

	// Volatile states
	commitIndex     int32
	lastApplied     int32
	state           raftState
	stateF          stateFunc
	eQ              chan raftEvent
	killedChan      chan any
	killedReplyChan chan any
	grantedVote     int32
	electionTimer   <-chan time.Time
	heartbeatTimer  <-chan time.Time
	isDirty         bool

	// Leader states
	nextIndex  []int32
	matchIndex []int32

	UnimplementedRaftServiceServer
}

// Push e to ch or fail when killed is closed.
func pushOrFail[T any](ctx context.Context, ch chan T, e T) bool {
	select {
	case ch <- e:
		return true
	case <-ctx.Done():
		return false
	}
}

// Wait for the return value of ch or fail when killed is closed.
// Return (result, success)
func waitOrFail[T any](ch chan T, killed chan any) (T, bool) {
	select {
	case e := <-ch:
		return e, true
	case <-killed:
		var zero T
		return zero, false
	}
}

// return currentTerm and whether this server
// believes it is the leader.
func (r *Raft) GetState() (int, bool) {
	done := make(chan struct {
		isLeader bool
		term     int32
	}, 1)
	if !pushOrFail[raftEvent](r.eQ, &getStateEvent{done: done}, r.killedChan) {
		return 0, false
	}
	result, ok := waitOrFail(done, r.killedChan)
	if ok {
		return int(result.term), result.isLeader
	}
	return 0, false
}

// save Raft's persistent raftState to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (r *Raft) persist() {
	b := new(bytes.Buffer)
	e := labgob.NewEncoder(b)
	err := e.Encode(r.currentTerm)
	if err != nil {
		panic(err)
	}
	err = e.Encode(r.votedFor)
	if err != nil {
		panic(err)
	}
	err = e.Encode(r.logs)
	if err != nil {
		panic(err)
	}
	err = e.Encode(r.snapshot.LastIndex)
	if err != nil {
		panic(err)
	}
	err = e.Encode(r.snapshot.LastTerm)
	if err != nil {
		panic(err)
	}
	s := b.Bytes()
	r.persister.Save(s, r.snapshot.Data)
}

// restore previously persisted raftState.
func (r *Raft) readPersist(data []byte) {
	if len(data) > 0 {
		b := bytes.NewBuffer(data)
		d := labgob.NewDecoder(b)
		var currentTerm, votedFor, sIdx, sTerm int32
		var logs []LogEntry
		err := d.Decode(&currentTerm)
		if err != nil {
			panic(err)
		}
		err = d.Decode(&votedFor)
		if err != nil {
			panic(err)
		}
		err = d.Decode(&logs)
		if err != nil {
			panic(err)
		}
		err = d.Decode(&sIdx)
		if err != nil {
			panic(err)
		}
		err = d.Decode(&sTerm)
		if err != nil {
			panic(err)
		}
		data = r.persister.ReadSnapshot()
		r.currentTerm = currentTerm
		r.votedFor = votedFor
		r.logs = logs
		r.snapshot = Snapshot{Data: data, LastIndex: sIdx, LastTerm: sTerm}
		r.commitIndex = sIdx
	}
}

// how many bytes in Raft's persisted log?
func (r *Raft) PersistBytes() int {
	done := make(chan int32, 1)
	r.eQ <- &PersistBytesEvent{done: done}
	return int(<-done)
}


func (r *Raft) InstallSnapshot(ctx context.Context, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	done := make(chan struct{})
	resp := &InstallSnapshotResponse{}
	if !pushOrFail[raftEvent](r.eQ, &installSnapshotEvent{args: req, reply: resp, done: done}, r.killedChan) {
		return resp, nil
	}
	waitOrFail(done, r.killedChan)
	return resp, nil
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (r *Raft) Snapshot(index int, snapshot []byte) {
	done := make(chan struct{})
	if !pushOrFail[raftEvent](r.eQ, &snapshotEvent{index: index, snapshot: snapshot, done: done}, r.killedChan) {
		return
	}
	waitOrFail(done, r.killedChan)
}


// isLogUpToDate checks whether the argument idx and term is up to local state.
func (r *Raft) isLogUpToDate(idx int32, term int32) bool {
	last := len(r.logs) - 1
	myIdx := r.logs[last].Index
	myTerm := r.logs[last].Term
	switch {
	case myTerm > term:
		return false
	case myTerm < term:
		return true
	default:
		return myIdx <= idx
	}
}

func (r *Raft) RequestVote(ctx context.Context, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	done := make(chan struct{})
	resp := &RequestVoteResponse{}
	if pushOrFail[raftEvent](r.eQ, &requestVoteEvent{args: req, reply: resp, done: done}, r.killedChan) {
		waitOrFail(done, r.killedChan)
	}
	return resp, nil
}

func (r *AppendEntriesResponse) isFailedBecauseOldTerm() bool {
	return r.PrevLogIndex == -1
}

func (r *AppendEntriesResponse) isFailedBecauseFarIndex() bool {
	return !r.isFailedBecauseOldTerm() && r.XTerm == -1 && r.XIndex == -1
}

func (r *AppendEntriesResponse) isFailedBecauseWrongTerm() bool {
	return r.XTerm != -1 && r.XIndex != -1
}

func (r *Raft) AppendEntries(ctx context.Context, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	done := make(chan struct{})
	resp := &AppendEntriesResponse{}
	if pushOrFail[raftEvent](r.eQ, &appendEntriesEvent{args: req, reply: resp, done: done}, r.killedChan) {
		waitOrFail(done, r.killedChan)
	}
	return resp, nil
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (r *Raft) Start(command interface{}) (int, int, bool) {
	done := make(chan struct {
		index    int32
		term     int32
		isLeader bool
	}, 1)
	if !pushOrFail[raftEvent](r.eQ, &startEvent{command: command, done: done}, r.killedChan) {
		return 0, 0, false
	}
	result, ok := waitOrFail(done, r.killedChan)
	if ok {
		return int(result.index), int(result.term), result.isLeader
	}
	return 0, 0, false
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (r *Raft) Kill() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dead == 0 {
		close(r.killedChan)
		<-r.killedReplyChan
		<-r.applyCh
		atomic.StoreInt32(&r.dead, 1)
	}
}

func (r *Raft) killed() bool {
	z := atomic.LoadInt32(&r.dead)
	return z == 1
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(
	peers []RaftServiceClient, 
	me int,
	persister *tester.Persister, 
	applyCh chan raftapi.ApplyMsg, 
	grpcServer grpc.ServiceRegistrar) raftapi.Raft {

	r := &Raft{}
	r.peers = peers
	r.persister = persister
	r.me = int32(me)
	r.mu = sync.Mutex{}
	r.dead = 0
	r.applyCh = applyCh

	r.currentTerm = 0
	r.votedFor = -1
	r.logs = []LogEntry{{Term: 0, Index: 0}} // Sentinel

	r.commitIndex = 0
	r.lastApplied = 0
	r.state = follower
	r.stateF = stateFollower
	r.eQ = make(chan raftEvent)
	r.killedChan = make(chan any)
	r.killedReplyChan = make(chan any)
	r.grantedVote = 0

	r.nextIndex = make([]int32, len(r.peers))
	r.matchIndex = make([]int32, len(r.peers))

	// initialize from state persisted before a crash
	r.readPersist(persister.ReadRaftState())

	RegisterRaftServiceServer(grpcServer, r)

	// start event loop
	go func() {
		for r.stateF != nil {
			r.stateF = r.stateF(r)
			tester.Annotate(fmt.Sprintf("Server %v", r.me), "state", string(r.state))
		}
		close(r.applyCh)
		close(r.killedReplyChan)
	}()

	return r
}
