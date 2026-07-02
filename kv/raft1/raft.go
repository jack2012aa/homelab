package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	"context"
	"log/slog"
	"strconv"
	"sync"

	"sync/atomic"
	"time"

	"github.com/jack2012aa/k8s/kv/raftapi"
	tester "github.com/jack2012aa/k8s/kv/tester1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const (
	leader           raftState = "leader"
	candidate        raftState = "candidate"
	follower         raftState = "follower"
	heartbeatTimeout           = 100 * time.Millisecond
)

var (
	metricRaftState = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "raft_node_state", 
			Help: "Current state of the Raft node (0: Follwer, 1: Candidate, 2: Leader)",
		},
		[]string{"node_id"},
	)

	metricCurrentTerm = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "raft_current_term",
			Help: "Current term of the Raft node",
		},
		[]string{"node_id"},
	)

	metricCommitIndex = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "raft_commit_index",
			Help: "Highest log entry known to be committed",
		},
		[]string{"node_id"},
	)
)

// A Go object implementing a single Raft peer.
type Raft struct {
	*PersistState

	peers     []RaftServiceClient // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted raftState
	me        int32               // this peer's index into peers[]
	dead      int32               // set by Kill()
	applyCh   chan raftapi.ApplyMsg
	mu        sync.Mutex

	// Volatile states
	commitIndex     int32
	lastApplied     int32
	state           raftState
	stateF          stateFunc
	eQ              chan raftEvent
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
func waitOrFail[T any](ctx context.Context, ch chan T) (T, bool) {
	select {
	case e := <-ch:
		return e, true
	case <-ctx.Done():
		var zero T
		return zero, false
	}
}

// return currentTerm and whether this server
// believes it is the leader.
func (r *Raft) GetState(ctx context.Context) (int, bool) {
	done := make(chan struct {
		isLeader bool
		term     int32
	}, 1)
	if !pushOrFail[raftEvent](ctx, r.eQ, &getStateEvent{done: done}) {
		return 0, false
	}
	result, ok := waitOrFail(ctx, done)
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
	state, err := proto.Marshal(r.PersistState)
	if err != nil {
		slog.Error("Failed to marshal PersistState", "error", err.Error())
		panic(err)
	}
	r.persister.Save(state, nil)
}

// restore previously persisted raftState.
func (r *Raft) readPersist() {
	b := r.persister.ReadRaftState()
	if err := proto.Unmarshal(b, r.PersistState); err != nil {
		slog.Error("Failed to unmarshal PersistState", "error", err.Error())
		panic(err)
	}
}

// how many bytes in Raft's persisted log?
func (r *Raft) PersistBytes(ctx context.Context) int {
	done := make(chan int, 1)
	if !pushOrFail[raftEvent](ctx, r.eQ, &PersistBytesEvent{done: done}) {
		return 0
	}
	v, ok := waitOrFail(ctx, done)
	if !ok {
		return 0
	}
	return int(v)
}


func (r *Raft) InstallSnapshot(ctx context.Context, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	done := make(chan struct{})
	resp := &InstallSnapshotResponse{}
	if !pushOrFail[raftEvent](ctx, r.eQ, &installSnapshotEvent{args: req, reply: resp, done: done}) {
		return resp, nil
	}
	waitOrFail(ctx, done)
	return resp, nil
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (r *Raft) Snapshot(ctx context.Context, index int, snapshot []byte) {
	done := make(chan struct{})
	if !pushOrFail[raftEvent](ctx, r.eQ, &snapshotEvent{index: int32(index), snapshot: snapshot, done: done}) {
		return
	}
	waitOrFail(ctx, done)
}


// isLogUpToDate checks whether the argument idx and term is up to local state.
func (r *Raft) isLogUpToDate(idx int32, term int32) bool {
	last := len(r.PersistState.Logs) - 1
	myIdx := r.PersistState.Logs[last].Index
	myTerm := r.PersistState.Logs[last].Term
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
	if pushOrFail[raftEvent](ctx, r.eQ, &requestVoteEvent{args: req, reply: resp, done: done}) {
		waitOrFail(ctx, done)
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
	if pushOrFail[raftEvent](ctx, r.eQ, &appendEntriesEvent{args: req, reply: resp, done: done}) {
		waitOrFail(ctx, done)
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
func (r *Raft) Start(ctx context.Context, command []byte) (int, int, bool) {
	done := make(chan struct {
		index    int32
		term     int32
		isLeader bool
	}, 1)
	if !pushOrFail[raftEvent](ctx, r.eQ, &startEvent{command: command, done: done}) {
		return 0, 0, false
	}
	result, ok := waitOrFail(ctx, done)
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
	atomic.StoreInt32(&r.dead, 1)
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
	ctx context.Context,
	peers []RaftServiceClient, 
	me int,
	persister *tester.Persister, 
	applyCh chan raftapi.ApplyMsg, 
	grpcServer grpc.ServiceRegistrar, 
) *Raft {

	r := &Raft{}
	r.peers = peers
	r.persister = persister
	r.me = int32(me)
	r.mu = sync.Mutex{}
	r.dead = 0
	r.applyCh = applyCh

	r.PersistState = &PersistState{
		CurrentTerm: 0,
		VotedFor: -1,
		Logs: []*LogEntry{&LogEntry{Term: 0, Index: 0}},
		Snapshot: &Snapshot{},
	}
	r.commitIndex = 0
	r.lastApplied = 0
	r.state = follower
	r.stateF = stateFollower
	r.eQ = make(chan raftEvent)
	r.grantedVote = 0

	r.nextIndex = make([]int32, len(r.peers))
	r.matchIndex = make([]int32, len(r.peers))

	// initialize from state persisted before a crash
	if r.persister.RaftStateSize() > 0 {
		r.readPersist()
	}

	RegisterRaftServiceServer(grpcServer, r)

	// start event loop
	go func() {
		stateToInt := map[string]float64{
			"follower": 0,
			"candidate": 1,
			"leader": 2,
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		for r.stateF != nil {
			metricRaftState.WithLabelValues(strconv.Itoa(int(r.me))).Set(stateToInt[string(r.state)])
			metricCurrentTerm.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.CurrentTerm))
			r.stateF = r.stateF(ctx, r);
		}
		close(r.applyCh)
	}()

	return r
}
