package raft

type raftEvent interface {
	name() string
}

type sendHeartbeatEvent struct{}

func (e *sendHeartbeatEvent) name() string {
	return "sendHeartbeatEvent"
}

type appendEntriesEvent struct {
	args  *AppendEntriesRequest
	reply *AppendEntriesResponse
	done  chan struct{}
}

func (e *appendEntriesEvent) name() string {
	return "appendEntriesEvent"
}

type appendEntriesReplyEvent struct {
	args   *AppendEntriesRequest
	reply  *AppendEntriesResponse
	server int
}

func (e *appendEntriesReplyEvent) name() string {
	return "appendEntriesReplyEvent"
}

type installSnapshotEvent struct {
	args  *InstallSnapshotRequest
	reply *InstallSnapshotResponse
	done  chan struct{}
}

func (e *installSnapshotEvent) name() string {
	return "installSnapshotEvent"
}

type installSnapshotReplyEvent struct {
	args   *InstallSnapshotRequest
	reply  *InstallSnapshotResponse
	server int
}

func (e *installSnapshotReplyEvent) name() string {
	return "installSnapshotReplyEvent"
}

type startElectionEvent struct{}

func (e *startElectionEvent) name() string {
	return "startElectionEvent"
}

type requestVoteEvent struct {
	args  *RequestVoteRequest
	reply *RequestVoteResponse
	done  chan struct{}
}

func (e *requestVoteEvent) name() string {
	return "requestVoteEvent"
}

type requestVoteReplyEvent struct {
	args   *RequestVoteRequest
	reply  *RequestVoteResponse
	server int
}

func (e *requestVoteReplyEvent) name() string {
	return "requestVoteReplyEvent"
}

type snapshotEvent struct {
	index    int32
	snapshot []byte
	done     chan struct{}
}

func (e *snapshotEvent) name() string {
	return "snapshotEvent"
}

type startEvent struct {
	command []byte 
	done    chan struct {
		index    int32
		term     int32
		isLeader bool
	}
}

func (e *startEvent) name() string {
	return "startEvent"
}

type getStateEvent struct {
	done chan struct {
		isLeader bool
		term     int32
	}
}

func (e *getStateEvent) name() string {
	return "getStateEvent"
}

type PersistBytesEvent struct {
	done chan int
}

func (e *PersistBytesEvent) name() string {
	return "PersistBytesEvent"
}
