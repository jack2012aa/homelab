package raft

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"strconv"
	"time"

	"github.com/jack2012aa/k8s/kv/raftapi"
)

type raftState string

type stateFunc func(context.Context, *Raft) stateFunc

type stateHandleEvent func(context.Context, *Raft, raftEvent)

func maybeBecomeFollower(r *Raft, term int32, included bool) bool {
	var b bool
	if included {
		b = term >= r.PersistState.CurrentTerm
	} else {
		b = term > r.PersistState.CurrentTerm
	}
	if b {
		r.state = follower
		r.PersistState.CurrentTerm = term
		r.PersistState.VotedFor = -1
		r.persist()
		return true
	}
	return false
}

// General handlers

func emptyHandler(ctx context.Context, r *Raft, e raftEvent) {
	// Do nothing
}

func handleSnapshotEvent(ctx context.Context, r *Raft, e raftEvent) {
	se, ok := e.(*snapshotEvent)
	if !ok {
		panic("not a snapshotEvent")
	}
	select {
	case <-ctx.Done():
		return
	default: // Continue
	}
	if se.index > r.lastApplied {
		panic(fmt.Sprintf("snapshot index out of range: %v", se.index))
	}
	if se.index <= r.PersistState.Snapshot.LastIndex {
		close(se.done)
		return
	}
	i := se.index - r.PersistState.Logs[0].Index
	s := &Snapshot{Data: se.snapshot, LastIndex: se.index, LastTerm: r.PersistState.Logs[i].Term}
	r.PersistState.Logs = r.PersistState.Logs[i:]
	r.PersistState.Snapshot = s
	slog.Debug(
		"Take a snapshot",
		"me", r.me,
		"term", r.PersistState.CurrentTerm,
		"state", r.state,
		"last index", s.LastIndex)
	r.persist()
	close(se.done)
}

func prepareApply(r *Raft) (applyCh chan raftapi.ApplyMsg, applyMsg raftapi.ApplyMsg) {
	if r.lastApplied < r.commitIndex {
		applyCh = r.applyCh
		if r.PersistState.Snapshot.LastIndex > r.lastApplied {
			applyMsg = raftapi.ApplyMsg{
				CommandValid:  false,
				SnapshotValid: true,
				SnapshotIndex: int(r.PersistState.Snapshot.LastIndex),
				SnapshotTerm:  int(r.PersistState.Snapshot.LastTerm),
				Snapshot:      r.PersistState.Snapshot.Data,
			}
		} else {
			i := r.lastApplied - r.PersistState.Logs[0].Index + 1
			applyMsg = raftapi.ApplyMsg{
				CommandValid:  true,
				SnapshotValid: false,
				Command:       r.PersistState.Logs[i].Data,
				CommandIndex:  int(r.lastApplied) + 1,
			}
		}
		return
	}
	return nil, applyMsg
}

func handleStart(ctx context.Context, r *Raft, e raftEvent) {
	se, ok := e.(*startEvent)
	if !ok {
		panic("not a startEvent")
	}
	pushOrFail(ctx, se.done, struct {
		index    int32
		term     int32
		isLeader bool
	}{-1, -1, false})
}

func handleGetState(ctx context.Context, r *Raft, e raftEvent) {
	ge, ok := e.(*getStateEvent)
	if !ok {
		panic("not a getStateEvent")
	}
	pushOrFail(ctx, ge.done, struct {
		isLeader bool
		term     int32
	}{r.state == leader, r.PersistState.CurrentTerm})
}

func handlePersistBytes(ctx context.Context, r *Raft, e raftEvent) {
	pe, ok := e.(*PersistBytesEvent)
	if !ok {
		panic("not a PersistBytesEvent")
	}
	pushOrFail(ctx, pe.done, r.persister.RaftStateSize())
}

// Leader's handlers

func toPointerSlice(entries []LogEntry) []*LogEntry {
	s := []*LogEntry{}
	for _, e := range entries {
		s = append(s, &e)
	}
	return s
}

func appendEntriesTo(ctx context.Context, r *Raft, server int) {
	prev := r.nextIndex[server] - 1
	i := prev - r.PersistState.Logs[0].Index
	req := &AppendEntriesRequest{
		Term:         r.PersistState.CurrentTerm,
		Leader:       r.me,
		PrevLogIndex: prev,
		PrevLogTerm:  r.PersistState.Logs[i].Term,
		Entries:      r.PersistState.Logs[i+1:],
		LeaderCommit: r.commitIndex,
	}
	go func() {
		ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		slog.Debug(
			"Call append entries",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "leader",
			"target", server,
			"prev log index", prev,
			"prev log term", r.PersistState.Logs[i].Term,
			"commit", r.commitIndex)

		resp, err := r.peers[server].AppendEntries(ctx, req)
		if err != nil {
			slog.Warn(
				"Fail to call rpc",
				"me", r.me,
				"term", r.PersistState.CurrentTerm,
				"state", "leader",
				"target", server,
				"function", "AppendEntries",
				"error", err.Error())
			return
		}

		pushOrFail[raftEvent](ctx, r.eQ, &appendEntriesReplyEvent{args: req, reply: resp, server: server})
	}()
}

func installSnapshotTo(ctx context.Context, r *Raft, server int) {
	req := &InstallSnapshotRequest{
		Term:     r.PersistState.CurrentTerm,
		Snapshot: r.PersistState.Snapshot,
	}
	go func() {
		ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()

		slog.Debug(
			"Call install snapshot",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "leader",
			"target", server,
			"last index", r.PersistState.Snapshot.GetLastIndex())
		resp, err := r.peers[server].InstallSnapshot(ctx, req)
		if err != nil {
			slog.Warn(
				"Fail to call rpc",
				"me", r.me,
				"term", r.PersistState.CurrentTerm,
				"state", "leader",
				"target", server,
				"error", err.Error(),
				"function", "InstallSnapshot")
			return
		}

		pushOrFail[raftEvent](ctx, r.eQ, &installSnapshotReplyEvent{args: req, reply: resp, server: server})
	}()
}

func leaderHandleSendHeartbeat(ctx context.Context, r *Raft, e raftEvent) {
	_, ok := e.(*sendHeartbeatEvent)
	if !ok {
		panic("not a sendHeartbeatEvent")
	}

	for server := range len(r.peers) {
		if int32(server) == r.me {
			continue
		}
		prev := r.nextIndex[server] - 1
		if prev < r.PersistState.Logs[0].Index {
			installSnapshotTo(ctx, r, server)
		} else {
			appendEntriesTo(ctx, r, server)
		}
	}
}

func leaderHandleAppendEntries(ctx context.Context, r *Raft, e raftEvent) {
	ae, ok := e.(*appendEntriesEvent)
	if !ok {
		panic("not a appendEntriesEvent")
	}
	args := ae.args
	if maybeBecomeFollower(r, args.Term, false) {
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", args.Term,
			"from", "leader",
			"to", "follower",
			"reason", "find new leader")
		followerHandleAppendEntries(ctx, r, e)
	} else {
		reply := ae.reply
		reply.Term = r.PersistState.CurrentTerm
		reply.PrevLogIndex = -1
		reply.XTerm = -1
		reply.XIndex = -1
		reply.Success = false
		slog.Debug(
			"Reject AppendEntries request",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "leader",
			"reason", "old term",
			"provided term", args.GetTerm())
		close(ae.done)
	}
}

func tryCommit(r *Raft, last int32) {
	if last <= r.commitIndex {
		return
	}
	for j := r.commitIndex + 1; j <= last; j++ {
		i := j - r.PersistState.Logs[0].Index
		if i < 0 || r.PersistState.Logs[i].Term != r.PersistState.CurrentTerm {
			continue
		}
		majority := len(r.peers) / 2
		matches := 0
		for _, i := range r.matchIndex {
			if i >= j {
				matches++
			}
			if matches > majority {
				break
			}
		}
		if matches <= majority {
			return
		}
		slog.Debug(
			"Commit logs",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "leader",
			"from", r.commitIndex,
			"to", last)
		r.commitIndex = j
		metricCommitIndex.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.commitIndex))
	}
}

func leaderHandleAppendEntriesReply(ctx context.Context, r *Raft, e raftEvent) {
	re, ok := e.(*appendEntriesReplyEvent)
	if !ok {
		panic("not a appendEntriesReplyEvent")
	}
	args := re.args
	reply := re.reply
	server := re.server
	slog.Debug(
		"Received AppendEntries response",
		"me", r.me,
		"term", r.PersistState.CurrentTerm,
		"state", "leader",
		"target", re.server,
		"success", reply.GetSuccess(),
		"prev log index", reply.GetPrevLogIndex(),
		"X term", reply.GetXTerm(),
		"X index", reply.GetXIndex())
	switch {
	case maybeBecomeFollower(r, reply.Term, false):
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", reply.Term,
			"from", "leader",
			"to", "follower",
			"reason", "find new term")
		return
	case args.Term != r.PersistState.CurrentTerm:
		return
	case reply.Success:
		if reply.PrevLogIndex > r.matchIndex[server] {
			r.matchIndex[server] = reply.PrevLogIndex
			r.nextIndex[server] = reply.PrevLogIndex + 1
			tryCommit(r, reply.PrevLogIndex)
		}
	case reply.PrevLogIndex == -1 && reply.XTerm == -1:
		return
	case reply.PrevLogIndex != -1:
		r.nextIndex[server] = reply.PrevLogIndex + 1
	case reply.XTerm != -1:
		var lastFromXTerm int32 = -1
		for i := len(r.PersistState.Logs) - 1; i >= 0; i-- {
			if r.PersistState.Logs[i].Term == reply.XTerm {
				lastFromXTerm = r.PersistState.Logs[i].Index
				break
			}
		}
		if lastFromXTerm == -1 {
			r.nextIndex[server] = reply.XIndex
		} else {
			r.nextIndex[server] = lastFromXTerm + 1
		}
		slog.Debug(
			"Found possible previous log",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "leader",
			"target", server,
			"index", r.nextIndex[server])
	default:
		panic("undefined append reply state")
	}
}

func leaderHandleInstallSnapshot(ctx context.Context, r *Raft, e raftEvent) {
	ie, ok := e.(*installSnapshotEvent)
	if !ok {
		panic("not a installSnapshotEvent")
	}
	args := ie.args
	if maybeBecomeFollower(r, args.Term, false) {
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", args.GetTerm(),
			"from", "leader",
			"to", "follower",
			"reason", "find new term")
		followerHandleInstallSnapshot(ctx, r, e)
	} else {
		reply := ie.reply
		reply.Term = r.PersistState.CurrentTerm
		reply.Success = false
		slog.Debug(
			"Reject InstallSnapshot",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "leader",
			"reason", "old term",
			"provided term", args.GetTerm())
		close(ie.done)
	}
}

func leaderHandleInstallSnapshotReply(ctx context.Context, r *Raft, e raftEvent) {
	re, ok := e.(*installSnapshotReplyEvent)
	if !ok {
		panic("not a installSnapshotReplyEvent")
	}
	args := re.args
	reply := re.reply
	server := re.server
	slog.Debug(
		"Received InstallSnapshot response",
		"me", r.me,
		"term", r.PersistState.CurrentTerm,
		"state", "leader",
		"target", server,
		"success", reply.GetSuccess(),
		"reply term", reply.GetTerm())
	switch {
	case maybeBecomeFollower(r, reply.Term, false):
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", reply.GetTerm(),
			"from", "leader",
			"to", "follower",
			"reason", "find new term")
		return
	case args.Term != r.PersistState.CurrentTerm:
		return
	case reply.Success:
		if r.nextIndex[server] < args.Snapshot.LastIndex+1 {
			r.nextIndex[server] = args.Snapshot.LastIndex + 1
		}
		if r.matchIndex[server] < args.Snapshot.LastIndex {
			r.matchIndex[server] = args.Snapshot.LastIndex
		}
	}
}

func leaderHandleRequestVote(ctx context.Context, r *Raft, e raftEvent) {
	re, ok := e.(*requestVoteEvent)
	if !ok {
		panic("not a requestVoteEvent")
	}
	args := re.args
	reply := re.reply
	if maybeBecomeFollower(r, args.Term, false) {
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", args.GetTerm(),
			"from", "leader",
			"to", "follower",
			"reason", "find new term")
		followerHandleRequestVote(ctx, r, e)
	} else {
		reply.Term = r.PersistState.CurrentTerm
		reply.VoteGranted = false
		slog.Debug(
			"Reject vote",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "leader",
			"reason", "old term",
			"provided term", reply.GetTerm(),
			"candidate", args.GetCandidate())
		close(re.done)
	}
}

func leaderHandleStart(ctx context.Context, r *Raft, e raftEvent) {
	se, ok := e.(*startEvent)
	if !ok {
		panic("not a startEvent")
	}
	last := len(r.PersistState.Logs) - 1
	i := r.PersistState.Logs[last].Index + 1
	t := r.PersistState.CurrentTerm
	entry := &LogEntry{Index: i, Term: t, Data: se.command}
	r.PersistState.Logs = append(r.PersistState.Logs, entry)
	r.nextIndex[r.me] = i + 1
	r.matchIndex[r.me] = i
	r.persist()
	r.isDirty = true
	slog.Debug(
		"Start a new log",
		"me", r.me,
		"term", t,
		"state", "leader",
		"index", i)
	pushOrFail(ctx, se.done, struct {
		index    int32
		term     int32
		isLeader bool
	}{i, t, true})
}

func stateLeader(ctx context.Context, r *Raft) stateFunc {
	handlers := map[string]stateHandleEvent{
		"sendHeartbeatEvent":        leaderHandleSendHeartbeat,
		"appendEntriesEvent":        leaderHandleAppendEntries,
		"appendEntriesReplyEvent":   leaderHandleAppendEntriesReply,
		"installSnapshotEvent":      leaderHandleInstallSnapshot,
		"installSnapshotReplyEvent": leaderHandleInstallSnapshotReply,
		"startElectionEvent":        emptyHandler,
		"requestVoteEvent":          leaderHandleRequestVote,
		"requestVoteReplyEvent":     emptyHandler,
		"snapshotEvent":             handleSnapshotEvent,
		"startEvent":                leaderHandleStart,
		"getStateEvent":             handleGetState,
		"PersistBytesEvent":         handlePersistBytes,
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	last := len(r.PersistState.Logs) - 1
	for i := range len(r.peers) {
		if i != int(r.me) {
			r.nextIndex[i] = r.PersistState.Logs[last].Index
			r.matchIndex[i] = 0
		} else {
			r.nextIndex[i] = r.PersistState.Logs[len(r.PersistState.Logs)-1].Index
			r.matchIndex[i] = r.nextIndex[i]
		}
	}
	r.persist()
	leaderHandleSendHeartbeat(ctx, r, &sendHeartbeatEvent{})
	heartbeatTimer := time.After(heartbeatTimeout)
	for {
		applyCh, applyMsg := prepareApply(r)
		select {
		case e := <-r.eQ:
			handler, ok := handlers[e.name()]
			if !ok {
				panic(fmt.Sprintf("no handler registered for %s", e.name()))
			}
			handler(ctx, r, e)
			if len(r.eQ) == 0 && r.isDirty {
				leaderHandleSendHeartbeat(ctx, r, &sendHeartbeatEvent{})
				heartbeatTimer = time.After(heartbeatTimeout)
				r.isDirty = false
			}
		case <-heartbeatTimer:
			leaderHandleSendHeartbeat(ctx, r, &sendHeartbeatEvent{})
			heartbeatTimer = time.After(heartbeatTimeout)
			r.isDirty = false
		case applyCh <- applyMsg:
			if applyMsg.SnapshotValid {
				slog.Debug(
					"Apply",
					"me", r.me,
					"term", r.PersistState.CurrentTerm,
					"state", "leader",
					"type", "snapshot",
					"index", applyMsg.SnapshotIndex)
				r.lastApplied = int32(applyMsg.SnapshotIndex)
			} else {
				slog.Debug(
					"Apply",
					"me", r.me,
					"term", r.PersistState.CurrentTerm,
					"state", "leader",
					"type", "command",
					"index", applyMsg.CommandIndex)
				r.lastApplied = int32(applyMsg.CommandIndex)
			}
		case <-ctx.Done():
			return nil
		}
		metricCurrentTerm.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.CurrentTerm))
		switch r.state {
		case leader:
			continue
		case candidate:
			return stateCandidate
		case follower:
			return stateFollower
		default:
			panic("unknown raft state")
		}
	}
}

func candidateHandleAppendEntries(ctx context.Context, r *Raft, e raftEvent) {
	ae, ok := e.(*appendEntriesEvent)
	if !ok {
		panic("not an appendEntriesEvent")
	}
	if maybeBecomeFollower(r, ae.args.Term, true) {
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", ae.args.Term,
			"from", "candidate",
			"to", "follower",
			"reason", "find new term")
		followerHandleAppendEntries(ctx, r, e)
	} else {
		reply := ae.reply
		reply.Term = r.PersistState.CurrentTerm
		reply.PrevLogIndex = -1
		reply.XTerm = -1
		reply.XIndex = -1
		reply.Success = false
		close(ae.done)
	}
}

func candidateHandleInstallSnapshot(ctx context.Context, r *Raft, e raftEvent) {
	ie, ok := e.(*installSnapshotEvent)
	if !ok {
		panic("not a installSnapshotEvent")
	}

	select {
	case <-ctx.Done():
		return
	default: // Continue
	}

	args := ie.args
	if maybeBecomeFollower(r, args.Term, true) {
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", ie.args.Term,
			"from", "candidate",
			"to", "follower",
			"reason", "find new term")
		followerHandleInstallSnapshot(ctx, r, e)
	} else {
		slog.Debug(
			"Reject InstallSnapshot request",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "candidate",
			"reason", "old term",
			"provided term", args.GetTerm())
		reply := ie.reply
		reply.Term = r.PersistState.CurrentTerm
		reply.Success = false
		close(ie.done)
	}
}

func candidateHandleStartElection(ctx context.Context, r *Raft, e raftEvent) {
	_, ok := e.(*startElectionEvent)
	if !ok {
		panic("not a startElectionEvent")
	}
	r.PersistState.CurrentTerm++
	r.PersistState.VotedFor = r.me
	r.persist()
	r.grantedVote = 1
	last := len(r.PersistState.Logs) - 1
	args := &RequestVoteRequest{
		Term:         r.PersistState.CurrentTerm,
		Candidate:    r.me,
		LastLogIndex: r.PersistState.Logs[last].Index,
		LastLogTerm:  r.PersistState.Logs[last].Term,
	}

	for i := range len(r.peers) {
		if i != int(r.me) {
			go func() {
				ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()

				slog.Debug(
					"Start election",
					"me", r.me,
					"term", r.PersistState.CurrentTerm,
					"state", "candidate",
					"last log index", r.PersistState.Logs[last].Index,
					"last log term", r.PersistState.Logs[last].Term)
				resp, err := r.peers[i].RequestVote(ctx, args)
				if err != nil {
					slog.Warn(
						"Fail to call rpc",
						"me", r.me,
						"term", r.PersistState.CurrentTerm,
						"state", "candidate",
						"target", i,
						"error", err.Error(),
						"function", "RequestVote")
					return
				}

				pushOrFail[raftEvent](ctx, r.eQ, &requestVoteReplyEvent{server: i, args: args, reply: resp})
			}()
		}
	}
	r.electionTimer = time.After(electionTimeout())
}

func candidateHandleRequestVote(ctx context.Context, r *Raft, e raftEvent) {
	re, ok := e.(*requestVoteEvent)
	if !ok {
		panic("not a requestVoteEvent")
	}
	args := re.args
	if maybeBecomeFollower(r, args.Term, false) {
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", args.Term,
			"from", "candidate",
			"to", "follower",
			"reason", "find new term")
		followerHandleRequestVote(ctx, r, e)
	} else {
		reply := re.reply
		switch {
		case args.Term < r.PersistState.CurrentTerm:
			reply.Term = r.PersistState.CurrentTerm
			reply.VoteGranted = false
			slog.Debug(
				"Reject vote",
				"me", r.me,
				"term", r.PersistState.CurrentTerm,
				"state", "candidate",
				"candidate", args.GetCandidate(),
				"reason", "old term")
		case (r.PersistState.VotedFor == -1 || r.PersistState.VotedFor == args.Candidate) && r.isLogUpToDate(args.LastLogIndex, args.LastLogTerm):
			reply.Term = args.Term
			reply.VoteGranted = true
			r.PersistState.VotedFor = args.Candidate
			r.persist()
			r.state = follower
			slog.Debug(
				"Accept vote",
				"me", r.me,
				"term", r.PersistState.CurrentTerm,
				"state", "candidate",
				"candidate", args.GetCandidate(),
				"reason", "valid candidate")
		default:
			reply.Term = args.Term
			reply.VoteGranted = false
			slog.Debug(
				"Reject vote",
				"me", r.me,
				"term", r.PersistState.CurrentTerm,
				"state", "candidate",
				"candidate", args.GetCandidate(),
				"reason", "already voted")
		}
		close(re.done)
	}
}

func candidateHandleRequestVoteReply(ctx context.Context, r *Raft, e raftEvent) {
	re, ok := e.(*requestVoteReplyEvent)
	if !ok {
		panic("not a requestVoteReplyEvent")
	}
	args := re.args
	reply := re.reply
	switch {
	case maybeBecomeFollower(r, args.Term, false):
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", args.GetTerm(),
			"from", "candidate",
			"to", "follower",
			"reason", "find new term")
		return
	case args.Term != r.PersistState.CurrentTerm:
		return
	case reply.VoteGranted:
		r.electionTimer = time.After(electionTimeout())
		r.grantedVote++
		slog.Debug(
			"Get voted",
			"me", r.me,
			"term", args.GetTerm(),
			"state", "candidate")
	}
	majority := len(r.peers) / 2
	if r.grantedVote > int32(majority) {
		r.state = leader
		slog.Debug(
			"Raft state change",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"from", "candidate",
			"to", "leader",
			"reason", "won election")
	}
}

func electionTimeout() time.Duration {
	return time.Duration(300+(rand.Int63()%100)) * time.Millisecond
}

func stateCandidate(ctx context.Context, r *Raft) stateFunc {
	handlers := map[string]stateHandleEvent{
		"sendHeartbeatEvent":        emptyHandler,
		"appendEntriesEvent":        candidateHandleAppendEntries,
		"appendEntriesReplyEvent":   emptyHandler,
		"installSnapshotEvent":      candidateHandleInstallSnapshot,
		"installSnapshotReplyEvent": emptyHandler,
		"startElectionEvent":        candidateHandleStartElection,
		"requestVoteEvent":          candidateHandleRequestVote,
		"requestVoteReplyEvent":     candidateHandleRequestVoteReply,
		"snapshotEvent":             handleSnapshotEvent,
		"startEvent":                handleStart,
		"getStateEvent":             handleGetState,
		"PersistBytesEvent":         handlePersistBytes,
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	candidateHandleStartElection(ctx, r, &startElectionEvent{})
	r.electionTimer = time.After(electionTimeout())
	for {
		applyCh, applyMsg := prepareApply(r)
		select {
		case e := <-r.eQ:
			handler, ok := handlers[e.name()]
			if !ok {
				panic(fmt.Sprintf("no handler registered for %s", e.name()))
			}
			handler(ctx, r, e)
		case <-r.electionTimer:
			candidateHandleStartElection(ctx, r, &startElectionEvent{})
			r.electionTimer = time.After(electionTimeout())
		case applyCh <- applyMsg:
			if applyMsg.SnapshotValid {
				slog.Debug(
					"Apply",
					"me", r.me,
					"term", r.PersistState.CurrentTerm,
					"state", "candidate",
					"type", "snapshot",
					"index", applyMsg.SnapshotIndex)
				r.lastApplied = int32(applyMsg.SnapshotIndex)
			} else {
				slog.Debug(
					"Apply",
					"me", r.me,
					"term", r.PersistState.CurrentTerm,
					"state", "candidate",
					"type", "command",
					"index", applyMsg.CommandIndex)
				r.lastApplied = int32(applyMsg.CommandIndex)
			}
		case <-ctx.Done():
			return nil
		}
		metricCurrentTerm.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.CurrentTerm))
		switch r.state {
		case leader:
			return stateLeader
		case candidate:
			continue
		case follower:
			return stateFollower
		default:
			panic("unknown raft state")
		}
	}
}

func followerHandleAppendEntries(ctx context.Context, r *Raft, e raftEvent) {
	ae, ok := e.(*appendEntriesEvent)
	if !ok {
		panic("not an appendEntriesEvent")
	}

	select {
	case <-ctx.Done():
		return
	default:
		// Continue
	}

	args := ae.args
	reply := ae.reply
	if args.Term < r.PersistState.CurrentTerm {
		reply.Term = r.PersistState.CurrentTerm
		reply.PrevLogIndex = -1
		reply.XTerm = -1
		reply.XIndex = -1
		reply.Success = false
		close(ae.done)
		slog.Debug(
			"Reject AppendEntries request",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"reason", "old term",
			"request term", args.GetTerm(),
			"source", args.GetLeader())
		return
	}
	r.PersistState.CurrentTerm = args.GetTerm()
	r.electionTimer = time.After(electionTimeout())
	last := len(r.PersistState.Logs) - 1
	if r.PersistState.Logs[last].Index < args.PrevLogIndex {
		reply.Term = r.PersistState.CurrentTerm
		reply.PrevLogIndex = r.PersistState.Logs[last].Index
		reply.XTerm = -1
		reply.XIndex = -1
		reply.Success = false
		close(ae.done)
		slog.Debug(
			"Reject AppendEntrie request",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"reason", "missing logs",
			"last log", r.PersistState.Logs[last].Index,
			"provided index", args.PrevLogIndex,
			"source", args.GetLeader())
		return
	}

	// Remove entries before snapshot
	if len(args.Entries) > 0 {
		right := args.Entries[len(args.Entries)-1].Index
		if right <= r.PersistState.Snapshot.LastIndex {
			args.Entries = []*LogEntry{}
			args.PrevLogIndex = r.PersistState.Snapshot.LastIndex
			args.PrevLogTerm = r.PersistState.Snapshot.LastTerm
		} else {
			i := r.PersistState.Snapshot.LastIndex - args.Entries[0].Index
			if i >= 0 {
				args.PrevLogIndex = args.Entries[i].Index
				args.PrevLogTerm = args.Entries[i].Term
				args.Entries = args.Entries[i+1:]
			}
		}
	}

	if args.PrevLogIndex < r.PersistState.Logs[0].Index {
		// this is an old request
		reply.Term = r.PersistState.CurrentTerm
		reply.PrevLogIndex = -1
		reply.XTerm = -1
		reply.XIndex = -1
		reply.Success = false
		close(ae.done)
		slog.Debug(
			"Reject AppendEntries request",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"reason", "old request",
			"provided index", args.PrevLogIndex,
			"source", args.GetLeader())
		return
	}

	p := args.PrevLogIndex - r.PersistState.Logs[0].Index
	if r.PersistState.Logs[p].Term != args.PrevLogTerm {
		xTerm := r.PersistState.Logs[p].Term
		xIdx := r.PersistState.Logs[p].Index
		for ; xIdx > r.PersistState.Logs[0].Index; xIdx-- {
			t := r.PersistState.Logs[xIdx-r.PersistState.Logs[0].Index-1].Term
			if t != xTerm {
				break
			}
		}
		reply.Term = r.PersistState.CurrentTerm
		reply.PrevLogIndex = -1
		reply.XTerm = xTerm
		reply.XIndex = xIdx
		reply.Success = false
		close(ae.done)
		slog.Debug(
			"Reject AppendEntries request",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"reason", "invalid term",
			"log term", r.PersistState.Logs[p].Term,
			"provided term", args.PrevLogTerm,
			"xTerm", xTerm,
			"xIndex", xIdx,
			"source", args.GetLeader())
		return
	}

	updatedIdx := args.PrevLogIndex
	if len(args.Entries) > 0 {
		updatedIdx = args.Entries[len(args.Entries)-1].Index
	}
	shouldPersist := false
	for i, entry := range args.Entries {
		if entry.Index > r.PersistState.Logs[last].Index {
			r.PersistState.Logs = append(r.PersistState.Logs, args.Entries[i:]...)
			shouldPersist = true
			break
		} else if t := r.PersistState.Logs[entry.Index-r.PersistState.Logs[0].Index].Term; entry.Term != t {
			pivot := entry.Index - r.PersistState.Logs[0].Index
			r.PersistState.Logs = append(r.PersistState.Logs[:pivot], args.Entries[i:]...)
			shouldPersist = true
			break
		}
	}
	if args.LeaderCommit > r.commitIndex {
		slog.Debug(
			"Commit logs",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"from", r.commitIndex,
			"to", min(args.GetLeaderCommit(), updatedIdx))
		r.commitIndex = min(args.LeaderCommit, updatedIdx)
		metricCommitIndex.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.commitIndex))
	}
	reply.Term = r.PersistState.CurrentTerm
	reply.Success = true
	reply.PrevLogIndex = updatedIdx
	if shouldPersist {
		r.persist()
	}
	lastLogTerm := args.PrevLogTerm
	if len(args.Entries) > 0 {
		lastLogTerm = args.Entries[len(args.Entries)-1].GetTerm()
	}
	slog.Debug(
		"Accept AppendEntries request",
		"me", r.me,
		"term", r.PersistState.CurrentTerm,
		"state", "follower",
		"last log index", updatedIdx,
		"last log term", lastLogTerm,
		"source", args.GetLeader())
	close(ae.done)
}

func followerHandleInstallSnapshot(ctx context.Context, r *Raft, e raftEvent) {
	ie, ok := e.(*installSnapshotEvent)
	if !ok {
		panic("not an installSnapshotEvent")
	}
	args := ie.args
	reply := ie.reply
	s := args.Snapshot
	last := len(r.PersistState.Logs) - 1
	select {
	case <-ctx.Done():
		return
	default: // Continue
	}
	switch {
	case s.LastIndex > r.PersistState.Logs[last].Index:
		r.PersistState.Snapshot = s
		dummy := &LogEntry{Index: s.LastIndex, Term: s.LastTerm}
		r.PersistState.Logs = []*LogEntry{dummy}
		if r.commitIndex < s.LastIndex {
			r.commitIndex = s.LastIndex
			metricCommitIndex.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.commitIndex))
		}
		r.persist()
	case s.LastIndex > r.PersistState.Logs[0].Index:
		r.PersistState.Snapshot = s
		i := s.LastIndex - r.PersistState.Logs[0].Index
		if r.PersistState.Logs[i].Term == s.LastTerm {
			r.PersistState.Logs = r.PersistState.Logs[i:]
		} else {
			dummy := &LogEntry{Index: s.LastIndex, Term: s.LastTerm}
			r.PersistState.Logs = []*LogEntry{dummy}
		}
		if r.commitIndex < s.LastIndex {
			r.commitIndex = s.LastIndex
			metricCommitIndex.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.commitIndex))
		}
		r.persist()
	}

	r.electionTimer = time.After(electionTimeout())
	slog.Debug(
		"Accept InstallSnapshot",
		"me", r.me,
		"term", r.PersistState.CurrentTerm,
		"state", "follower",
		"last index", args.Snapshot.LastIndex,
		"last term", args.Snapshot.LastTerm)
	reply.Term = r.PersistState.CurrentTerm
	reply.Success = true
	close(ie.done)
}

func followerHandleRequestVote(ctx context.Context, r *Raft, e raftEvent) {
	re, ok := e.(*requestVoteEvent)
	if !ok {
		panic("not a requestVoteEvent")
	}
	select {
	case <-ctx.Done():
		return
	default: // Continue
	}
	args := re.args
	if args.Term > r.PersistState.CurrentTerm {
		r.PersistState.CurrentTerm = args.Term
		r.PersistState.VotedFor = -1
		r.persist()
	}
	reply := re.reply
	switch {
	case args.Term < r.PersistState.CurrentTerm:
		reply.Term = r.PersistState.CurrentTerm
		reply.VoteGranted = false
		slog.Debug(
			"Reject vote",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"reason", "old term",
			"provided term", args.GetTerm(),
			"candidate", args.GetCandidate())
	case (r.PersistState.VotedFor == -1 || r.PersistState.VotedFor == args.Candidate) && r.isLogUpToDate(args.LastLogIndex, args.LastLogTerm):
		reply.Term = args.Term
		reply.VoteGranted = true
		r.PersistState.VotedFor = args.Candidate
		r.PersistState.CurrentTerm = args.GetTerm()
		r.persist()
		slog.Debug(
			"Accept vote",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"candidate", args.GetCandidate())
		r.electionTimer = time.After(electionTimeout())
	default:
		reply.Term = args.Term
		reply.VoteGranted = false
		slog.Debug(
			"Reject vote",
			"me", r.me,
			"term", r.PersistState.CurrentTerm,
			"state", "follower",
			"reason", "already voted",
			"voted", r.PersistState.VotedFor,
			"candidate", args.GetCandidate())
	}
	close(re.done)
}

func stateFollower(ctx context.Context, r *Raft) stateFunc {
	handlers := map[string]stateHandleEvent{
		"sendHeartbeatEvent":        emptyHandler,
		"appendEntriesEvent":        followerHandleAppendEntries,
		"appendEntriesReplyEvent":   emptyHandler,
		"installSnapshotEvent":      followerHandleInstallSnapshot,
		"installSnapshotReplyEvent": emptyHandler,
		"startElectionEvent":        emptyHandler,
		"requestVoteEvent":          followerHandleRequestVote,
		"requestVoteReplyEvent":     emptyHandler,
		"snapshotEvent":             handleSnapshotEvent,
		"startEvent":                handleStart,
		"getStateEvent":             handleGetState,
		"PersistBytesEvent":         handlePersistBytes,
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	r.electionTimer = time.After(electionTimeout())
	for {
		applyCh, applyMsg := prepareApply(r)
		select {
		case e := <-r.eQ:
			handler, ok := handlers[e.name()]
			if !ok {
				panic(fmt.Sprintf("no handler registered for %s", e.name()))
			}
			handler(ctx, r, e)
		case <-r.electionTimer:
			slog.Debug(
				"Raft state change",
				"me", r.me,
				"term", r.PersistState.CurrentTerm,
				"from", "follower",
				"to", "candidate",
				"reason", "election timeout")
			r.state = candidate
		case applyCh <- applyMsg:
			if applyMsg.SnapshotValid {
				slog.Debug(
					"Apply",
					"me", r.me,
					"term", r.PersistState.CurrentTerm,
					"state", "follower",
					"type", "snapshot",
					"index", applyMsg.SnapshotIndex)
				r.lastApplied = int32(applyMsg.SnapshotIndex)
			} else {
				slog.Debug(
					"Apply",
					"me", r.me,
					"term", r.PersistState.CurrentTerm,
					"state", "follower",
					"type", "command",
					"index", applyMsg.CommandIndex)
				r.lastApplied = int32(applyMsg.CommandIndex)
			}
		case <-ctx.Done():
			return nil
		}
		metricCurrentTerm.WithLabelValues(strconv.Itoa(int(r.me))).Set(float64(r.CurrentTerm))
		switch r.state {
		case leader:
			return stateLeader
		case candidate:
			return stateCandidate
		case follower:
			continue
		default:
			panic("unknown raft state")
		}
	}
}
