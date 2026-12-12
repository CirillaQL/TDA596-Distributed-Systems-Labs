package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//
// Design invariants shared by 2A–2D (see comments below):
//   1. rf.log[0] is always a sentinel entry. In 2A–2C it is {Term:0, Index:0};
//      in 2D it becomes {Term:lastIncludedTerm, Index:lastIncludedIndex}.
//      Never index rf.log with a logical index directly; use the helpers
//      baseIndex / lastLogIndex / lastLogTerm / termAt / entryAt / entriesFrom.
//   2. One mutex (rf.mu). Never hold it while calling an RPC or while sending
//      on applyCh (the 2D tester calls rf.Snapshot() from the applyCh reader).
//   3. A single applier goroutine delivers everything to applyCh, in order.
//   4. rf.persist() is called right after every change to currentTerm,
//      votedFor or log, so 2C only needs to fill in persist/readPersist.
//

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// ---------------------------------------------------------------------------
// Constants and basic types
// ---------------------------------------------------------------------------

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

const (
	heartbeatInterval  = 100 * time.Millisecond // <= 10 heartbeats per second
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 500 * time.Millisecond
	tickerInterval     = 20 * time.Millisecond
	votedForNone       = -1
)

// LogEntry is sent over RPC and persisted, so all fields are exported.
type LogEntry struct {
	Term    int
	Index   int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Persistent state on all servers (Figure 2). Persisted in 2C.
	currentTerm int
	votedFor    int
	log         []LogEntry // log[0] is the sentinel / snapshot boundary

	// Volatile state on all servers.
	commitIndex int
	lastApplied int

	// Volatile state on leaders (reinitialized after election).
	nextIndex  []int
	matchIndex []int

	// Implementation state.
	state            State
	electionDeadline time.Time
	applyCh          chan ApplyMsg
	applyCond        *sync.Cond // signalled when commitIndex advances (or a snapshot is pending in 2D)

	// 2D: latest snapshot bytes; passed to persister.Save() together with raftstate.
	snapshot        []byte
	pendingSnapshot *ApplyMsg
	// TODO(2D): pending snapshot received through InstallSnapshot, to be
	// delivered by the applier, e.g.
	//   pendingSnapshot      []byte
	//   pendingSnapshotTerm  int
	//   pendingSnapshotIndex int
}

// ---------------------------------------------------------------------------
// Log index helpers (the only code that knows log[0] is a sentinel)
// ---------------------------------------------------------------------------

func (rf *Raft) baseIndex() int    { return rf.log[0].Index }
func (rf *Raft) lastLogIndex() int { return rf.log[len(rf.log)-1].Index }
func (rf *Raft) lastLogTerm() int  { return rf.log[len(rf.log)-1].Term }

// entryAt returns the entry at logical index idx. Requires baseIndex() <= idx <= lastLogIndex().
func (rf *Raft) entryAt(idx int) LogEntry { return rf.log[idx-rf.baseIndex()] }

// termAt returns the term of the entry at logical index idx. Same precondition as entryAt.
func (rf *Raft) termAt(idx int) int { return rf.log[idx-rf.baseIndex()].Term }

// entriesFrom returns a fresh copy of entries [idx, lastLogIndex], safe to use without the lock.
func (rf *Raft) entriesFrom(idx int) []LogEntry {
	src := rf.log[idx-rf.baseIndex():]
	out := make([]LogEntry, len(src))
	copy(out, src)
	return out
}

// isLogUpToDate implements the election restriction of §5.4.1.
func (rf *Raft) isLogUpToDate(lastTerm, lastIndex int) bool {
	myTerm := rf.lastLogTerm()
	return lastTerm > myTerm || (lastTerm == myTerm && lastIndex >= rf.lastLogIndex())
}

// ---------------------------------------------------------------------------
// State transitions (call with rf.mu held)
// ---------------------------------------------------------------------------

func randomElectionTimeout() time.Duration {
	return electionTimeoutMin +
		time.Duration(rand.Int63n(int64(electionTimeoutMax-electionTimeoutMin)))
}

func (rf *Raft) resetElectionTimer() {
	rf.electionDeadline = time.Now().Add(randomElectionTimeout())
}

// becomeFollower steps down. votedFor is cleared only when the term advances.
func (rf *Raft) becomeFollower(term int) {
	rf.state = Follower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = votedForNone
		rf.persist()
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = Leader
	last := rf.lastLogIndex()
	for i := range rf.peers {
		rf.nextIndex[i] = last + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = last
	// Send heartbeats immediately to assert leadership.
	rf.broadcastAppendEntries()
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// ---------------------------------------------------------------------------
// Persistence (2C)
// ---------------------------------------------------------------------------

func (rf *Raft) persist() {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)

	if e.Encode(rf.currentTerm) != nil ||
		e.Encode(rf.votedFor) != nil ||
		e.Encode(rf.log) != nil {
		panic("failed to encode Raft state")
	}

	rf.persister.Save(w.Bytes(), rf.snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}

	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var currentTerm int
	var votedFor int
	var log []LogEntry

	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil {
		panic("failed to decode Raft state")
	}

	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.log = log
}

// ---------------------------------------------------------------------------
// Snapshots (2D)
// ---------------------------------------------------------------------------

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.baseIndex() || index > rf.lastApplied {
		return
	}

	term := rf.termAt(index)

	newLog := []LogEntry{
		{Term: term, Index: index, Command: nil},
	}

	newLog = append(newLog, rf.entriesFrom(index+1)...)

	rf.log = newLog
	rf.snapshot = snapshot

	rf.persist()
}

//func (rf *Raft) Snapshot(index int, snapshot []byte) {
// TODO(2D):
//   rf.mu.Lock(); defer rf.mu.Unlock()
//   if index <= rf.baseIndex() || index > rf.lastApplied { return }
//   build a NEW slice starting at index (so the old array can be GC'd),
//   with log[0] = {Term: termAt(index), Index: index, Command: nil};
//   rf.snapshot = snapshot; rf.persist()
//}

// InstallSnapshot RPC (Figure 13, without offset/chunking).
type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		return
	}

	rf.becomeFollower(args.Term)
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	index := args.LastIncludedIndex
	term := args.LastIncludedTerm

	if index <= rf.commitIndex {
		return
	}

	newLog := []LogEntry{
		{Term: term, Index: index, Command: nil},
	}

	if index >= rf.baseIndex() &&
		index <= rf.lastLogIndex() &&
		rf.termAt(index) == term {

		newLog = append(newLog, rf.entriesFrom(index+1)...)
	}

	rf.log = newLog
	rf.snapshot = append([]byte(nil), args.Data...)
	rf.commitIndex = index

	rf.persist()

	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      rf.snapshot,
		SnapshotIndex: index,
		SnapshotTerm:  term,
	}

	rf.applyCond.Signal()
}

// sendInstallSnapshotTo is used by the leader when nextIndex[peer] <= baseIndex().
// Called with rf.mu held; must not block.

func (rf *Raft) sendInstallSnapshotTo(peer int) {
	args := InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.baseIndex(),
		LastIncludedTerm:  rf.termAt(rf.baseIndex()),
		Data:              rf.snapshot,
	}

	go func() {
		var reply InstallSnapshotReply

		ok := rf.peers[peer].Call(
			"Raft.InstallSnapshot", &args, &reply)

		if !ok {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()

		if reply.Term > rf.currentTerm {
			rf.becomeFollower(reply.Term)
			return
		}

		if rf.state != Leader || rf.currentTerm != args.Term {
			return
		}

		if args.LastIncludedIndex > rf.matchIndex[peer] {
			rf.matchIndex[peer] = args.LastIncludedIndex
		}

		if rf.matchIndex[peer]+1 > rf.nextIndex[peer] {
			rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		}
	}()
}

// ---------------------------------------------------------------------------
// RequestVote RPC (2A, 2B)
// ---------------------------------------------------------------------------

// field names must start with capital letters!
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// field names must start with capital letters!
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}
	if (rf.votedFor == votedForNone || rf.votedFor == args.CandidateId) &&
		rf.isLogUpToDate(args.LastLogTerm, args.LastLogIndex) {
		rf.votedFor = args.CandidateId
		rf.persist()
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
}

// The labrpc package simulates a lossy network. Call() is guaranteed to
// return (perhaps after a delay) unless the handler on the other side never
// returns, so no extra timeouts are needed. Never call with rf.mu held.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// startElection begins a new term as candidate. Called with rf.mu held.
func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persist()
	rf.resetElectionTimer()

	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}
	votes := 1 // vote for self; protected by rf.mu

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			reply := RequestVoteReply{}
			if !rf.sendRequestVote(peer, &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				return
			}
			// Drop stale replies from an earlier term or after the election ended.
			if rf.state != Candidate || rf.currentTerm != args.Term || !reply.VoteGranted {
				return
			}
			votes++
			if votes > len(rf.peers)/2 {
				rf.becomeLeader()
			}
		}(peer)
	}
}

// ---------------------------------------------------------------------------
// AppendEntries RPC (2A heartbeats, 2B replication)
// ---------------------------------------------------------------------------

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	// Fast log backtracking (paper pp. 7–8):
	XTerm  int // term of the conflicting entry, or -1 if follower's log is too short
	XIndex int // first index the follower has with term XTerm
	XLen   int // follower's log length (lastLogIndex + 1)
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Success = false
	reply.XTerm, reply.XIndex, reply.XLen = -1, -1, -1

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	// Valid leader for this term: step down (also turns a Candidate into a Follower).
	rf.becomeFollower(args.Term)
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	// 1. Consistency check on PrevLogIndex/PrevLogTerm.

	if args.PrevLogIndex < rf.baseIndex() {
		skip := rf.baseIndex() - args.PrevLogIndex

		if skip > len(args.Entries) {
			reply.XLen = rf.baseIndex() + 1
			return
		}

		if args.Entries[skip-1].Term != rf.termAt(rf.baseIndex()) {
			reply.XLen = rf.baseIndex() + 1
			return
		}

		args.Entries = args.Entries[skip:]
		args.PrevLogIndex = rf.baseIndex()
		args.PrevLogTerm = rf.termAt(rf.baseIndex())
	}

	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.XLen = rf.lastLogIndex() + 1
		return
	}
	if t := rf.termAt(args.PrevLogIndex); t != args.PrevLogTerm {
		reply.XTerm = t
		i := args.PrevLogIndex
		for i-1 > rf.baseIndex() && rf.termAt(i-1) == t {
			i--
		}
		reply.XIndex = i
		reply.XLen = rf.lastLogIndex() + 1
		return
	}

	// 2. Merge entries. Truncate only on a real conflict, so a delayed/reordered
	//    AppendEntries cannot erase entries appended by a later one.
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx > rf.lastLogIndex() || rf.termAt(idx) != e.Term {
			cut := idx - rf.baseIndex()
			rf.log = append(rf.log[:cut:cut], args.Entries[i:]...)
			rf.persist()
			break
		}
	}

	// 3. Advance commitIndex, bounded by the last entry this RPC vouched for.
	if args.LeaderCommit > rf.commitIndex {
		lastNew := args.PrevLogIndex + len(args.Entries)
		target := args.LeaderCommit

		if lastNew < target {
			target = lastNew
		}

		if target > rf.commitIndex {
			rf.commitIndex = target
			rf.applyCond.Signal()
		}
	}
	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

// broadcastAppendEntries sends AppendEntries (or heartbeats) to every peer.
// Called with rf.mu held; does not block.
func (rf *Raft) broadcastAppendEntries() {
	for peer := range rf.peers {
		if peer != rf.me {
			rf.replicateTo(peer)
		}
	}
}

// replicateTo sends one round of AppendEntries to peer. Called with rf.mu held.
func (rf *Raft) replicateTo(peer int) {
	if rf.state != Leader {
		return
	}
	if rf.nextIndex[peer] <= rf.baseIndex() {
		// The entries the follower needs were compacted into the snapshot.
		rf.sendInstallSnapshotTo(peer) // 2D
		return
	}
	prev := rf.nextIndex[peer] - 1
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prev,
		PrevLogTerm:  rf.termAt(prev),
		Entries:      rf.entriesFrom(prev + 1),
		LeaderCommit: rf.commitIndex,
	}
	go func() {
		reply := AppendEntriesReply{}
		if !rf.sendAppendEntries(peer, &args, &reply) {
			return
		}
		rf.mu.Lock()
		defer rf.mu.Unlock()
		rf.handleAppendEntriesReply(peer, &args, &reply)
	}()
}

// handleAppendEntriesReply is called with rf.mu held.
func (rf *Raft) handleAppendEntriesReply(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	if rf.state != Leader || rf.currentTerm != args.Term {
		return // stale reply
	}

	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}
		if rf.matchIndex[peer]+1 > rf.nextIndex[peer] {
			rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		}
		rf.advanceCommitIndex()
		return
	}

	// Rejected on log inconsistency. Ignore if nextIndex already moved on
	// (another reply was processed since this RPC was sent).
	if rf.nextIndex[peer] != args.PrevLogIndex+1 {
		return
	}
	next := reply.XLen
	if reply.XTerm != -1 {
		next = reply.XIndex
		// If the leader has XTerm, jump just past its last entry for XTerm.
		for i := rf.lastLogIndex(); i > rf.baseIndex(); i-- {
			if t := rf.termAt(i); t == reply.XTerm {
				next = i + 1
				break
			} else if t < reply.XTerm {
				break
			}
		}
	}
	if next < 1 {
		next = 1
	}
	if next > rf.lastLogIndex()+1 {
		next = rf.lastLogIndex() + 1
	}
	if next <= rf.matchIndex[peer] {
		next = rf.matchIndex[peer] + 1
	}
	rf.nextIndex[peer] = next
	// Retry right away instead of waiting for the next heartbeat.
	rf.replicateTo(peer)
}

// advanceCommitIndex finds the largest N > commitIndex with log[N].term ==
// currentTerm replicated on a majority (Figure 2, §5.4.2). Called with rf.mu held.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex && rf.termAt(n) == rf.currentTerm; n-- {
		count := 0
		for i := range rf.peers {
			if rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			rf.applyCond.Signal()
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Start / Kill
// ---------------------------------------------------------------------------

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.killed() || rf.state != Leader {
		return -1, rf.currentTerm, false
	}
	index := rf.lastLogIndex() + 1
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Index: index, Command: command})
	rf.persist()
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	// Replicate now rather than waiting for the next heartbeat.
	rf.broadcastAppendEntries()
	return index, rf.currentTerm, true
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. long-running loops check killed().
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Wake the applier so it can exit. Taking the lock avoids a lost wakeup
	// between its killed() check and Wait().
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// ---------------------------------------------------------------------------
// Background goroutines
// ---------------------------------------------------------------------------

// ticker starts an election when the election timeout expires.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.state != Leader && time.Now().After(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mu.Unlock()
		time.Sleep(tickerInterval)
	}
}

// heartbeater sends periodic AppendEntries while this peer is leader.
func (rf *Raft) heartbeater() {
	for !rf.killed() {
		time.Sleep(heartbeatInterval)
		rf.mu.Lock()
		if rf.state == Leader {
			rf.broadcastAppendEntries()
		}
		rf.mu.Unlock()
	}
}

// applier is the only goroutine that writes to applyCh, so committed entries
// (and, in 2D, snapshots) are delivered strictly in order. It never holds
// rf.mu while sending.

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()

		for !rf.killed() &&
			rf.pendingSnapshot == nil &&
			rf.commitIndex <= rf.lastApplied {

			rf.applyCond.Wait()
		}

		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		if rf.pendingSnapshot != nil {
			msg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.lastApplied = msg.SnapshotIndex

			rf.mu.Unlock()
			rf.applyCh <- msg
			continue
		}

		index := rf.lastApplied + 1
		e := rf.entryAt(index)

		rf.lastApplied = index

		rf.mu.Unlock()

		rf.applyCh <- ApplyMsg{
			CommandValid: true,
			Command:      e.Command,
			CommandIndex: e.Index,
		}
	}
}

// 		// TODO(2D): if pendingSnapshot != nil, send ApplyMsg{SnapshotValid: true, ...}
// 		// first, set lastApplied = max(lastApplied, pendingSnapshotIndex), clear it,
// 		// and continue. Also guard lastApplied+1 > baseIndex() below.

// 		start, end := rf.lastApplied+1, rf.commitIndex
// 		msgs := make([]ApplyMsg, 0, end-start+1)
// 		for i := start; i <= end; i++ {
// 			e := rf.entryAt(i)
// 			msgs = append(msgs, ApplyMsg{
// 				CommandValid: true,
// 				Command:      e.Command,
// 				CommandIndex: e.Index,
// 			})
// 		}
// 		rf.mu.Unlock()

// 		for _, m := range msgs {
// 			rf.applyCh <- m
// 		}

// 		rf.mu.Lock()
// 		// max(): in 2D a snapshot may have moved lastApplied forward meanwhile.
// 		if end > rf.lastApplied {
// 			rf.lastApplied = end
// 		}
// 		rf.mu.Unlock()
// 	}
// }

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.currentTerm = 0
	rf.votedFor = votedForNone
	rf.log = []LogEntry{{Term: 0, Index: 0, Command: nil}} // sentinel
	rf.state = Follower
	rf.applyCh = applyCh
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	rf.snapshot = persister.ReadSnapshot() //2D

	// TODO(2D): rf.snapshot = persister.ReadSnapshot(); entries up to
	// baseIndex() are in the snapshot, so start applying after it.
	rf.commitIndex = rf.baseIndex()
	rf.lastApplied = rf.baseIndex()

	rf.resetElectionTimer()

	go rf.ticker()
	go rf.heartbeater()
	go rf.applier()

	return rf
}
