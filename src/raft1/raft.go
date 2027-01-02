package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"

	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type srvStatus = int

const (
	Follower srvStatus = iota
	Candidate
	Leader
)

// A Go object implementing a single Raft peer.
type Raft struct {
	// these are four properties that will never be changed
	mu        sync.RWMutex        // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	// current Term of this server
	curTerm int
	// candidate id that this server votedFor
	// -1 stands for not sending any vote
	votedFor int
	// raft server storage
	log []LogEntry

	// channels needed

	// heartbeatChan stores the term for raft server to follow
	// -1 stands for the heartbeat sending from passive receive end
	heartbeatChan       chan int
	voteChan            chan bool
	electionTimeOutChan chan bool
	applyCh             chan raftapi.ApplyMsg
	appplyResCh         chan bool

	// volatile properties

	// raft server's current identity
	status srvStatus

	// two counts
	voteCount atomic.Int64

	// Deprecated
	commitCount atomic.Int64

	// index of highest log entry known to be
	// committed (initialized to 0, increases
	// monotonically)
	commitIndex int

	// index of highest log entry applied to state
	// machine (initialized to 0, increases
	// monotonically)
	lastApplied int

	// volatile state especially for leaders
	// (Reinitialized after election)

	// for each server, index of the next log entry
	// to send to that server (initialized to leader
	// last log index + 1)
	nextIndex []int

	// for each server, index of highest log entry
	// known to be replicated on server
	// (initialized to 0, increases monotonically)
	matchIndex []int
}

type LogEntry struct {
	// may not be used... just in case
	Index   int
	Term    int
	Command any
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool

	// Your code here (3A).
	// no need to Lock its just a curSnapshot
	// the function is acted as a way to observe
	rf.mu.RLock()
	defer rf.mu.RUnlock()

	term = rf.curTerm
	isleader = (rf.status == Leader)

	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	// candidate's term
	Term int
	// candidate which is requesting vote
	CandidateId int

	// candidate related info
	// index of candidate’s last log entry
	LastLogIndex int
	// term of candidate’s last log entry
	LastLogTerm int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).

	// currentTerm
	Term int
	// if candidate received vote
	VoteGranted bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// If a server receives a request with a stale term
	// number, it rejects the request.
	if args.Term < rf.curTerm {
		reply.VoteGranted = false
		reply.Term = rf.curTerm
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Rejected because server curTerm %d > Candidate %d 's term %d ", rf.curTerm, args.CandidateId, args.Term)
		return
	}

	// if one server’s current
	// term is smaller than the other’s, then it updates its current
	// term to the larger value.
	// If a candidate or leader discovers
	// that its term is out of date, it immediately reverts to follower state.
	if args.Term > rf.curTerm {
		// Once turned into a follower, should interrupt current leaderelection
		rf.status = Follower
		// rf.heartbeatChan <- true
		rf.notifyHeartbeat()
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Received RequestVote higher term %d, turned into follower", args.Term)
		rf.curTerm = args.Term
		// when the term goes up votedFor must be reset
		rf.votedFor = -1
	}
	reply.Term = rf.curTerm

	// default to
	// if votedFor is null or candidateId, and candidate’s log is at
	// least as up-to-date as receiver’s log, grant vote
	// the or statement is maybe for some network retry
	//
	// add check if the log is up to date
	// Raft determines which of two logs is more up-to-date
	// by comparing the index and term of the last entries in the
	// logs.
	// If the logs have last entries with different terms, then
	// the log with the later term is more up-to-date.
	// If the logs end with the same term, then whichever log is longer is
	// more up-to-date.

	lastLogTerm := getLastLogTerm(rf)
	candidateHasUpToDateLog := func() bool {
		if lastLogTerm == args.LastLogTerm {
			// compare the log Index
			return args.LastLogIndex > rf.log[len(rf.log)-1].Index
		} else {
			return args.LastLogTerm > lastLogTerm
		}
	}
	if !(rf.votedFor == -1 || rf.votedFor == args.CandidateId) {
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Alreay Voted for other candidate raft server %d,reject requestvote from candidate %d", rf.votedFor, args.CandidateId)
	}

	if !candidateHasUpToDateLog() {
		DPrintfWithServerAndTopic(rf, RaftLab3A, "The candidate %d dont have the up-to-date log, reject the requestvote", args.CandidateId)
	}

	// vote for the candidate

	// Set VotedFor field
	rf.votedFor = args.CandidateId
	DPrintfWithServerAndTopic(rf, RaftLab3A, "Voted for candidate raft server %d", args.CandidateId)

	// become a follower
	// Once turned into a follower, should interrupt current leaderelection
	rf.status = Follower
	// rf.heartbeatChan <- true
	rf.notifyHeartbeat()

	reply.VoteGranted = true
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

type AppendEntriesArgs struct {
	// leaders Term
	Term int
	// so follower can redirect clients
	LeaderId int
	// index of log entry immediately preceding
	// new ones
	PrevLogIndex int
	// term of prevLogIndex entry
	PrevLogTerm int
	// log entries to store (empty for heartbeat;
	// may send more than one for efficiency)
	Entries []LogEntry
	// leader’s commitIndex
	LeaderCommit int
}

type AppendEntriesReply struct {
	// currentTerm, for leader to update itself
	Term int
	// true if follower contained entry matching
	// prevLogIndex and prevLogTerm
	Success bool
}

// RequestAddAppendEntries handles the AppendEntry request
func (rf *Raft) RequestAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Entries == nil {
		DPrintfWithServerAndTopic(rf, RaftHeartbeat, "Received HeartBeat From %d", args.LeaderId)
	} else {
		DPrintfWithServerAndTopic(rf, RaftLab3B, "Received AppendEntriesRequest From %d", args.LeaderId)
	}

	// check the term if the term is stale, reject
	if args.Term < rf.curTerm {
		reply.Success = false
		reply.Term = rf.curTerm
		if args.Entries != nil {
			DPrintfWithServerAndTopic(rf, RaftLab3B, "AppendEntriesRequest from %d with Entry %+v is rejected because the reqTerm is stale", args.LeaderId, args.Entries)
		} else {
			DPrintfWithServerAndTopic(rf, RaftHeartbeat, "AppendEntriesRequest from %d is rejected because the reqTerm is stale", args.LeaderId)
		}
		return
	}

	// if one server’s current
	// term is smaller than the other’s, then it updates its current
	// term to the larger value.
	// If a candidate or leader discovers
	// that its term is out of date, it immediately reverts to follower state.
	if args.Term > rf.curTerm {
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Received AppendEntries higher term %d", args.Term)
		rf.curTerm = args.Term
		// when the term goes up votedFor must be reset
		rf.votedFor = -1
	}

	// Note: RequestAppendEntries means the existence of the leader if not rejected
	// so we should turn rserver into follower state anyway
	// there is a leader and stop curLeaderElection
	rf.status = Follower
	rf.heartbeatChan <- -1

	// handle the LogEntries
	if args.Entries != nil {
		// to check if we should accept the AppendEntry, we can use PrevlogIndex and PrevLogTerm to verify
		// the goal is to keep the logs in order
		rfLatestIndex := len(rf.log) - 1
		// Reply false if log doesn’t contain an entry at prevLogIndex
		// whose term matches prevLogTerm
		// FIXME maybe seperated
		if args.PrevLogIndex > rfLatestIndex || rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
			reply.Success = false
			reply.Term = rf.curTerm
			return
		}

		// If an existing entry conflicts with a new one (same index
		// but different terms), delete the existing entry and all that
		// follow it
		if rfLatestIndex >= args.Entries[0].Index {
			if rf.log[args.Entries[0].Index].Term != args.Entries[0].Term {
				// remove the target log and the logs afterwards
				rf.log = rf.log[:args.Entries[0].Index+1]
			} else {
				// TODO: multiple AppendEntries not supported, maybe needing further checking
				goto EndAppendLog
			}
		}
		DPrintfWithServerAndTopic(rf, RaftLab3B, "Appending new entries %+v", args.Entries)
		rf.log = append(rf.log, args.Entries...)
	EndAppendLog:
	}

	// This should be done in any cases
	// If leaderCommit > commitIndex, set commitIndex =	min(leaderCommit, index of last new entry)
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, len(rf.log)-1)
		// tell the applych these newly commited log
		for idx := rf.lastApplied + 1; idx <= rf.commitIndex; idx++ {
			DPrintfWithServerAndTopic(rf, RaftLab3B, "Follower(maybe not) appling entry %+v to the state machine", rf.log[idx])
			rf.applyCh <- raftapi.ApplyMsg{
				CommandValid: true,
				CommandIndex: rf.log[idx].Index,
				Command:      rf.log[idx].Command,
			}
			rf.lastApplied = idx
		}
	}

	if args.Entries != nil {
		DPrintfWithServerAndTopic(rf, RaftLab3B, "AppendEntriesRequest from %d with Entry %+v is accepted", args.LeaderId, args.Entries)
	} else {
		DPrintfWithServerAndTopic(rf, RaftHeartbeat, "HeartBeat from %d is accepted", args.LeaderId)
	}
	reply.Success = true
	reply.Term = rf.curTerm
}

// func (rf *Raft) applyLogs() {
// 	rf.mu.Lock()
// 	defer rf.mu.Unlock()

// 	for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
// 		rf.applyCh <- raftapi.ApplyMsg{
// 			CommandValid: true,
// 			Command: rf.log[i].Command,
// 			CommandIndex: i,
// 		}
// 		rf.lastApplied = i
// 	}
// }

// maybe these two functions can be merged
func (rf *Raft) sendRequestAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.RequestAppendEntries", args, reply)
	return ok
}

func (rf *Raft) sendHeartBeat(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	// explicitly set Entry Field to nil
	args.Entries = nil
	ok := rf.peers[server].Call("Raft.RequestAppendEntries", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed.
// the second return value is the current
// term.
// the third return value is true if this server believes it is
// the leader.

// TODO : What if this function is called several times in a second?
// First we just assume the frequecy is not very high
// The Entrance for client Request
func (rf *Raft) Start(command any) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	DPrintfWithServerAndTopic(rf, RaftLab3B, "Received command %+v", command)
	term, isLeader = rf.GetState()
	index = len(rf.getCurRfSvcSnapshot().log)
	if !isLeader {
		DPrintfWithServerAndTopic(rf, RaftLab3B, "Not leader discard command %+v", command)
		return index, term, false
	}
	DPrintfWithServerAndTopic(rf, RaftLab3B, "is leader start processing command %+v", command)
	tmpReceiveChan := make(chan bool)

	// Append to its own log storage (need a write lock)
	rf.mu.Lock()
	rfLatestTrm := rf.curTerm
	rf.log = append(rf.log, LogEntry{
		Index:   index,
		Term:    rfLatestTrm,
		Command: command,
	})
	rf.lastApplied++
	rf.mu.Unlock()

	rf.mu.RLock()
	// TODO: better set these values
	entriesToSend := append(make([]LogEntry, 0), LogEntry{
		Index:   index,
		Term:    rfLatestTrm,
		Command: command,
	})
	reqAppendEntryArgTmpl := AppendEntriesArgs{
		LeaderId:     rf.me,
		Entries:      entriesToSend,
		PrevLogIndex: index - 1,
		PrevLogTerm:  rf.log[index-1].Term,
		// mutable in the following retry
		Term:         rfLatestTrm,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.RUnlock()

	// reset the counter
	var tmpCommitCount atomic.Int64
	tmpCommitCount.Store(1)
	// atomic.
	// Create a channel to receive
	// ask the followers to add the log
	go rf.SendRequestEntryToAllPeers(reqAppendEntryArgTmpl, tmpReceiveChan)

	go func() {
		// waiting for Result
		// if it is accepted by quorum
		for <-tmpReceiveChan {
			tmpCommitCount.Add(1)
			if tmpCommitCount.Load() > int64(len(rf.peers)/2) {
				// open a goroutine to receive all other channel
				// TODO to retry indefinitely
				//  retry indefinitely is the foundation for the receiver to receive command in order
				go func() {
					for <-tmpReceiveChan {

					}
				}()
				rf.mu.Lock()

				// Paper §5.3 §5.4
				prevCommitIndex := rf.commitIndex
				rf.commitIndex = max(rf.commitIndex, index)
				// tell the checker to sync message
				for idx := prevCommitIndex; idx <= min(len(rf.log)-1, rf.commitIndex); idx++ {
					DPrintfWithServerAndTopic(rf, RaftLab3B, "Leader Commited command %+v,current leader commitIndex is %d,curLogs are %+v ", command, rf.commitIndex, rf.log)
					rf.applyCh <- raftapi.ApplyMsg{
						CommandValid: true,
						CommandIndex: rf.log[idx].Index,
						Command:      rf.log[idx].Command,
					}
					rf.lastApplied++
				}
				rf.mu.Unlock()
			}
		}
	}()

	// rf.mu.Lock()
	// term = rf.curTerm
	// rf.mu.Unlock()

	DPrintfWithServerAndTopic(rf, RaftLab3B, "Function Start(): leader returning resp index: %d,term: %d,isleader: %t", index, term, isLeader)
	return index, term, isLeader
}

func (rf *Raft) MainLoop() {
	DPrintf("RaftServer %d Start MainLoop", rf.me)
	for {
		// Your code here (3A)
		// pause for a random amount of time between 50 and 350
		// milliseconds.
		// we are going to use channel
		// ms := 50 + (rand.Int63() % 300)
		// time.Sleep(time.Duration(ms) * time.Millisecond)

		rf.mu.RLock()
		state := rf.status
		rf.mu.RUnlock()
		switch state {
		case Follower:
			select {
			case <-rf.voteChan:
				// abandon all the unnecessary vote
			case <-rf.heartbeatChan:
				// do nothing
			case <-rf.electionTimeOutChan:
				// do nothing
			case <-time.After(randomizedTime() * time.Millisecond):
				// note: this channel will be created every time
				// so that we can use this to randomly sleep for a while
				rf.StartOrRetryLeaderElection()
			}
		case Candidate:
			select {
			case <-rf.voteChan:
				rf.voteCount.Add(1)
				if int(rf.voteCount.Load()) > len(rf.peers)/2 {
					rf.voteCount.Store(0)
					rf.CandidateToLeader()
					rf.SendHeartBeatToAllPeers()
				}
			case term := <-rf.heartbeatChan:
				// a leader has been elected
				// turn into Follower and stop election
				rf.CandidateToFollower(term)
			case <-rf.electionTimeOutChan:
				// handle the split vote situation and some unknown corner case
				// retry the LeaderElection

				// check if still is Candidate
				rf.mu.Lock()
				if rf.status != Candidate {
					rf.mu.Unlock()
					break
				}
				rf.mu.Unlock()
				DPrintfWithServerAndTopic(rf, RaftLab3A, "election timeout, retry Leader Election")
				rf.StartOrRetryLeaderElection()
				// DPrintfWithServerAndTopic(rf, "election timeout, back to follower by sending ")
				// rf.CandidateToFollower()
			}
		case Leader:
			select {
			// prevent the stuck of channel
			case <-rf.voteChan:
			case <-rf.electionTimeOutChan:
			// channel for checking the log can be commited
			// case <-rf.applyCh:
			// 	rf.commitCount.Add(1)
			// 	if int(rf.commitCount.Load()) > len(rf.peers)/2 {
			// 		rf.commitCount.Store(0)
			// 		rf.appplyResCh <- true
			// 	}
			//send heartBeatToPeer
			case term := <-rf.heartbeatChan:
				rf.LeaderToFollower(term)
			// a new leader has been elected turn into follower
			// the logic has been implemented in RequestAppendEntries, so we dont have to do anything here
			// TODO: the time duration needs to be more accurate
			case <-time.After(110 * time.Millisecond):
				rf.SendHeartBeatToAllPeers()
			}
		}
	}
}

// prepartionForLeaderElection prepare things for leader election
func (rf *Raft) prepartionForLeaderElection() error {
	// increase the term
	rf.curTerm++
	rf.votedFor = -1

	// turn into candidate mode
	// and vote for itself
	rf.status = Candidate
	rf.votedFor = rf.me

	// setup the electionTimeout chan
	go func() {
		select {
		case <-time.After(500 * time.Millisecond):
			rf.electionTimeOutChan <- true
		}
	}()
	return nil
}

func (rf *Raft) CandidateToFollower(term int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if term != -1 {
		rf.curTerm = term
		rf.votedFor = -1
		rf.status = Follower
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Function: Candidate to follower and updated the rf.curTerm to %d", rf.curTerm)
	} else {
		rf.status = Follower
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Function: Candidate to follower")
	}
}

func (rf *Raft) LeaderToFollower(term int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if term != -1 {
		rf.curTerm = term
		rf.votedFor = -1
		rf.status = Follower
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Function: Leader to follower and updated the rf.curTerm to %d", rf.curTerm)
	} else {
		rf.status = Follower
		DPrintfWithServerAndTopic(rf, RaftLab3A, "Function: Leader to follower")
	}
}

func (rf *Raft) CandidateToLeader() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	DPrintfWithServerAndTopic(rf, RaftLab3A, "Function: Candidate to leader,current term is %d", rf.curTerm)
	rf.status = Leader

	// initialize the Volatile state on leaders (nextIndex matchIndex)
	rf.nextIndex = make([]int, len(rf.peers))
	for i := 0; i < len(rf.peers); i++ {
		rf.nextIndex[i] = len(rf.log)
	}
	rf.matchIndex = make([]int, len(rf.peers))
}

// turn the status into candidate and request for vote
func (rf *Raft) StartOrRetryLeaderElection() {
	DPrintfWithServerAndTopic(rf, RaftLab3A, "Function: StartOrRetryLeaderElection")
	rf.mu.Lock()
	rf.prepartionForLeaderElection()
	rf.mu.Unlock()
	// the status below are all Candidate
	// so sending channel will be processed by the MainLoop

	// check all the votes
	// the candidate already votedfor itself
	// setVoteCountTo1
	rf.voteCount.Store(1)

	// sendRequestVote To all peers
	raftSnapshot := rf.getCurRfSvcSnapshot()
	lastLogTerm := getLastLogTerm(raftSnapshot)

	for serverIdx, _ := range rf.peers {
		// paralell request
		if serverIdx != rf.me {
			go func() {
				// Get the latest term
				reqArgs := &RequestVoteArgs{
					CandidateId:  raftSnapshot.me,
					Term:         raftSnapshot.curTerm,
					LastLogIndex: raftSnapshot.lastApplied,
					LastLogTerm:  lastLogTerm,
				}
				replyStruct := &RequestVoteReply{
					// anotated because of the encoding/gob rules
					// VoteGranted: false,
					// Term: -1,
				}
				DPrintfWithServerAndTopic(rf, RaftLab3A, "Requesting server %d Vote for leader，reqArgs %+v", serverIdx, reqArgs)
				ok := rf.sendRequestVote(serverIdx, reqArgs, replyStruct)
				if ok {
					DPrintfWithServerAndTopic(rf, RaftLab3A, "Received Vote from raft server %d, result is %t，term received is %d", serverIdx, replyStruct.VoteGranted, replyStruct.Term)
				} else {
					DPrintfWithServerAndTopic(rf, RaftLab3A, "The vote failed to send to server %d", serverIdx)
				}
				if ok && replyStruct.VoteGranted {
					rf.voteChan <- true
				}
				if replyStruct.Term > raftSnapshot.curTerm {
					tmp := replyStruct.Term
					rf.heartbeatChan <- tmp
				}
			}()
		}
	}
}

// SendHeartBeatToAllPeers should be called without a lock
func (rf *Raft) SendHeartBeatToAllPeers() {
	raftSnapshot := rf.getCurRfSvcSnapshot()
	DPrintfWithServerAndTopic(rf, RaftHeartbeat, "leader sending heartbeat to all followers")
	for serverIdx, _ := range rf.peers {
		if serverIdx == rf.me {
			continue
		}

		go func() {
			reply := &AppendEntriesReply{
				// anotated because of the encoding/gob rules
				// Success: false,
				// Term: -1,
			}
			rf.sendHeartBeat(serverIdx, &AppendEntriesArgs{
				Term: raftSnapshot.curTerm,
				// imutable field
				LeaderId:     rf.me,
				LeaderCommit: raftSnapshot.commitIndex,
			}, reply)

			// handle the AppendEntriesReply
			rf.mu.Lock()
			latestCurterm := rf.curTerm
			rf.mu.Unlock()
			if !reply.Success && reply.Term > latestCurterm {
				tmp := reply.Term
				rf.heartbeatChan <- tmp
			}
		}()
	}
}

// SendRequestEntryToAllPeers should be called without a lock
func (rf *Raft) SendRequestEntryToAllPeers(argsTmpl AppendEntriesArgs, resChan chan bool) {
	DPrintfWithServerAndTopic(rf, RaftLab3B, "Sending AppendEntry in ArgTmpl %+v to All peers to request commit.", argsTmpl)
	for serverIdx, _ := range rf.peers {
		if serverIdx == rf.me {
			continue
		}

		go func() {
			args := argsTmpl
			firstTry := false

			// Indefinitely Retry
			// FIXME the retry should use nextIndex and matchIndex not this
			for {
				// update the raft servers status(because these will try indefinitely)
				rf.mu.RLock()
				args.Term = rf.curTerm
				args.LeaderCommit = rf.commitIndex
				rf.mu.RUnlock()

				reply := &AppendEntriesReply{
					// anotated because of the encoding/gob rules
					// Success: false,
					// Term: -1,
				}
				if firstTry {
					DPrintfWithServerAndTopic(rf, RaftLab3B, "Sending AppendEntryArgs to server %d, content is %+v", serverIdx, args)
				} else {
					DPrintfWithServerAndTopic(rf, RaftLab3B, "Resending AppendEntryArgs to server %d, content is %+v", serverIdx, args)
				}
				firstTry = false

				ok := rf.sendRequestAppendEntries(serverIdx, &AppendEntriesArgs{
					Term:         args.Term,
					LeaderId:     args.LeaderId,
					PrevLogIndex: args.PrevLogIndex,
					PrevLogTerm:  args.PrevLogIndex,
					Entries:      args.Entries,
					LeaderCommit: args.LeaderCommit,
				}, reply)
				if ok && reply.Success {
					break
				}
				// handle the AppendEntriesReply If has bigger term
				// TODO: Can be optimized this lock
				rf.mu.Lock()
				latestCurterm := rf.curTerm
				rf.mu.Unlock()

				// a new leader has been elected (not quite)
				if !reply.Success && reply.Term > latestCurterm {
					tmp := reply.Term
					rf.heartbeatChan <- tmp
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			DPrintfWithServerAndTopic(rf, RaftLab3B, "Got a yes AppendEntry response from server %d for entry %+v", serverIdx, args.Entries)
			resChan <- true
		}()
	}
}

// getCurRfSvcSnapshot should be called without a lock
func (rf *Raft) getCurRfSvcSnapshot() *Raft {
	rf.mu.RLock()
	defer rf.mu.RUnlock()
	logCopy := make([]LogEntry, 0)
	// deepcopy
	for i := 0; i < len(rf.log); i++ {
		logCopy = append(logCopy, rf.log[i])
	}
	rfcpy := &Raft{
		me:          rf.me,
		curTerm:     rf.curTerm,
		commitIndex: rf.commitIndex,
		lastApplied: rf.lastApplied,
		log:         logCopy,
	}
	return rfcpy
}

// used only cant you need to sendchannel twice in a lock protected function
func (rf *Raft) notifyHeartbeat() {
	select {
	case rf.heartbeatChan <- -1:
	default:
	}
}

// maybe using a Raft Server Field to replace this function
func getLastLogTerm(rf *Raft) int {
	lastLogTerm := rf.log[len(rf.log)-1].Term
	return lastLogTerm
}

// 50 - 350 random time of Duration
func randomizedTime() time.Duration {
	return time.Duration(140 + (rand.Int63() % 300))
}

func randomizedTime2() time.Duration {
	return 300 + time.Duration(150+(rand.Int63()%150))
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order.
// persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any.
// applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).

	// because it is zero indexed, we should insert dummy logs to make sure that all the logs are synced
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.curTerm = 0
	rf.log = make([]LogEntry, 0)
	rf.log = append(rf.log, LogEntry{
		Index:   0,
		Term:    0,
		Command: 0,
	})
	rf.status = Follower
	rf.votedFor = -1

	// channels needed
	rf.heartbeatChan = make(chan int)
	rf.voteChan = make(chan bool)
	rf.electionTimeOutChan = make(chan bool)
	rf.applyCh = applyCh
	rf.appplyResCh = make(chan bool)

	// initialize volatile state on leaders
	// to avoid some potential problems
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.MainLoop()

	return rf
}
