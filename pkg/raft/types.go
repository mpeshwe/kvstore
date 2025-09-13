package raft

import (
	"net"
	"sync"
	"time"

	"kvstore/api"
	"kvstore/internal/transport/server"
)

// import (
// 	"net"
// 	"sync"
// 	"time"

// 	"cse586.raftm/api"
// 	"cse586.raftm/given/server"
// )

type RaftRole int

const (
	Follower RaftRole = iota
	Candidate
	Leader
)

func (r RaftRole) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// // RafTMServer represents the main Raft Server implementation
type RafTMServer struct {
	// Basic Identification
	nodeId int
	config *api.ClusterConfig
	handle *server.Handle

	// Persistent state
	currentTerm int32
	votedFor    *int
	logEntry    []*api.LogEntry

	// RAFT volatile state
	commitLength  int
	currentRole   RaftRole
	currentLeader int

	// Election Fields
	electionTimer  *time.Timer
	votesReceived  map[int]bool
	heartbeatTimer *time.Timer
	sentLength     map[int]int // for each follower
	ackedLength    map[int]int // for each follower

	//State Machine Fields
	stateMachine *StateMachine
	lastApplied  int

	// Client Request fields
	pendingRequests      map[int][]PendingRequest
	queuedClientRequests []QueuedClientRequest
	//shutdown mechanism
	shutdown chan bool

	// Synchronization
	mutex sync.RWMutex

	// Worker Process Jobs
	useWorkers bool // flag to indicate if worker pool is used.
	jobChannel chan *ClientJob
	workerDone chan bool
}

type ClientJob struct {
	Message *api.RafTMMessage
	Address *net.UDPAddr
}

type StateMachine struct {
	store map[string][]byte
	mutex sync.RWMutex
}
type PendingRequest struct {
	sequence    int32
	clientAddr  net.Addr
	logIndex    int
	messageType api.MessageType
}
type QueuedClientRequest struct {
	message    *api.RafTMMessage
	clientAddr net.Addr
	timestamp  time.Time
	retryCount int
}
