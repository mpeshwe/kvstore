// Raft server core implementation for kvstore.

package raft

import (
	"fmt"
	"log"

	"kvstore/api"
	"kvstore/internal/transport/server"
)

// NewStateMachine creates a new state machine

// Apply applies a log entry to the state machine

// NewRafTMServer creates the new server numbered n out of the list of
// servers in cfg, with the timeout parameters specified in cfg.  The
// new server should be listening for incoming messages before it
// returns from this function.
func NewRafTMServer(n int, cfg *api.ClusterConfig) (api.RafTMServer, error) {
	// Validate inputs
	if n < 0 || n >= len(cfg.Servers) {
		return nil, fmt.Errorf("invalid server index %d for %d servers", n, len(cfg.Servers))
	}

	// Create the server struct
	s := &RafTMServer{
		nodeId:        n,
		config:        cfg,
		currentTerm:   0,
		votedFor:      nil,
		logEntry:      make([]*api.LogEntry, 0),
		commitLength:  0,
		currentRole:   Follower,
		currentLeader: -1,
		shutdown:      make(chan bool, 1),
		stateMachine:  NewStateMachine(),
		lastApplied:   0,

		pendingRequests: make(map[int][]PendingRequest),
		votesReceived:   make(map[int]bool),
		electionTimer:   nil, // Will be initialized below
	}

	// Create UDP server handle
	var err error
	s.handle, err = server.New(cfg.Servers[n])
	if err != nil {
		return nil, fmt.Errorf("failed to create server: %v", err)
	}

	s.resetElectionTimer()
	// Start the server loop
	go s.serverLoop()

	log.Printf("RafTM Server %d started, listening on %s", n, cfg.Servers[n])
	return s, nil

}
func (s *RafTMServer) serverLoop() {
	log.Printf("Server %d: Starting server loop", s.nodeId)

	for {
		// Build select cases dynamically
		if s.heartbeatTimer != nil {
			// Include heartbeat timer if it exists
			select {
			case msg := <-s.handle.C:
				s.handleIncomingMessage(msg)
			case <-s.electionTimer.C:
				s.handleElectionTimeout()
			case <-s.heartbeatTimer.C:
				s.handleHeartbeatTimeout()
			case <-s.shutdown:
				log.Printf("Server %d: Shutting down server loop", s.nodeId)
				return
			}
		} else {
			// No heartbeat timer case
			select {
			case msg := <-s.handle.C:
				s.handleIncomingMessage(msg)
			case <-s.electionTimer.C:
				s.handleElectionTimeout()
			case <-s.shutdown:
				log.Printf("Server %d: Shutting down server loop", s.nodeId)
				return
			}
		}
	}
}
func (s *RafTMServer) handleIncomingMessage(msg *server.Message) {
	// Handle nil message
	if msg == nil {
		log.Printf("Server %d: Received shutdown signal", s.nodeId)
		s.shutdown <- true
		return
	}

	raftMsg := &msg.M

	log.Printf("Server %d: Received message from %s", s.nodeId, msg.A)
	log.Printf("Server %d: Message type: %v, Term: %d, Sender: %d",
		s.nodeId, raftMsg.Type, raftMsg.Term, raftMsg.Sender)

	// Update term if we receive a higher term
	s.updateTerm(raftMsg.Term)

	// Route messages based on type
	switch raftMsg.Type {
	case api.MessageType_VOTE_REQUEST:
		s.handleVoteRequest(raftMsg, msg.A)
	case api.MessageType_VOTE_REPLY:
		s.handleVoteReply(raftMsg)
	case api.MessageType_APPEND:
		s.handleAppendEntries(raftMsg, msg.A)
	case api.MessageType_APPEND_REPLY:
		s.handleAppendReply(raftMsg)
	case api.MessageType_SET_VALUE:
		s.handleSetValue(raftMsg, msg.A)
	case api.MessageType_GET_VALUE:
		s.handleGetValue(raftMsg, msg.A)
	default:
		log.Printf("Server %d: Unhandled message type: %v", s.nodeId, raftMsg.Type)
	}
}

// Shutdown stops the server
func (s *RafTMServer) Shutdown() error {
	log.Printf("Server %d: Shutdown requested", s.nodeId)

	s.mutex.Lock()
	defer s.mutex.Unlock()
	// Stop election timer
	if s.electionTimer != nil {
		s.electionTimer.Stop()
	}
	// Stop heartbeat timers
	if s.heartbeatTimer != nil {
		s.heartbeatTimer.Stop()
	}

	// Close the UDP handle
	if s.handle != nil {
		s.handle.Close()
	}

	// Signal shutdown
	select {
	case s.shutdown <- true:
	default:
		// Channel already has a value or is closed
	}

	return nil
}
