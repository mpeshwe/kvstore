package raft

import (
	"log"
	"net"

	"kvstore/api"
)

// import (
// 	"log"
// 	"net"

// 	"cse586.raftm/api"
// )

// // updateTerm updates current term and becomes follower if necessary
func (s *RafTMServer) updateTerm(term int32) {
	// s.mutex.Lock()
	// defer s.mutex.Unlock()

	if term > s.currentTerm {
		log.Printf("Server %d: Updating term from %d to %d", s.nodeId, s.currentTerm, term)
		s.currentTerm = term
		s.votedFor = nil
		s.becomeFollower(-1)
	}
}

// becomeFollower transitions to follower state
func (s *RafTMServer) becomeFollower(leaderId int) {
	s.currentRole = Follower
	s.currentLeader = leaderId
	log.Printf("Server %d: Became follower, leader: %d", s.nodeId, leaderId)
}

func (s *RafTMServer) becomeLeader() {
	log.Printf("Server %d: Became leader for term %d", s.nodeId, s.currentTerm)
	s.currentRole = Leader
	s.currentLeader = s.nodeId

	// Initialize leader state
	s.initializeLeaderState()
	s.appendLeaderMarker()

	// PROCESS QUEUED CLIENT REQUESTS
	s.processQueuedClientRequests()

	// Send heartbeats and start timer
	s.sendHeartbeats()
	s.startHeartbeatTimer()
}

// // becomeCandidate transitions to candidate state
func (s *RafTMServer) becomeCandidate() {
	s.currentRole = Candidate
	s.currentTerm++
	s.votedFor = &s.nodeId
	s.currentLeader = -1

	// Clear previous votes
	s.votesReceived = make(map[int]bool)

	log.Printf("Server %d: Became candidate for term %d", s.nodeId, s.currentTerm)
}

func (s *RafTMServer) startElection() {
	log.Printf("Server %d: Starting election (will be term %d)", s.nodeId, s.currentTerm+1)

	// Become candidate
	s.becomeCandidate()

	// Vote for ourselves
	s.votesReceived[s.nodeId] = true

	// Send vote requests to all other servers
	s.sendVoteRequests()

	// Check if we have majority (single server cluster case)
	if s.hasMajority() {
		log.Printf("Server %d: Won election immediately!", s.nodeId)
		s.becomeLeader()
	} else {
		log.Printf("Server %d: Election in progress, waiting for votes (term %d)", s.nodeId, s.currentTerm)
	}
}
func (s *RafTMServer) sendVoteRequests() {
	lastLogIndex := len(s.logEntry)
	var lastLogTerm int32 = 0
	if lastLogIndex > 0 {
		lastLogTerm = s.logEntry[lastLogIndex-1].Term
	}

	voteRequest := &api.RafTMMessage{
		Type:      api.MessageType_VOTE_REQUEST,
		Term:      s.currentTerm,
		Sender:    int32(s.nodeId),
		PrevIndex: int32(lastLogIndex),
		PrevTerm:  lastLogTerm,
	}

	// Send to all other servers
	sentRequests := 0
	for i, serverAddr := range s.config.Servers {
		if i != s.nodeId {
			log.Printf("Server %d: Sending vote request to server %d (%s)", s.nodeId, i, serverAddr)
			err := s.handle.Send(voteRequest, serverAddr)
			if err != nil {
				log.Printf("Server %d: Failed to send vote request to server %d: %v", s.nodeId, i, err)
			} else {
				sentRequests++
			}
		}
	}

	log.Printf("Server %d: Sent %d vote requests, waiting for replies", s.nodeId, sentRequests)
}

// // handleVoteRequest processes VOTE_REQUEST messages
func (s *RafTMServer) handleVoteRequest(msg *api.RafTMMessage, senderAddr net.Addr) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	log.Printf("Server %d: Processing vote request from %d, term %d", s.nodeId, msg.Sender, msg.Term)
	senderId := int(msg.Sender)
	// Check if we can vote for this candidate
	canVote := (s.votedFor == nil || *s.votedFor == senderId)
	logOk := s.checkLogUpToDate(int(msg.PrevIndex), msg.PrevTerm)

	voteGranted := canVote && logOk && msg.Term == s.currentTerm

	if voteGranted {
		s.votedFor = &senderId
		log.Printf("Server %d: Granted vote to %d for term %d", s.nodeId, msg.Sender, msg.Term)
	} else {
		log.Printf("Server %d: Denied vote to %d for term %d (canVote=%t, logOk=%t)",
			s.nodeId, msg.Sender, msg.Term, canVote, logOk)
	}

	// Send vote reply
	voteReply := &api.RafTMMessage{
		Type:    api.MessageType_VOTE_REPLY,
		Term:    s.currentTerm,
		Sender:  int32(s.nodeId),
		Success: voteGranted,
	}

	err := s.handle.Send(voteReply, senderAddr)
	if err != nil {
		log.Printf("Server %d: Failed to send vote reply: %v", s.nodeId, err)
	}
}

// // handleVoteReply processes VOTE_REPLY messages
func (s *RafTMServer) handleVoteReply(msg *api.RafTMMessage) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	log.Printf("Server %d: Processing vote reply from %d, success: %t", s.nodeId, msg.Sender, msg.Success)
	senderId := int(msg.Sender)
	// Only process if we're a candidate and it's for our current term
	if s.currentRole == Candidate && msg.Term == s.currentTerm {
		if msg.Success {
			s.votesReceived[senderId] = true
			log.Printf("Server %d: Received vote from %d, total votes: %d",
				s.nodeId, msg.Sender, len(s.votesReceived))

			// Check if we now have majority
			if s.hasMajority() {
				s.becomeLeader()
			}
		}
	}
}

// // sendHeartbeats sends APPEND messages (heartbeats) to all followers
func (s *RafTMServer) sendHeartbeats() {
	log.Printf("Server %d: Sending heartbeats to %d configured servers", s.nodeId, len(s.config.Servers))

	heartbeatsSent := 0
	for i := 0; i < len(s.config.Servers); i++ {
		if i != s.nodeId {
			log.Printf("Server %d: Attempting to replicate to server %d (sentLen=%d, logLen=%d)",
				s.nodeId, i, s.sentLength[i], len(s.logEntry))
			s.replicateLog(i)
			heartbeatsSent++
		}
	}

	log.Printf("Server %d: Sent %d heartbeats, pending_requests=%d, commit_length=%d",
		s.nodeId, heartbeatsSent, len(s.pendingRequests), s.commitLength)
}
