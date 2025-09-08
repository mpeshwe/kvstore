package raft

import (
    "log"

    "kvstore/api"
)

// import (
// 	"log"

// 	"cse586.raftm/api"
// )

func (s *RafTMServer) hasMajority() bool {
	totalServers := len(s.config.Servers)
	required := totalServers/2 + 1
	received := len(s.votesReceived)

	// Standard case: check if we have actual majority
	if received >= required {
		log.Printf("Server %d: Has majority: %d/%d votes", s.nodeId, received, required)
		return true
	}

	log.Printf("Server %d: No majority yet: %d/%d votes (term %d)",
		s.nodeId, received, required, s.currentTerm)
	return false
}

// // initializeLeaderState sets up leader-specific state
func (s *RafTMServer) initializeLeaderState() {
	s.sentLength = make(map[int]int)
	s.ackedLength = make(map[int]int)

	// Initialize for each follower
	for i := 0; i < len(s.config.Servers); i++ {
		if i != s.nodeId {
			s.sentLength[i] = len(s.logEntry)
			s.ackedLength[i] = 0
			log.Printf("Server %d: Initialized follower %d - sentLength=%d, ackedLength=%d",
				s.nodeId, i, s.sentLength[i], s.ackedLength[i])
		} else {
			// Leader acknowledges its own log
			s.ackedLength[i] = len(s.logEntry)
			log.Printf("Server %d: Initialized self - ackedLength=%d", s.nodeId, s.ackedLength[i])
		}
	}

	log.Printf("Server %d: Initialized leader state", s.nodeId)
}

func (s *RafTMServer) appendLeaderMarker() {
	// Create leader marker entry with zero-length key
	markerEntry := &api.LogEntry{
		Term:  s.currentTerm,
		Key:   "",                      // Zero-length key as required
		Value: []byte("leader-marker"), // Arbitrary non-empty value
	}

	// Add to log
	s.logEntry = append(s.logEntry, markerEntry)
	logIndex := len(s.logEntry) - 1

	log.Printf("Server %d: Appended leader marker entry at index %d for term %d",
		s.nodeId, logIndex+1, s.currentTerm)

	// Update our own acked length to include the marker
	s.ackedLength[s.nodeId] = len(s.logEntry)
}

// // checkLogUpToDate checks if candidate's log is at least as up-to-date as ours
func (s *RafTMServer) checkLogUpToDate(lastIndex int, lastTerm int32) bool {
	ourLastIndex := len(s.logEntry)
	var ourLastTerm int32 = 0
	if ourLastIndex > 0 {
		ourLastTerm = s.logEntry[ourLastIndex-1].Term
	}

	// Candidate's log is up-to-date if:
	// 1. Last term is higher, OR
	// 2. Last term is same but index is at least as high
	if lastTerm > ourLastTerm {
		return true
	}
	if lastTerm == ourLastTerm && lastIndex >= ourLastIndex {
		return true
	}
	return false
}

func (s *RafTMServer) isLeaderMarker(logIndex int) bool {
	if logIndex < 0 || logIndex >= len(s.logEntry) {
		return false
	}
	return len(s.logEntry[logIndex].Key) == 0
}

// // checkLogConsistency checks if the log is consistent with the leader
func (s *RafTMServer) checkLogConsistency(msg *api.RafTMMessage) bool {
	prevIndex := int(msg.PrevIndex)
	prevTerm := msg.PrevTerm

	// If prevIndex is 0, always consistent (empty log)
	if prevIndex == 0 {
		return true
	}

	// Check if we have the entry at prevIndex
	if prevIndex > len(s.logEntry) {
		return false
	}

	// Check if the terms match
	return s.logEntry[prevIndex-1].Term == prevTerm
}

// // getLastLogTerm returns the term of the last log entry
func (s *RafTMServer) getLastLogTerm() int32 {
	if len(s.logEntry) == 0 {
		return 0
	}
	return s.logEntry[len(s.logEntry)-1].Term
}
