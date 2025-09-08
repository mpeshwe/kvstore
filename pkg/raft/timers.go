package raft

import (
	"log"
	"time"
)

// import (
// 	"log"
// 	"time"
// )

func (s *RafTMServer) resetElectionTimer() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.resetElectionTimerInternal()
}

func (s *RafTMServer) resetElectionTimerInternal() {
	if s.electionTimer != nil {
		s.electionTimer.Stop()
	}

	timeout := s.config.Timeout()
	s.electionTimer = time.NewTimer(timeout)
	log.Printf("Server %d: Election timer reset to %v", s.nodeId, timeout)
}

func (s *RafTMServer) startHeartbeatTimer() {
	if s.heartbeatTimer != nil {
		s.heartbeatTimer.Stop()
	}

	s.heartbeatTimer = time.NewTimer(s.config.Interval)
	log.Printf("Server %d: Started heartbeat timer", s.nodeId)
}

// // handleHeartbeatTimeout sends heartbeats and resets timer
func (s *RafTMServer) handleHeartbeatTimeout() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.currentRole == Leader {
		s.sendHeartbeats()
		oldCommitLength := s.commitLength
		s.commitLogEntries()
		if s.commitLength > oldCommitLength {
			log.Printf("Server %d: COMMITS detected during heartbeat! (%d -> %d)",
				s.nodeId, oldCommitLength, s.commitLength)
		}
		s.startHeartbeatTimer()
	}
}

func (s *RafTMServer) handleElectionTimeout() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	log.Printf("Server %d: Election timeout! Current role: %s, term: %d",
		s.nodeId, s.currentRole, s.currentTerm)

	// Only followers and candidates should start elections
	if s.currentRole != Leader {
		s.startElection()
	}

	s.resetElectionTimerInternal()
}
