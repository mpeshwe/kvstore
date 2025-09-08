package raft

import (
    "fmt"
    "log"
    "net"

    "kvstore/api"
)

// import (
// 	"fmt"
// 	"log"
// 	"net"

// 	"cse586.raftm/api"
// )

// replicateLog sends log entries to a specific follower
func (s *RafTMServer) replicateLog(followerId int) {
	// Get the index of entries to send
	sentLen := s.sentLength[followerId]

	// Calculate previous log entry info
	prevIndex := sentLen
	var prevTerm int32 = 0
	if prevIndex > 0 && prevIndex <= len(s.logEntry) {
		prevTerm = s.logEntry[prevIndex-1].Term
	}

	// Prepare entries to send (empty for heartbeat)
	var entries []*api.LogEntry
	if sentLen < len(s.logEntry) {
		// // Send up to 1 entry for now (can optimize later)
		// entries = make([]*api.LogEntry, 1)
		// entries[0] = s.logEntry[sentLen] // CHANGE: remove & since it's already a pointer
		for i := sentLen; i < len(s.logEntry); i++ {
			entries = append(entries, s.logEntry[i])
		}
		log.Printf("Server %d: Sending %d entries to server %d (from index %d to %d)",
			s.nodeId, len(entries), followerId, sentLen+1, len(s.logEntry))
	} else {
		log.Printf("Server %d: Sending heartbeat to server %d (no new entries)",
			s.nodeId, followerId)
	}
	// Create APPEND message
	appendMsg := &api.RafTMMessage{
		Type:      api.MessageType_APPEND,
		Term:      s.currentTerm,
		Sender:    int32(s.nodeId),
		PrevIndex: int32(prevIndex),
		PrevTerm:  prevTerm,
		Entries:   entries,
		Committed: int32(s.commitLength),
	}

	// Send to follower
	err := s.handle.Send(appendMsg, s.config.Servers[followerId])
	if err != nil {
		log.Printf("Server %d: Failed to send append to server %d: %v", s.nodeId, followerId, err)
	} else {
		log.Printf("Server %d: Sent append to server %d (prevIndex=%d, entries=%d)",
			s.nodeId, followerId, prevIndex, len(entries))
	}
}

func (s *RafTMServer) commitLogEntries() {
	// Only leaders can commit entries
	if s.currentRole != Leader {
		return
	}
	oldCommitLength := s.commitLength
	// Check each uncommitted entry
	for logIndex := s.commitLength; logIndex < len(s.logEntry); logIndex++ {
		// Count how many servers have acknowledged this entry
		acks := 1 // Count ourselves (leader)
		ackList := []int{s.nodeId}
		for followerId, ackedLength := range s.ackedLength {
			if ackedLength > logIndex {
				acks++
				ackList = append(ackList, followerId)
				log.Printf("Server %d: Follower %d acked entry %d", s.nodeId, followerId, logIndex+1)
			}
		}

		// Check if we have majority
		required := len(s.config.Servers)/2 + 1

		log.Printf("Server %d: Entry %d has %d acks, need %d", s.nodeId, logIndex+1, acks, required)

		if acks >= required {
			// Can commit this entry
			s.commitLength = logIndex + 1
			log.Printf("Server %d: COMMITTED entry %d (key=%s)",
				s.nodeId, s.commitLength, s.logEntry[logIndex].Key)

			// Log differently for leader markers vs regular entries
			if s.isLeaderMarker(logIndex) {
				log.Printf("Server %d: COMMITTED leader marker entry %d for term %d",
					s.nodeId, s.commitLength, s.logEntry[logIndex].Term)
			} else {
				log.Printf("Server %d: COMMITTED entry %d (key=%s)",
					s.nodeId, s.commitLength, s.logEntry[logIndex].Key)
			}
		} else {
			// Can't commit this entry, so we can't commit any later entries either
			break
		}
	}
	// If we committed new entries, apply them to state machine
	if s.commitLength > oldCommitLength {
		log.Printf("Server %d: Applying %d new committed entries",
			s.nodeId, s.commitLength-oldCommitLength)
		s.applyCommittedEntries()
	}
}

// // ADD THIS METHOD to apply committed entries to state machine:
func (s *RafTMServer) applyCommittedEntries() {
	// Apply all entries from lastApplied to commitLength
	for s.lastApplied < s.commitLength {
		entry := s.logEntry[s.lastApplied]

		log.Printf("Server %d: Applying entry %d (key=%s) to state machine",
			s.nodeId, s.lastApplied+1, entry.Key)

		s.stateMachine.Apply(entry)
		s.notifyPendingClients(s.lastApplied)
		s.lastApplied++

		log.Printf("Server %d: Applied entry %d, lastApplied now %d",
			s.nodeId, s.lastApplied, s.lastApplied)
	}
}

// // handleAppendEntries processes APPEND messages (heartbeats and log entries)
func (s *RafTMServer) handleAppendEntries(msg *api.RafTMMessage, senderAddr net.Addr) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	log.Printf("Server %d: Processing append from %d, term %d", s.nodeId, msg.Sender, msg.Term)

	senderId := int(msg.Sender)
	success := false

	if msg.Term == s.currentTerm {
		// Valid leader message - reset election timer and become follower
		s.becomeFollower(senderId)
		s.resetElectionTimerInternal()

		// Check log consistency
		logOk := s.checkLogConsistency(msg)

		if logOk {
			// Append entries if any
			if len(msg.Entries) > 0 {
				s.appendEntries(msg.Entries, int(msg.PrevIndex))
			}

			// Update commit length
			oldCommitLength := s.commitLength
			if int(msg.Committed) > s.commitLength {
				s.commitLength = int(msg.Committed)
				log.Printf("Server %d: Updated commit length to %d", s.nodeId, s.commitLength)

				// ADD THIS: Apply newly committed entries
				if s.commitLength > oldCommitLength {
					s.applyCommittedEntries()
				}
			}

			success = true
		}
	}

	// Send reply
	reply := &api.RafTMMessage{
		Type:      api.MessageType_APPEND_REPLY,
		Term:      s.currentTerm,
		Sender:    int32(s.nodeId),
		Success:   success,
		PrevIndex: int32(len(s.logEntry)), // Our log length
		PrevTerm:  s.getLastLogTerm(),
	}

	err := s.handle.Send(reply, senderAddr)
	if err != nil {
		log.Printf("Server %d: Failed to send append reply: %v", s.nodeId, err)
	}
}

// // handleAppendReply processes APPEND_REPLY messages
func (s *RafTMServer) handleAppendReply(msg *api.RafTMMessage) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	senderId := int(msg.Sender)
	log.Printf("Server %d: Processing append reply from %d, success: %t", s.nodeId, senderId, msg.Success)

	// Only process if we're leader and it's for our current term
	if s.currentRole == Leader && msg.Term == s.currentTerm {
		if msg.Success {
			// Update sent and acked lengths
			newAcked := int(msg.PrevIndex)
			oldAcked := s.ackedLength[senderId]
			s.sentLength[senderId] = newAcked
			s.ackedLength[senderId] = newAcked

			log.Printf("Server %d: Server %d acked up to %d (was %d), total_log=%d",
				s.nodeId, senderId, newAcked, oldAcked, len(s.logEntry))
			if oldAcked == 0 && newAcked > 0 {
				log.Printf("Server %d: NEW FOLLOWER %d discovered! Forcing commit check",
					s.nodeId, senderId)
			}
			// CHECK IF WE CAN COMMIT MORE ENTRIES
			oldCommitLength := s.commitLength
			s.commitLogEntries()

			if s.commitLength > oldCommitLength {
				log.Printf("Server %d: NEW COMMITS! Advanced from %d to %d after server %d ack",
					s.nodeId, oldCommitLength, s.commitLength, senderId)
			}
		} else {
			// Decrease sent length and retry
			if s.sentLength[senderId] > 0 {
				s.sentLength[senderId]--
				log.Printf("Server %d: Retrying server %d with sentLength %d",
					s.nodeId, senderId, s.sentLength[senderId])

				// FIX: Immediately retry instead of waiting for next heartbeat
				s.replicateLog(senderId)
			} else {
				log.Printf("Server %d: Server %d failed append but sentLength already 0",
					s.nodeId, senderId)
			}
		}
	} else {
		log.Printf("Server %d: Ignoring append reply from %d (role=%s, term=%d vs %d)",
			s.nodeId, senderId, s.currentRole, msg.Term, s.currentTerm)
	}
}

// appendEntries adds new entries to the log
func (s *RafTMServer) appendEntries(entries []*api.LogEntry, afterIndex int) {
	// Truncate log if necessary
	if afterIndex < len(s.logEntry) {
		s.logEntry = s.logEntry[:afterIndex]
	}

	// Append new entries - just append the pointers directly!
	for _, entry := range entries {
		s.logEntry = append(s.logEntry, entry)
		log.Printf("Server %d: Appended entry: key=%s, term=%d", s.nodeId, entry.Key, entry.Term)
	}
}

// // Committed returns the index of the last committed log entry
func (s *RafTMServer) Committed() (int, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.commitLength, nil
}

// GetEntry returns the nth committed log entry
func (s *RafTMServer) GetEntry(n int) (*api.LogEntry, int32, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	if n <= 0 || n > s.commitLength {
		return nil, 0, fmt.Errorf("no committed entry at index %d", n)
	}

	entry := s.logEntry[n-1]
	return entry, entry.Term, nil
}

func (s *RafTMServer) GetValue(key string) ([]byte, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	// Read from state machine
	value, exists := s.stateMachine.Get(key)
	if !exists {
		return nil, fmt.Errorf("key '%s' not found", key)
	}

	return value, nil
}
