package raft

import (
	"log"
	"net"
	"time"

	"kvstore/api"
)

func (s *RafTMServer) processQueuedClientRequests() {
	if len(s.queuedClientRequests) == 0 {
		return
	}

	log.Printf("Server %d: Processing %d queued client requests",
		s.nodeId, len(s.queuedClientRequests))

	// Process each queued request
	for i, queuedReq := range s.queuedClientRequests {
		log.Printf("Server %d: Processing queued request %d/%d (key=%s, age=%v)",
			s.nodeId, i+1, len(s.queuedClientRequests),
			queuedReq.message.Entries[0].Key, time.Since(queuedReq.timestamp))

		// Process as if it just arrived
		switch queuedReq.message.Type {
		case api.MessageType_SET_VALUE:
			s.processSetValueAsLeader(queuedReq.message, queuedReq.clientAddr)
		case api.MessageType_GET_VALUE:
			s.processGetValueAsLeader(queuedReq.message, queuedReq.clientAddr)
		}
	}

	// Clear the queue
	s.queuedClientRequests = s.queuedClientRequests[:0]
	log.Printf("Server %d: Finished processing queued requests", s.nodeId)
}

// // STEP 8: Extract leader processing logic
func (s *RafTMServer) processSetValueAsLeader(msg *api.RafTMMessage, clientAddr net.Addr) {
	requestedKey := msg.Entries[0].Key
	log.Printf("Server %d: Leader processing SET_VALUE (key=%s)", s.nodeId, requestedKey)

	// Create log entry
	entry := &api.LogEntry{
		Term:  s.currentTerm,
		Key:   msg.Entries[0].Key,
		Value: msg.Entries[0].Value,
	}

	// Add to log
	s.logEntry = append(s.logEntry, entry)
	logIndex := len(s.logEntry) - 1

	log.Printf("Server %d: Added SET_VALUE to log at index %d (key=%s)",
		s.nodeId, logIndex+1, entry.Key)

	// Track pending request
	pendingReq := PendingRequest{
		sequence:    msg.Sequence,
		clientAddr:  clientAddr,
		logIndex:    logIndex,
		messageType: api.MessageType_SET_VALUE,
	}

	s.pendingRequests[logIndex] = append(s.pendingRequests[logIndex], pendingReq)

	// Try to commit and replicate
	s.commitLogEntries()
	s.sendHeartbeats()
}

func (s *RafTMServer) processGetValueAsLeader(msg *api.RafTMMessage, clientAddr net.Addr) {
	requestedKey := msg.Entries[0].Key

	// Get value from state machine
	value, exists := s.stateMachine.Get(requestedKey)

	if exists {
		log.Printf("Server %d: GET_VALUE found key=%s", s.nodeId, requestedKey)
		s.sendACK(msg.Sequence, true, requestedKey, value, clientAddr)
	} else {
		log.Printf("Server %d: GET_VALUE key not found: %s", s.nodeId, requestedKey)
		s.sendACK(msg.Sequence, false, requestedKey, nil, clientAddr)
	}
}

func (s *RafTMServer) sendACK(sequence int32, success bool, key string, value []byte, clientAddr net.Addr) {
	log.Printf("Server %d: Sending ACK to client, success=%t, key=%s",
		s.nodeId, success, key)

	var entries []*api.LogEntry
	if success {
		entries = []*api.LogEntry{
			{
				Key:   key,
				Value: value,
			},
		}
	}

	ack := &api.RafTMMessage{
		Type:     api.MessageType_ACK,
		Sequence: sequence,
		Success:  success,
		Entries:  entries,
	}

	err := s.handle.Send(ack, clientAddr)
	if err != nil {
		log.Printf("Server %d: Failed to send ACK: %v", s.nodeId, err)
	}
}

func (s *RafTMServer) sendRedirect(sequence int32, clientAddr net.Addr) {
	if s.currentLeader >= 0 && s.currentLeader < len(s.config.Servers) {
		leaderAddr := s.config.Servers[s.currentLeader].String()
		log.Printf("Server %d: Sending REDIRECT to leader %s", s.nodeId, leaderAddr)

		redirect := &api.RafTMMessage{
			Type:     api.MessageType_REDIRECT,
			Sequence: sequence,
			Leader:   leaderAddr,
		}

		err := s.handle.Send(redirect, clientAddr)
		if err != nil {
			log.Printf("Server %d: Failed to send redirect: %v", s.nodeId, err)
		}
	} else {
		log.Printf("Server %d: Cannot redirect - no known leader", s.nodeId)
	}
}

// notifyPendingClients sends ACKs to clients when their requests commit
func (s *RafTMServer) notifyPendingClients(logIndex int) {
	if s.isLeaderMarker(logIndex) {
		return
	}

	requests, exists := s.pendingRequests[logIndex]
	if !exists {
		return
	}

	entry := s.logEntry[logIndex]
	log.Printf("Server %d: Notifying %d pending clients for committed entry %d",
		s.nodeId, len(requests), logIndex+1)

	for _, req := range requests {
		if req.messageType == api.MessageType_SET_VALUE {
			// Send success ACK for SET_VALUE
			s.sendACK(req.sequence, true, entry.Key, entry.Value, req.clientAddr)
		}
	}

	// Remove the processed requests
	delete(s.pendingRequests, logIndex)
}

func (s *RafTMServer) handleSetValue(msg *api.RafTMMessage, clientAddr net.Addr) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	requestedKey := msg.Entries[0].Key
	log.Printf("Server %d: Processing SET_VALUE from client, key=%s, role=%s, currentLeader=%d",
		s.nodeId, requestedKey, s.currentRole, s.currentLeader)

	if s.currentRole != Leader {
		// If we know who the leader is, redirect to them
		if s.currentLeader >= 0 && s.currentLeader < len(s.config.Servers) {
			log.Printf("Server %d: Redirecting SET_VALUE to leader %d", s.nodeId, s.currentLeader)
			s.sendRedirect(msg.Sequence, clientAddr)
			return
		}

		// If we don't know who the leader is, queue the request
		log.Printf("Server %d: No known leader, queuing SET_VALUE request", s.nodeId)
		s.queueClientRequest(msg, clientAddr)
		return
	}

	// Leader processing
	log.Printf("Server %d: Leader accepting SET_VALUE (key=%s)", s.nodeId, requestedKey)

	// Create log entry for this request
	entry := &api.LogEntry{
		Term:  s.currentTerm,
		Key:   msg.Entries[0].Key,
		Value: msg.Entries[0].Value,
	}

	// Add to log
	s.logEntry = append(s.logEntry, entry)
	logIndex := len(s.logEntry) - 1

	log.Printf("Server %d: Added SET_VALUE to log at index %d (key=%s)",
		s.nodeId, logIndex+1, entry.Key)

	// Track this pending request
	pendingReq := PendingRequest{
		sequence:    msg.Sequence,
		clientAddr:  clientAddr,
		logIndex:    logIndex,
		messageType: api.MessageType_SET_VALUE,
	}

	s.pendingRequests[logIndex] = append(s.pendingRequests[logIndex], pendingReq)
	log.Printf("Server %d: Added pending request for log index %d", s.nodeId, logIndex)

	// Try to commit immediately (in case we already have quorum)
	oldCommitLength := s.commitLength
	s.commitLogEntries()
	if s.commitLength > oldCommitLength {
		log.Printf("Server %d: 🎉 IMMEDIATE COMMIT after adding entry!", s.nodeId)
	}

	// Replicate to followers immediately
	s.sendHeartbeats()
}

// handleGetValue processes GET_VALUE requests from clients
func (s *RafTMServer) handleGetValue(msg *api.RafTMMessage, clientAddr net.Addr) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	requestedKey := msg.Entries[0].Key
	log.Printf("Server %d: Processing GET_VALUE from client, key=%s, role=%s, currentLeader=%d",
		s.nodeId, requestedKey, s.currentRole, s.currentLeader)

	if s.currentRole != Leader {
		// If we know who the leader is, redirect to them
		if s.currentLeader >= 0 && s.currentLeader < len(s.config.Servers) {
			log.Printf("Server %d: Redirecting GET_VALUE to leader %d", s.nodeId, s.currentLeader)
			s.sendRedirect(msg.Sequence, clientAddr)
			return
		}

		// If we don't know who the leader is, queue the request
		log.Printf("Server %d: No known leader, queuing GET_VALUE request", s.nodeId)
		s.queueClientRequest(msg, clientAddr)
		return
	}

	// Leader processing
	s.processGetValueAsLeader(msg, clientAddr)
}

func (s *RafTMServer) queueClientRequest(msg *api.RafTMMessage, clientAddr net.Addr) {
	queuedReq := QueuedClientRequest{
		message:    msg,
		clientAddr: clientAddr,
		timestamp:  time.Now(),
		retryCount: 0,
	}

	s.queuedClientRequests = append(s.queuedClientRequests, queuedReq)

	log.Printf("Server %d: Queued client request, queue length: %d",
		s.nodeId, len(s.queuedClientRequests))
}
