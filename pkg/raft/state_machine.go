package raft

import (
	"log"

	"kvstore/api"
)

func NewStateMachine() *StateMachine {
	return &StateMachine{
		store: make(map[string][]byte),
	}
}

// // Apply applies a log entry to the state machine
func (sm *StateMachine) Apply(entry *api.LogEntry) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	// Skip entries with empty keys (leader markers)
	if len(entry.Key) == 0 {
		log.Printf("StateMachine: Skipping leader marker entry")
		return
	}

	// Apply the key-value pair
	sm.store[entry.Key] = entry.Value
	log.Printf("StateMachine: Applied entry key=%s, value=%s", entry.Key, string(entry.Value))
}

// Get retrieves a value from the state machine
func (sm *StateMachine) Get(key string) ([]byte, bool) {
	sm.mutex.RLock()
	defer sm.mutex.RUnlock()

	value, exists := sm.store[key]
	if exists {
		// Return a copy to avoid sharing the underlying array
		valueCopy := make([]byte, len(value))
		copy(valueCopy, value)
		return valueCopy, true
	}
	return nil, false
}
