package api

import "time"

// MessageType represents the type of a RafTM message.
type MessageType int32

const (
    MessageType_VOTE_REQUEST MessageType = iota
    MessageType_VOTE_REPLY
    MessageType_APPEND
    MessageType_APPEND_REPLY
    MessageType_SET_VALUE
    MessageType_GET_VALUE
    MessageType_ACK
    MessageType_REDIRECT
)

// LogEntry represents a single Raft log entry.
type LogEntry struct {
    Term  int32  `json:"term"`
    Key   string `json:"key"`
    Value []byte `json:"value"`
}

// RafTMMessage is the on-the-wire message used by the system.
type RafTMMessage struct {
    Type      MessageType `json:"type"`
    Term      int32       `json:"term"`
    Sender    int32       `json:"sender"`
    PrevIndex int32       `json:"prevIndex"`
    PrevTerm  int32       `json:"prevTerm"`
    Entries   []*LogEntry `json:"entries"`
    Committed int32       `json:"committed"`

    // Client interaction fields
    Sequence int32  `json:"sequence"`
    Success  bool   `json:"success"`
    Leader   string `json:"leader"`
}

// RafTMServer is the server interface used by tests and commands.
type RafTMServer interface {
    Shutdown() error
    Committed() (int, error)
    GetEntry(n int) (*LogEntry, int32, error)
    GetValue(key string) ([]byte, error)
}

// ClusterConfig describes a cluster; declared in cluster.go, but referenced here.
// Declaring a stub type here helps editors; actual fields and methods are in cluster.go.
type _ClusterConfigForIDE struct {
    Interval   time.Duration
    MinTimeout time.Duration
    MaxTimeout time.Duration
    Quorum     int
}

