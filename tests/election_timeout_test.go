package tests

import (
    "net"
    "testing"
    "time"

    "kvstore/api"
    xserver "kvstore/internal/transport/server"
    "kvstore/pkg/raft"
)

// Verify that a node triggers an election within a bounded time by
// observing an outbound vote request.
func TestElectionStartsWithinTimeout(t *testing.T) {
    cfg := api.ClusterConfig{
        Interval:   50 * time.Millisecond,
        MinTimeout: 100 * time.Millisecond,
        MaxTimeout: 200 * time.Millisecond,
        Quorum:     2,
        Servers:    nil,
    }

    a1, _ := net.ResolveUDPAddr("udp", "127.0.0.1:20301")
    a2, _ := net.ResolveUDPAddr("udp", "127.0.0.1:20311")
    cfg.Servers = append(cfg.Servers, a1, a2)

    // Listener to receive the election message.
    sniff, err := xserver.New(cfg.Servers[1])
    if err != nil {
        t.Fatalf("sniffer bind: %v", err)
    }

    s, err := raft.NewRafTMServer(0, &cfg)
    if err != nil {
        t.Fatalf("server: %v", err)
    }
    defer s.Shutdown()

    select {
    case m := <-sniff.C:
        if m == nil {
            t.Fatalf("sniffer closed unexpectedly")
        }
        if m.M.Type != api.MessageType_VOTE_REQUEST || m.M.Sender != 0 {
            t.Fatalf("unexpected message: %+v", m.M)
        }
    case <-time.After(2 * cfg.MaxTimeout):
        t.Fatalf("no vote request within bound")
    }
}

