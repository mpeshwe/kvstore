package tests

import (
    "testing"
    "time"

    "kvstore/api"
    xserver "kvstore/internal/transport/server"
    "kvstore/pkg/raft"
)

// With two nodes from a three-node configuration started, expect
// heartbeats (append RPC) to be observed after a leader is elected.
func TestQuorumElectionAndHeartbeat(t *testing.T) {
    cfg, err := api.ParseClusterConfigJSON([]byte(`{"Interval":"150ms","MinTimeout":"200ms","MaxTimeout":"400ms","Quorum":2,"Servers":["127.0.0.1:52150","127.0.0.1:52160","127.0.0.1:52170"]}`))
    if err != nil {
        t.Fatalf("config: %v", err)
    }

    // Listener for heartbeats from either node 0 or 1
    sniff, err := xserver.New(cfg.Servers[2])
    if err != nil {
        t.Fatalf("sniffer: %v", err)
    }

    s1, err := raft.NewRafTMServer(0, &cfg)
    if err != nil {
        t.Fatalf("s1: %v", err)
    }
    defer s1.Shutdown()

    s2, err := raft.NewRafTMServer(1, &cfg)
    if err != nil {
        t.Fatalf("s2: %v", err)
    }
    defer s2.Shutdown()

    deadline := time.After(3 * cfg.MaxTimeout)
    for {
        select {
        case m := <-sniff.C:
            if m == nil {
                t.Fatalf("sniffer closed")
            }
            if m.M.Type == api.MessageType_APPEND {
                return
            }
            // Ignore other message types (e.g., early vote requests)
        case <-deadline:
            t.Fatalf("no heartbeat observed in time")
        }
    }
}
