package tests

import (
    "testing"

    "kvstore/api"
    "kvstore/pkg/raft"
)

// Ensure that constructing a server with a minimal valid config succeeds.
func TestServerConstructs(t *testing.T) {
    cfg, err := api.ParseClusterConfigJSON([]byte(`{"Interval":"100ms","MinTimeout":"250ms","MaxTimeout":"500ms","Quorum":2,"Servers":["127.0.0.1:1700","127.0.0.1:6600"]}`))
    if err != nil {
        t.Fatalf("bad config: %v", err)
    }
    s, err := raft.NewRafTMServer(0, &cfg)
    if err != nil || s == nil {
        t.Fatalf("server creation failed: %v", err)
    }
    _ = s.Shutdown()
}

