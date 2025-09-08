package tests

import (
	"bytes"
	// "fmt"
	"testing"
	"time"

	"kvstore/api"
	xclient "kvstore/internal/transport/client"
	"kvstore/pkg/raft"
)

// End-to-end: once two nodes are up, a set request should commit and
// be visible via GetValue on both nodes after propagation.
func TestCommitReplicates(t *testing.T) {
	const key = "color"
	val := []byte("blue")

	cfg, err := api.ParseClusterConfigJSON([]byte(`{"Interval":"100ms","MinTimeout":"200ms","MaxTimeout":"300ms","Quorum":2,"Servers":["127.0.0.1:53086","127.0.0.1:53088"]}`))
	if err != nil {
		t.Fatalf("config: %v", err)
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

	// Allow time for leader election.
	time.Sleep(3 * cfg.MaxTimeout)

	// Submit a set request that will follow redirects if needed.
	serverAddr := cfg.Servers[0].String()
	var seq int32
	for {
		msg, err := xclient.Request(serverAddr, &seq, api.MessageType_SET_VALUE, key, val)
		if err != nil {
			if r, ok := err.(*xclient.RedirectError); ok {
				serverAddr = r.Address
				continue
			}
			t.Fatalf("request failed: %v", err)
		}
		if msg.Type != api.MessageType_ACK || !msg.Success {
			t.Fatalf("unexpected reply: %+v", msg)
		}
		break
	}

	// Wait for followers to advance commit index.
	time.Sleep(cfg.Interval + cfg.Interval/2)

	v1, e1 := s1.GetValue(key)
	v2, e2 := s2.GetValue(key)
	if e1 != nil || e2 != nil {
		t.Fatalf("get failed: %v %v", e1, e2)
	}
	if !bytes.Equal(v1, val) || !bytes.Equal(v2, val) {
		t.Fatalf("mismatched values: %q %q (want %q)", string(v1), string(v2), string(val))
	}
}
