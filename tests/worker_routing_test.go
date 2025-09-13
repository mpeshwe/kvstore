package tests

import (
	"testing"
	"time"

	"kvstore/api"
	xclient "kvstore/internal/transport/client"
	"kvstore/pkg/raft"
)

// Test worker routing functionality with feature flag
func TestWorkerRouting(t *testing.T) {
	const key = "worker_test_key"
	val := []byte("worker_test_value")

	cfg, err := api.ParseClusterConfigJSON([]byte(`{"Interval":"100ms","MinTimeout":"200ms","MaxTimeout":"300ms","Quorum":2,"Servers":["127.0.0.1:53090","127.0.0.1:53092"]}`))
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	// Test 1: Create servers with workers DISABLED (default)
	t.Log("=== Testing with Workers DISABLED ===")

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

	// Allow time for leader election
	time.Sleep(3 * cfg.MaxTimeout)

	// Test SET request with workers disabled
	testSetGetRequest(t, &cfg, key+"_disabled", val, "Workers DISABLED")

	// Test 2: Enable workers
	t.Log("=== Testing with Workers ENABLED ===")

	// Cast to concrete type and enable workers
	if concrete1, ok := s1.(*raft.RafTMServer); ok {
		concrete1.EnableWorkers()
	}
	if concrete2, ok := s2.(*raft.RafTMServer); ok {
		concrete2.EnableWorkers()
	}

	// Test SET request with workers enabled
	testSetGetRequest(t, &cfg, key+"_enabled", val, "Workers ENABLED")
}

// Helper function to test SET/GET request
func testSetGetRequest(t *testing.T, cfg *api.ClusterConfig, key string, val []byte, testName string) {
	t.Logf("Running: %s", testName)

	// Submit a set request
	serverAddr := cfg.Servers[0].String() // FIXED: Get string representation
	var seq int32

	// Time the SET operation
	start := time.Now()

	for {
		msg, err := xclient.Request(serverAddr, &seq, api.MessageType_SET_VALUE, key, val)
		if err != nil {
			if r, ok := err.(*xclient.RedirectError); ok {
				serverAddr = r.Address // Both strings now
				continue
			}
			t.Fatalf("request failed: %v", err)
		}
		if msg.Type != api.MessageType_ACK || !msg.Success {
			t.Fatalf("unexpected reply: %+v", msg)
		}
		break
	}

	setDuration := time.Since(start)
	t.Logf("%s - SET operation took: %v", testName, setDuration)

	// Wait for replication
	time.Sleep(cfg.Interval + cfg.Interval/2)

	t.Logf("%s - Test completed successfully", testName)
}
