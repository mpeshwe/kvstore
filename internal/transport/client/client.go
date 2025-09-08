package client

import (
	"encoding/json"
	"fmt"
	"net"

	"kvstore/api"
)

// RedirectError indicates the server redirected the client to a leader address.
type RedirectError struct {
	Address string
}

func (r *RedirectError) Error() string {
	return fmt.Sprintf("redirected to %s", r.Address)
}

// Request sends a single request message to the given server address.
// It increments the provided sequence number on each call.
func Request(server string, seq *int32, typ api.MessageType, key string, value []byte) (*api.RafTMMessage, error) {
	// Increment sequence per attempt
	if seq != nil {
		*seq++
	}

	// Prepare message
	var entries []*api.LogEntry
	if typ == api.MessageType_SET_VALUE || typ == api.MessageType_GET_VALUE {
		entries = []*api.LogEntry{{Key: key, Value: value}}
	}
	req := &api.RafTMMessage{
		Type:     typ,
		Sequence: 0,
		Entries:  entries,
	}
	if seq != nil {
		req.Sequence = *seq
	}

	// Resolve remote
	raddr, err := net.ResolveUDPAddr("udp", server)
	if err != nil {
		return nil, err
	}

	// Use an ephemeral UDP socket
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// Send
	b, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if _, err := conn.WriteToUDP(b, raddr); err != nil {
		return nil, err
	}

	// Receive reply
	buf := make([]byte, 65535)
	n, _, err := conn.ReadFromUDP(buf)
	if err != nil {
		return nil, err
	}

	var reply api.RafTMMessage
	if err := json.Unmarshal(buf[:n], &reply); err != nil {
		return nil, err
	}
	if reply.Type == api.MessageType_REDIRECT {
		return nil, &RedirectError{Address: reply.Leader}
	}
	return &reply, nil
}
