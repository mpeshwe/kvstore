package server

import (
	"encoding/json"
	"fmt"
	"net"

	"kvstore/api"
)

// Message wraps an incoming message with its source address.
type Message struct {
	M api.RafTMMessage
	A net.Addr
}

// Handle manages a UDP socket and exposes a channel of incoming messages.
type Handle struct {
	conn *net.UDPConn
	C    chan *Message
}

// New binds a UDP socket at addr and starts a receiver.
func New(addr *net.UDPAddr) (*Handle, error) {
	c, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	h := &Handle{
		conn: c,
		C:    make(chan *Message, 64),
	}
	go h.recv()
	return h, nil
}

func (h *Handle) recv() {
	buf := make([]byte, 65535)
	for {
		n, a, err := h.conn.ReadFrom(buf)
		if err != nil {
			// Socket closed; signal shutdown to consumers and exit.
			close(h.C)
			return
		}
		var m api.RafTMMessage
		if err := json.Unmarshal(buf[:n], &m); err != nil {
			// Ignore malformed.
			continue
		}
		h.C <- &Message{M: m, A: a}
	}
}

// Send serializes msg and transmits it to addr.
func (h *Handle) Send(msg *api.RafTMMessage, addr net.Addr) error {
	if h.conn == nil {
		return fmt.Errorf("handle closed")
	}
	udp, ok := addr.(*net.UDPAddr)
	if !ok {
		return fmt.Errorf("expected *net.UDPAddr, got %T", addr)
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = h.conn.WriteToUDP(b, udp)
	return err
}

// Close closes the socket and notifies receivers.
func (h *Handle) Close() error {
	if h.conn != nil {
		_ = h.conn.Close()
	}
	// Channel is closed by recv() when socket is closed.
	return nil
}
