// SPDX-License-Identifier: PolyForm-Noncommercial-1.0.0

package relay

import (
	"context"
	"net"
	"sync"
)

type noopUpConn struct {
	closed chan struct{}
	once   sync.Once
}

func (n *noopUpConn) WriteApp([]byte) error { return nil }

func (n *noopUpConn) ReadApp() ([]byte, error) {
	<-n.closed
	return nil, net.ErrClosed
}

func (n *noopUpConn) Close() error {
	n.once.Do(func() { close(n.closed) })
	return nil
}

// NewStreamServer creates a stream-only Server suitable for embedding into
// proxy cores (such as sing-box) without allocating a TUN device or UDP upstream.
func NewStreamServer(conn packetWire, cfg Config) *Server {
	cfg.Streams = true
	s := NewServer(conn, nil, cfg)
	s.newUpstream = func(context.Context, uint32) (upConn, error) {
		return &noopUpConn{closed: make(chan struct{})}, nil
	}
	return s
}
