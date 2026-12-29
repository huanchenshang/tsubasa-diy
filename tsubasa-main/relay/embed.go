// SPDX-License-Identifier: PolyForm-Noncommercial-1.0.0

package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/netip"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/AFK-in-RL/tsubasa/crypto"
	"github.com/AFK-in-RL/tsubasa/sizing"
)

// EmbedUser represents a named credential on a multi-user embedded Tsubasa server.
type EmbedUser struct {
	Name     string
	Password string
}

// EmbedStreamHandler handles an accepted TCP or UDP stream on an embedded Server.
type EmbedStreamHandler func(ctx context.Context, user string, from netip.Addr, network, target string, conn net.Conn, dgram DatagramFlow)

// EmbedServerConfig configures an embedded stream-only Tsubasa server.
type EmbedServerConfig struct {
	Listen     string
	Password   string
	Users      []EmbedUser
	Transport  string // "", "udp", "faketcp", "auto"
	FEC        bool
	LookSite   string
	Idle       time.Duration
	MaxRate    int64
	ConnWindow uint64
	Workers    int
	Logger     *log.Logger
	OnStream   EmbedStreamHandler
}

// EmbedServer wraps a stream-only relay.Server for embedding into proxy cores.
type EmbedServer struct {
	cfg     EmbedServerConfig
	conn    packetWire
	server  *Server
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
	started bool
}

// NewEmbedServer constructs an embedded Tsubasa server.
func NewEmbedServer(cfg EmbedServerConfig) (*EmbedServer, error) {
	if cfg.Listen == "" {
		return nil, errors.New("tsubasa: listen address is required")
	}
	if cfg.Password == "" && len(cfg.Users) == 0 {
		return nil, errors.New("tsubasa: password or users is required")
	}
	if cfg.OnStream == nil {
		return nil, errors.New("tsubasa: OnStream handler is required")
	}
	transport := strings.ToLower(strings.TrimSpace(cfg.Transport))
	if transport == "" {
		transport = "udp"
	}
	switch transport {
	case "udp", "faketcp", "auto":
	default:
		return nil, fmt.Errorf("tsubasa: unsupported transport %q", cfg.Transport)
	}
	cfg.Transport = transport
	return &EmbedServer{cfg: cfg}, nil
}

// Start binds the listener and runs the server until ctx is cancelled or Close is called.
func (s *EmbedServer) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil
	}

	var psk []byte
	if s.cfg.Password != "" {
		psk = crypto.DerivePSK(s.cfg.Password)
	}
	peers := make([]Peer, 0, len(s.cfg.Users))
	if len(s.cfg.Users) > 0 {
		passwords := make([]string, len(s.cfg.Users))
		for i, u := range s.cfg.Users {
			passwords[i] = u.Password
		}
		psks := crypto.DerivePSKs(passwords)
		for i, u := range s.cfg.Users {
			peers = append(peers, Peer{
				Name: u.Name,
				PSK:  psks[i],
			})
		}
	}

	wire, err := ListenWire(s.cfg.Listen, s.cfg.Transport, false)
	if err != nil {
		return fmt.Errorf("tsubasa: listen %s (%s): %w", s.cfg.Listen, s.cfg.Transport, err)
	}

	logger := s.cfg.Logger
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}

	rcfg := Config{
		PSK:        psk,
		Peers:      peers,
		Win:        sizing.Window{Min: 64, Max: 1380},
		MaxWire:    1380,
		Policy:     sizing.PolicyPad,
		Idle:       s.cfg.Idle,
		FEC:        FECConfig{Enabled: s.cfg.FEC},
		Transport:  s.cfg.Transport,
		LookTarget: s.cfg.LookSite,
		Streams:    true,
		MaxRate:    s.cfg.MaxRate,
		ConnWindow: s.cfg.ConnWindow,
		Workers:    s.cfg.Workers,
		Logger:     logger,
		OnStream: func(ctx context.Context, user string, from netip.Addr, network, target string, conn net.Conn, dgram DatagramFlow) {
			s.cfg.OnStream(ctx, user, from, network, target, conn, dgram)
		},
	}

	srv := NewStreamServer(wire, rcfg)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.conn = wire
	s.server = srv
	s.cancel = cancel
	s.done = done
	s.started = true

	go func() {
		defer close(done)
		_ = srv.Run(runCtx)
	}()
	return nil
}

// Close stops the server and closes its underlying listener.
func (s *EmbedServer) Close() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	cancel := s.cancel
	conn := s.conn
	done := s.done
	s.started = false
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	var err error
	if conn != nil {
		err = conn.Close()
	}
	if done != nil {
		<-done
	}
	return err
}

// EmbedClientConfig configures an embedded Tsubasa stream client.
type EmbedClientConfig struct {
	Server     string
	Also       []string
	Password   string
	Via        string
	Transport  string // "", "udp", "faketcp", "auto", "faketcp-auto"
	Obfs       bool
	ObfsPrefix string // "", "tls", "none"
	Look       string // "", "quic", "tls"
	SNI        string
	TwoKeys    bool
	FEC        bool
	Paths      int
	MaxWire    int
	Keepalive  time.Duration
	Control    func(network, address string, c syscall.RawConn) error
	Logger     *log.Logger
}

// EmbedClient manages a persistent Tsubasa stream session for outbound dialing.
type EmbedClient struct {
	cfg     EmbedClientConfig
	mu      sync.Mutex
	client  *Client
	cancel  context.CancelFunc
	ready   chan struct{}
	onceRdy sync.Once
	started bool
	closed  bool
}

// NewEmbedClient constructs an embedded Tsubasa client.
func NewEmbedClient(cfg EmbedClientConfig) (*EmbedClient, error) {
	if cfg.Server == "" {
		return nil, errors.New("tsubasa: server address is required")
	}
	if cfg.Password == "" {
		return nil, errors.New("tsubasa: password is required")
	}
	transport := strings.ToLower(strings.TrimSpace(cfg.Transport))
	switch transport {
	case "", "udp":
		transport = "udp"
	case "faketcp":
	case "auto", "faketcp-auto":
		transport = "auto"
	default:
		return nil, fmt.Errorf("tsubasa: unsupported transport %q", cfg.Transport)
	}
	cfg.Transport = transport
	if cfg.MaxWire <= 0 {
		cfg.MaxWire = 1380
	}
	if cfg.Keepalive <= 0 {
		cfg.Keepalive = 15 * time.Second
	}
	return &EmbedClient{
		cfg:   cfg,
		ready: make(chan struct{}),
	}, nil
}

func (c *EmbedClient) ensureStarted() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	if c.started {
		return nil
	}

	srvAddr, err := net.ResolveUDPAddr("udp", c.cfg.Server)
	if err != nil {
		return fmt.Errorf("tsubasa: resolve server %q: %w", c.cfg.Server, err)
	}

	var also []netip.AddrPort
	for _, raw := range c.cfg.Also {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if ap, err := netip.ParseAddrPort(raw); err == nil {
			also = append(also, ap)
		} else if a, err := netip.ParseAddr(raw); err == nil {
			also = append(also, netip.AddrPortFrom(a, 0))
		}
	}

	logger := c.cfg.Logger
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}

	rcfg := Config{
		PSK:        crypto.DerivePSK(c.cfg.Password),
		Win:        sizing.Window{Min: 64, Max: c.cfg.MaxWire},
		MaxWire:    c.cfg.MaxWire,
		Policy:     sizing.PolicyPad,
		FEC:        FECConfig{Enabled: c.cfg.FEC},
		Obfs:       c.cfg.Obfs,
		ObfsPrefix: c.cfg.ObfsPrefix,
		Look:       c.cfg.Look,
		LookName:   c.cfg.SNI,
		TwoKeys:    c.cfg.TwoKeys,
		Also:       also,
		Transport:  c.cfg.Transport,
		Paths:      c.cfg.Paths,
		Control:    c.cfg.Control,
		Rests:      true,
		Logger:     logger,
		OnSession: func(_ string, streams bool) {
			if streams {
				c.onceRdy.Do(func() { close(c.ready) })
			}
		},
	}

	app := newNoopPacketIO()
	var rc *Client
	if c.cfg.Via != "" {
		hopCfg := rcfg
		hopCfg.PSK = crypto.DerivePSK(c.cfg.Via)
		hopCfg.OnSession = nil
		innerCfg := Config{
			PSK:       rcfg.PSK,
			Win:       rcfg.Win,
			MaxWire:   rcfg.MaxWire,
			Policy:    rcfg.Policy,
			Rests:     true,
			Logger:    logger,
			OnSession: rcfg.OnSession,
		}
		rc = NewCarriedClientVia(app, []*net.UDPAddr{srvAddr}, hopCfg, innerCfg, c.cfg.Keepalive)
	} else {
		rc = NewPacketClient(app, []*net.UDPAddr{srvAddr}, rcfg, c.cfg.Keepalive)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	if err := rc.Start(runCtx); err != nil {
		cancel()
		_ = app.Close()
		return fmt.Errorf("tsubasa: start client: %w", err)
	}

	c.client = rc
	c.cancel = cancel
	c.started = true
	return nil
}

// WaitReady ensures the client is started and waits until the session supports streams.
func (c *EmbedClient) WaitReady(ctx context.Context) error {
	if err := c.ensureStarted(); err != nil {
		return err
	}
	c.mu.Lock()
	rc := c.client
	rdy := c.ready
	c.mu.Unlock()
	if rc != nil && rc.StreamsAvailable() {
		return nil
	}
	select {
	case <-rdy:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// DialTCP opens a reliable multiplexed TCP stream to addr (host:port) over Tsubasa.
func (c *EmbedClient) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	if err := c.WaitReady(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	rc := c.client
	c.mu.Unlock()
	if rc == nil {
		return nil, net.ErrClosed
	}
	return rc.OpenStream(addr)
}

// DialUDP opens a native UDP datagram flow to addr (host:port) over Tsubasa.
func (c *EmbedClient) DialUDP(ctx context.Context, addr string) (DatagramFlow, error) {
	if err := c.WaitReady(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	rc := c.client
	c.mu.Unlock()
	if rc == nil {
		return nil, net.ErrClosed
	}
	return rc.OpenUDP(addr)
}

// Close shuts down the underlying Tsubasa client session.
func (c *EmbedClient) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	cancel := c.cancel
	rc := c.client
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if rc != nil {
		rc.Wait()
	}
	return nil
}

// DatagramPacketConn adapts a connected Tsubasa DatagramFlow to net.PacketConn.
type DatagramPacketConn struct {
	flow   DatagramFlow
	remote net.Addr
}

// NewDatagramPacketConn wraps a DatagramFlow with a fixed remote address.
func NewDatagramPacketConn(flow DatagramFlow, remote net.Addr) *DatagramPacketConn {
	return &DatagramPacketConn{flow: flow, remote: remote}
}

func (c *DatagramPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	d, err := c.flow.ReadDatagram()
	if err != nil {
		return 0, nil, err
	}
	n := copy(p, d)
	return n, c.remote, nil
}

func (c *DatagramPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	if err := c.flow.SendDatagram(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *DatagramPacketConn) Close() error                       { return c.flow.Close() }
func (c *DatagramPacketConn) LocalAddr() net.Addr                { return &net.UDPAddr{} }
func (c *DatagramPacketConn) SetDeadline(t time.Time) error      { return c.flow.SetReadDeadline(t) }
func (c *DatagramPacketConn) SetReadDeadline(t time.Time) error  { return c.flow.SetReadDeadline(t) }
func (c *DatagramPacketConn) SetWriteDeadline(t time.Time) error { return nil }

type noopPacketIO struct {
	wake   chan struct{}
	closed chan struct{}
	once   sync.Once
}

func newNoopPacketIO() *noopPacketIO {
	return &noopPacketIO{
		wake:   make(chan struct{}, 1),
		closed: make(chan struct{}),
	}
}

func (n *noopPacketIO) ReadPacket() ([]byte, error) {
	select {
	case <-n.wake:
		return nil, ErrNoPacket
	case <-n.closed:
		return nil, net.ErrClosed
	}
}

func (n *noopPacketIO) WritePacket([]byte) error { return nil }

func (n *noopPacketIO) WakeRead() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

func (n *noopPacketIO) Close() error {
	n.once.Do(func() { close(n.closed) })
	return nil
}
