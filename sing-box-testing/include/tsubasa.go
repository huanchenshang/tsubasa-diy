package include

import (
	"context"
	"net"
	"net/netip"
	"strconv"

	"github.com/AFK-in-RL/tsubasa/relay"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/adapter/outbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func registerTsubasaInbound(registry *inbound.Registry) {
	inbound.Register[option.TsubasaInboundOptions](registry, C.TypeTsubasa, newTsubasaInbound)
}

func registerTsubasaOutbound(registry *outbound.Registry) {
	outbound.Register[option.TsubasaOutboundOptions](registry, C.TypeTsubasa, newTsubasaOutbound)
}

type tsubasaInbound struct {
	inbound.Adapter
	router  adapter.Router
	logger  log.ContextLogger
	options option.TsubasaInboundOptions
	server  *relay.EmbedServer
}

func newTsubasaInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.TsubasaInboundOptions) (adapter.Inbound, error) {
	in := &tsubasaInbound{
		Adapter: inbound.NewAdapter(C.TypeTsubasa, tag),
		router:  router,
		logger:  logger,
		options: options,
	}

	listenHost := ""
	if options.Listen != nil && options.Listen.Build(netip.Addr{}).IsValid() {
		listenHost = options.Listen.Build(netip.Addr{}).String()
	}
	var listenAddr string
	if options.PortRange != "" {
		listenAddr = net.JoinHostPort(listenHost, options.PortRange)
	} else {
		listenAddr = net.JoinHostPort(listenHost, strconv.Itoa(int(options.ListenPort)))
	}

	users := make([]relay.EmbedUser, 0, len(options.Users))
	for _, u := range options.Users {
		users = append(users, relay.EmbedUser{
			Name:     u.Name,
			Password: u.Password,
		})
	}

	srv, err := relay.NewEmbedServer(relay.EmbedServerConfig{
		Listen:     listenAddr,
		Password:   options.Password,
		Users:      users,
		Transport:  options.Transport,
		FEC:        options.FEC,
		LookSite:   options.LookSite,
		Idle:       options.Idle.Build(),
		MaxRate:    options.MaxRate,
		ConnWindow: options.ConnWindow,
		Workers:    options.Workers,
		OnStream:   in.handleStream,
	})
	if err != nil {
		return nil, err
	}
	in.server = srv
	return in, nil
}

func (h *tsubasaInbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if err := h.server.Start(context.Background()); err != nil {
		return err
	}
	scope.Add(h.server.Close)
	return nil
}

func (h *tsubasaInbound) handleStream(ctx context.Context, user string, from netip.Addr, network, target string, conn net.Conn, dgram relay.DatagramFlow) {
	ctx = log.ContextWithNewID(ctx)
	var metadata adapter.InboundContext
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	//nolint:staticcheck
	metadata.InboundDetour = h.options.Detour
	if from.IsValid() {
		metadata.Source = M.SocksaddrFrom(from, 0)
	}
	metadata.Destination = M.ParseSocksaddr(target)
	if user != "" {
		metadata.User = user
	}

	if network == "udp" && dgram != nil {
		if user != "" {
			h.logger.InfoContext(ctx, "[", user, "] inbound packet connection to ", metadata.Destination)
		} else {
			h.logger.InfoContext(ctx, "inbound packet connection to ", metadata.Destination)
		}
		pc := relay.NewDatagramPacketConn(dgram, metadata.Destination.UDPAddr())
		h.router.RoutePacketConnectionEx(ctx, bufio.NewPacketConn(pc), metadata, nil)
		return
	}

	if user != "" {
		h.logger.InfoContext(ctx, "[", user, "] inbound connection to ", metadata.Destination)
	} else {
		h.logger.InfoContext(ctx, "inbound connection to ", metadata.Destination)
	}
	h.router.RouteConnectionEx(ctx, conn, metadata, nil)
}

var _ adapter.Outbound = (*tsubasaOutbound)(nil)

type tsubasaOutbound struct {
	outbound.Adapter
	logger log.ContextLogger
	client *relay.EmbedClient
}

func newTsubasaOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.TsubasaOutboundOptions) (adapter.Outbound, error) {
	serverAddr := net.JoinHostPort(options.Server, strconv.Itoa(int(options.ServerPort)))
	client, err := relay.NewEmbedClient(relay.EmbedClientConfig{
		Server:     serverAddr,
		Also:       []string(options.Also),
		Password:   options.Password,
		Via:        options.Via,
		Transport:  options.Transport,
		Obfs:       options.Obfs,
		ObfsPrefix: options.ObfsPrefix,
		Look:       options.Look,
		SNI:        options.SNI,
		TwoKeys:    options.TwoKeys,
		FEC:        options.FEC,
		Paths:      options.Paths,
		MaxWire:    options.MaxWire,
		Keepalive:  options.Keepalive.Build(),
	})
	if err != nil {
		return nil, err
	}
	return &tsubasaOutbound{
		Adapter: outbound.NewAdapterWithDialerOptions(C.TypeTsubasa, tag, []string{N.NetworkTCP, N.NetworkUDP}, options.DialerOptions),
		logger:  logger,
		client:  client,
	}, nil
}

func (h *tsubasaOutbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateInitialize {
		return nil
	}
	scope.Add(h.client.Close)
	return nil
}

func (h *tsubasaOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination
	switch N.NetworkName(network) {
	case N.NetworkTCP:
		h.logger.InfoContext(ctx, "outbound connection to ", destination)
		return h.client.DialTCP(ctx, destination.String())
	case N.NetworkUDP:
		conn, err := h.ListenPacket(ctx, destination)
		if err != nil {
			return nil, err
		}
		return bufio.NewBindPacketConn(conn, destination), nil
	default:
		return nil, E.New("unsupported network: ", network)
	}
}

func (h *tsubasaOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination
	h.logger.InfoContext(ctx, "outbound packet connection to ", destination)
	flow, err := h.client.DialUDP(ctx, destination.String())
	if err != nil {
		return nil, err
	}
	return relay.NewDatagramPacketConn(flow, destination.UDPAddr()), nil
}
