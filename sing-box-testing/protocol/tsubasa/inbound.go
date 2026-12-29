package tsubasa

import (
	"context"
	"net"
	"net/netip"
	"strconv"

	"github.com/AFK-in-RL/tsubasa/relay"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.TsubasaInboundOptions](registry, C.TypeTsubasa, NewInbound)
}

type Inbound struct {
	inbound.Adapter
	router  adapter.Router
	logger  log.ContextLogger
	options option.TsubasaInboundOptions
	server  *relay.EmbedServer
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.TsubasaInboundOptions) (adapter.Inbound, error) {
	in := &Inbound{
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

func (h *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if err := h.server.Start(context.Background()); err != nil {
		return err
	}
	scope.Add(h.server.Close)
	return nil
}

func (h *Inbound) handleStream(ctx context.Context, user string, from netip.Addr, network, target string, conn net.Conn, dgram relay.DatagramFlow) {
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
