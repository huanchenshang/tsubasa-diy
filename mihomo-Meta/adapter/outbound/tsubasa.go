package outbound

import (
	"context"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/AFK-in-RL/tsubasa/relay"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
)

type Tsubasa struct {
	*Base
	client *relay.EmbedClient
	option *TsubasaOption
}

type TsubasaOption struct {
	BasicOption
	Name       string   `proxy:"name"`
	Server     string   `proxy:"server"`
	Port       int      `proxy:"port"`
	Password   string   `proxy:"password"`
	Transport  string   `proxy:"transport,omitempty"`
	Obfs       bool     `proxy:"obfs,omitempty"`
	ObfsPrefix string   `proxy:"obfs-prefix,omitempty"`
	Look       string   `proxy:"look,omitempty"`
	SNI        string   `proxy:"sni,omitempty"`
	TwoKeys    bool     `proxy:"two-keys,omitempty"`
	FEC        bool     `proxy:"fec,omitempty"`
	Paths      int      `proxy:"paths,omitempty"`
	MaxWire    int      `proxy:"max-wire,omitempty"`
	Keepalive  int      `proxy:"keepalive,omitempty"`
	Also       []string `proxy:"also,omitempty"`
	Via        string   `proxy:"via,omitempty"`
	UDP        bool     `proxy:"udp,omitempty"`
}

func (t *Tsubasa) DialContext(ctx context.Context, metadata *C.Metadata) (_ C.Conn, err error) {
	c, err := t.client.DialTCP(ctx, metadata.RemoteAddress())
	if err != nil {
		return nil, err
	}
	return NewConn(c, t), nil
}

func (t *Tsubasa) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (_ C.PacketConn, err error) {
	if err = t.ResolveUDP(ctx, metadata); err != nil {
		return nil, err
	}
	flow, err := t.client.DialUDP(ctx, metadata.RemoteAddress())
	if err != nil {
		return nil, err
	}
	pc := relay.NewDatagramPacketConn(flow, metadata.UDPAddr())
	return NewPacketConn(N.NewThreadSafePacketConn(pc), t), nil
}

// ProxyInfo implements C.ProxyAdapter
func (t *Tsubasa) ProxyInfo() C.ProxyInfo {
	info := t.Base.ProxyInfo()
	info.DialerProxy = t.option.DialerProxy
	return info
}

// Close implements C.ProxyAdapter
func (t *Tsubasa) Close() error {
	return t.client.Close()
}

func NewTsubasa(option TsubasaOption) (*Tsubasa, error) {
	addr := net.JoinHostPort(option.Server, strconv.Itoa(option.Port))
	obfs := option.Obfs
	obfsPrefix := strings.ToLower(strings.TrimSpace(option.ObfsPrefix))
	if obfsPrefix != "" && obfsPrefix != "none" {
		obfs = true
	}
	keepalive := time.Duration(option.Keepalive) * time.Second
	client, err := relay.NewEmbedClient(relay.EmbedClientConfig{
		Server:     addr,
		Also:       option.Also,
		Password:   option.Password,
		Via:        option.Via,
		Transport:  option.Transport,
		Obfs:       obfs,
		ObfsPrefix: obfsPrefix,
		Look:       option.Look,
		SNI:        option.SNI,
		TwoKeys:    option.TwoKeys,
		FEC:        option.FEC,
		Paths:      option.Paths,
		MaxWire:    option.MaxWire,
		Keepalive:  keepalive,
	})
	if err != nil {
		return nil, err
	}
	outbound := &Tsubasa{
		Base: NewBase(BaseOption{
			Name:         option.Name,
			Addr:         addr,
			Type:         C.Tsubasa,
			ProviderName: option.ProviderName,
			UDP:          option.UDP,
			TFO:          option.TFO,
			MPTCP:        option.MPTCP,
			Interface:    option.Interface,
			RoutingMark:  option.RoutingMark,
			Prefer:       option.IPVersion,
		}),
		client: client,
		option: &option,
	}
	return outbound, nil
}
