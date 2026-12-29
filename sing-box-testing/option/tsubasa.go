package option

import "github.com/sagernet/sing/common/json/badoption"

type TsubasaInboundOptions struct {
	ListenOptions
	Password   string                         `json:"password,omitempty"`
	Users      []TsubasaUser                  `json:"users,omitempty"`
	Transport  string                         `json:"transport,omitempty"`
	FEC        bool                           `json:"fec,omitempty"`
	LookSite   string                         `json:"look_site,omitempty"`
	Idle       badoption.Duration             `json:"idle,omitempty"`
	MaxRate    int64                          `json:"max_rate,omitempty"`
	ConnWindow uint64                         `json:"conn_window,omitempty"`
	Workers    int                            `json:"workers,omitempty"`
	PortRange  string                         `json:"port_range,omitempty"`
}

type TsubasaUser struct {
	Name     string `json:"name,omitempty"`
	Password string `json:"password,omitempty"`
}

type TsubasaOutboundOptions struct {
	DialerOptions
	ServerOptions
	Password   string                     `json:"password,omitempty"`
	Also       badoption.Listable[string] `json:"also,omitempty"`
	Via        string                     `json:"via,omitempty"`
	Transport  string                     `json:"transport,omitempty"`
	Obfs       bool                       `json:"obfs,omitempty"`
	ObfsPrefix string                     `json:"obfs_prefix,omitempty"`
	Look       string                     `json:"look,omitempty"`
	SNI        string                     `json:"sni,omitempty"`
	TwoKeys    bool                       `json:"two_keys,omitempty"`
	FEC        bool                       `json:"fec,omitempty"`
	Paths      int                        `json:"paths,omitempty"`
	MaxWire    int                        `json:"max_wire,omitempty"`
	Keepalive  badoption.Duration         `json:"keepalive,omitempty"`
}
