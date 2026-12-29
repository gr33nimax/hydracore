package option

import "github.com/sagernet/sing/common/json/badoption"

type CSQTTInboundOptions struct {
	ListenOptions
	Subnet      string             `json:"subnet,omitempty"`
	IPv6Subnet  string             `json:"ipv6_subnet,omitempty"`
	DNS         string             `json:"dns,omitempty"`
	MTU         uint32             `json:"mtu,omitempty"`
	MaxWorkers  uint16             `json:"max_workers,omitempty"`
	IdleTimeout badoption.Duration `json:"idle_timeout,omitempty"`
	Users       []CSQTTUser        `json:"users,omitempty"`
}

type CSQTTUser struct {
	Name       string `json:"name,omitempty"`
	Password   string `json:"password"`
	MaxWorkers uint16 `json:"max_workers,omitempty"`
	IP         string `json:"ip,omitempty"`
}
