//go:build !with_gvisor

package csqtt

import (
	"context"
	"net/netip"
	"time"

	"github.com/sagernet/sing-tun"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
)

type tunnelStack struct{}

func newTunnelStack(
	ctx context.Context,
	logger logger.ContextLogger,
	gatewayV4 netip.Prefix,
	gatewayV6 netip.Prefix,
	mtu uint32,
	udpTimeout time.Duration,
	handler tun.Handler,
	onDownlink func([]byte),
) (*tunnelStack, error) {
	return nil, E.New("csqtt inbound requires with_gvisor build tag")
}

func (ts *tunnelStack) Start() error {
	return E.New("csqtt inbound requires with_gvisor build tag")
}

func (ts *tunnelStack) Inject([]byte) {}

func (ts *tunnelStack) Close() error {
	return nil
}
