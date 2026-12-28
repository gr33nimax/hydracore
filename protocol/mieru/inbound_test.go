package mieru

import (
	"context"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"time"

	mierupb "github.com/enfein/mieru/v3/pkg/appctl/appctlpb"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/stretchr/testify/require"
)

type mieruStubRouter struct {
	adapter.Router
}

func TestBuildMieruServerConfigFlexiblePortsAndTransports(t *testing.T) {
	baseUsers := []option.MieruUser{{Name: "alice", Password: "secret"}}

	// Default empty transport -> TCP, single port + dash range + colon range.
	cfg, names, err := buildMieruServerConfig(context.Background(), option.MieruInboundOptions{
		ListenPorts: badoption.Listable[string]{"8443", "2012-2014", "3000:3002"},
		Users:       baseUsers,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"alice"}, names)
	require.Nil(t, cfg.StreamListenerFactory)
	require.Nil(t, cfg.PacketListenerFactory)
	bindings := cfg.Config.GetPortBindings()
	require.Len(t, bindings, 3)
	require.Equal(t, int32(8443), bindings[0].GetPort())
	require.Equal(t, mierupb.TransportProtocol_TCP, bindings[0].GetProtocol())
	require.Equal(t, "2012-2014", bindings[1].GetPortRange())
	require.Equal(t, "3000-3002", bindings[2].GetPortRange())

	// Case-insensitive "udp".
	cfg, _, err = buildMieruServerConfig(context.Background(), option.MieruInboundOptions{
		ListenOptions: option.ListenOptions{ListenPort: 9000},
		Transport:     "udp",
		Users:         baseUsers,
	})
	require.NoError(t, err)
	require.Len(t, cfg.Config.GetPortBindings(), 1)
	require.Equal(t, mierupb.TransportProtocol_UDP, cfg.Config.GetPortBindings()[0].GetProtocol())

	// "TCP+UDP" and "both" emit both protocols per port entry.
	for _, tr := range []string{"TCP+UDP", "both", "tcp+udp", "BOTH"} {
		cfg, _, err = buildMieruServerConfig(context.Background(), option.MieruInboundOptions{
			ListenPorts: badoption.Listable[string]{"4000", "4010:4011"},
			Transport:   tr,
			Users:       baseUsers,
		})
		require.NoError(t, err)
		require.Len(t, cfg.Config.GetPortBindings(), 4)
		require.Equal(t, mierupb.TransportProtocol_TCP, cfg.Config.GetPortBindings()[0].GetProtocol())
		require.Equal(t, mierupb.TransportProtocol_UDP, cfg.Config.GetPortBindings()[1].GetProtocol())
		require.Equal(t, mierupb.TransportProtocol_TCP, cfg.Config.GetPortBindings()[2].GetProtocol())
		require.Equal(t, mierupb.TransportProtocol_UDP, cfg.Config.GetPortBindings()[3].GetProtocol())
	}

	// Invalid transport and port entries rejected.
	_, _, err = buildMieruServerConfig(context.Background(), option.MieruInboundOptions{
		ListenOptions: option.ListenOptions{ListenPort: 9000},
		Transport:     "quic",
		Users:         baseUsers,
	})
	require.Error(t, err)

	for _, bad := range []string{"", "0", "70000", "3000-2000", "1-2-3", "bad"} {
		_, _, err = buildMieruServerConfig(context.Background(), option.MieruInboundOptions{
			ListenPorts: badoption.Listable[string]{bad},
			Users:       baseUsers,
		})
		require.Error(t, err, "expected error for %q", bad)
	}
}

func TestMieruExplicitLoopbackBind(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.NewNOPFactory().NewLogger("mieru-test")
	listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))

	rawIn, err := NewInbound(ctx, &mieruStubRouter{}, logger, "mieru-lo", option.MieruInboundOptions{
		ListenOptions: option.ListenOptions{Listen: &listenIP},
		ListenPorts:   badoption.Listable[string]{strconv.Itoa(port)},
		Transport:     "TCP+UDP",
		Users:         []option.MieruUser{{Name: "alice", Password: "secret"}},
	})
	require.NoError(t, err)

	scope := adapter.NewScope(ctx, logger)
	defer func() { _ = scope.Close() }()
	require.NoError(t, rawIn.Start(adapter.StartStateStart, scope))

	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", conn.RemoteAddr().(*net.TCPAddr).IP.String())
	_ = conn.Close()
}
