package snell

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/stretchr/testify/require"
)

type snellStubRouter struct {
	adapter.Router
}

func reserveTCPPorts(t *testing.T, count int) []uint16 {
	t.Helper()
	var lns []net.Listener
	ports := make([]uint16, 0, count)
	for i := 0; i < count; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		lns = append(lns, ln)
		ports = append(ports, uint16(ln.Addr().(*net.TCPAddr).Port))
	}
	for _, ln := range lns {
		require.NoError(t, ln.Close())
	}
	return ports
}

func TestSnellParseListenPorts(t *testing.T) {
	ports, err := parseListenPorts(32000, []string{"32001-32003", "32004:32005", "32002"})
	require.NoError(t, err)
	require.Equal(t, []uint16{32000, 32001, 32002, 32003, 32004, 32005}, ports)

	for _, bad := range [][]string{
		{""},
		{"0"},
		{"70000"},
		{"32005-32001"},
		{"32000-34000"},
		{"abc"},
		{"1-2-3"},
	} {
		_, err = parseListenPorts(0, bad)
		require.Error(t, err, "expected error for %v", bad)
	}
}

func TestSnellMultiPortListenersAndRaceFreeUpdateUsers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int
		psk     string
	}{
		{"v5", 5, "0123456789abcdef"},
		{"v6", 6, "0123456789abcdef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			logger := log.NewNOPFactory().NewLogger("snell-test")
			router := &snellStubRouter{}
			listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
			ports := reserveTCPPorts(t, 2)

			rawIn, err := NewInbound(ctx, router, logger, "snell-"+tc.name, option.SnellInboundOptions{
				Version: tc.version,
				AbstractSnellInboundOptions: option.AbstractSnellInboundOptions{
					ListenOptions: option.ListenOptions{Listen: &listenIP},
					ListenPorts: badoption.Listable[string]{
						netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), ports[0]).String()[len("127.0.0.1:"):],
						netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), ports[1]).String()[len("127.0.0.1:"):],
					},
					PSK:   tc.psk,
					Users: []option.SnellUser{}, // non-nil empty slice enables multi-user mode with 0 users
				},
			})
			require.NoError(t, err)
			in := rawIn.(*Inbound)
			require.True(t, in.multiUser)

			scope := adapter.NewScope(ctx, logger)
			defer func() { _ = scope.Close() }()
			require.NoError(t, in.Start(adapter.StartStateStart, scope))

			for _, p := range ports {
				addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), p).String()
				conn, dErr := net.DialTimeout("tcp", addr, 2*time.Second)
				require.NoError(t, dErr)
				_ = conn.Close()
			}

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				for i := 0; i < 40; i++ {
					require.NoError(t, in.UpdateUsers([]option.SnellUser{{Name: "alice", UserKey: "key-alice"}}))
					require.NoError(t, in.UpdateUsers(nil))
				}
			}()
			go func() {
				defer wg.Done()
				for i := 0; i < 40; i++ {
					require.NotNil(t, in.service.Load())
				}
			}()
			wg.Wait()
		})
	}
}
