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

func reserveTCPPort(t *testing.T) uint16 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := uint16(ln.Addr().(*net.TCPAddr).Port)
	require.NoError(t, ln.Close())
	return port
}

func TestSnellRaceFreeUpdateUsers(t *testing.T) {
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
			port := reserveTCPPort(t)

			rawIn, err := NewInbound(ctx, router, logger, "snell-"+tc.name, option.SnellInboundOptions{
				Version: tc.version,
				AbstractSnellInboundOptions: option.AbstractSnellInboundOptions{
					ListenOptions: option.ListenOptions{
						Listen:     &listenIP,
						ListenPort: port,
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

			addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port).String()
			conn, dErr := net.DialTimeout("tcp", addr, 2*time.Second)
			require.NoError(t, dErr)
			_ = conn.Close()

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
