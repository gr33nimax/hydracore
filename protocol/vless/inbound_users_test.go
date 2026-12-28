package vless

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-vmess/vless"
	"github.com/sagernet/sing/common/auth"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type captureRouter struct {
	mu    sync.Mutex
	users []string
}

func (r *captureRouter) RouteConnection(context.Context, net.Conn, adapter.InboundContext) error {
	return nil
}

func (r *captureRouter) RoutePacketConnection(context.Context, N.PacketConn, adapter.InboundContext) error {
	return nil
}

func (r *captureRouter) RouteConnectionEx(_ context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.mu.Lock()
	r.users = append(r.users, metadata.User)
	r.mu.Unlock()
	_ = conn.Close()
	if onClose != nil {
		onClose(nil)
	}
}

func (r *captureRouter) RoutePacketConnectionEx(_ context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.mu.Lock()
	r.users = append(r.users, metadata.User)
	r.mu.Unlock()
	_ = conn.Close()
	if onClose != nil {
		onClose(nil)
	}
}

func TestVLESSUpdateUsersRaceFreeAttribution(t *testing.T) {
	router := &captureRouter{}
	in := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeVLESS, "vless-test"),
		router:  router,
		logger:  log.NewNOPFactory().NewLogger("vless-test"),
	}
	in.service = vless.NewService[vlessUser](in.logger, adapter.NewUpstreamContextHandler(in.newConnectionEx, in.newPacketConnectionEx))

	usersBig := []option.VLESSUser{
		{Name: "alice", UUID: "11111111-1111-1111-1111-111111111111"},
		{Name: "bob", UUID: "22222222-2222-2222-2222-222222222222"},
		{Name: "carol", UUID: "33333333-3333-3333-3333-333333333333"},
	}
	usersSmall := []option.VLESSUser{
		{Name: "carol", UUID: "33333333-3333-3333-3333-333333333333"},
	}
	in.UpdateUsers(usersBig)

	// Stale index 2 from old list still attributes cleanly as "carol" even after shrinking.
	in.UpdateUsers(usersSmall)
	c1, c2 := net.Pipe()
	defer c2.Close()
	ctx := auth.ContextWithUser(context.Background(), vlessUser{index: 2, name: "carol"})
	in.newConnectionEx(ctx, c1, adapter.InboundContext{}, nil)

	router.mu.Lock()
	require.Equal(t, []string{"carol"}, router.users)
	router.mu.Unlock()

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				if i%2 == 0 {
					in.UpdateUsers(usersBig)
				} else {
					in.UpdateUsers(usersSmall)
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				a, b := net.Pipe()
				go b.Close()
				uCtx := auth.ContextWithUser(context.Background(), vlessUser{index: 2, name: "carol"})
				in.newConnectionEx(uCtx, a, adapter.InboundContext{}, nil)
			}
		}()
	}
	wg.Wait()
}
