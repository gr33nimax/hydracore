package trojan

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
	"github.com/sagernet/sing-box/transport/trojan"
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

func TestTrojanUpdateUsersRaceFreeAttribution(t *testing.T) {
	router := &captureRouter{}
	in := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeTrojan, "trojan-test"),
		router:  router,
		logger:  log.NewNOPFactory().NewLogger("trojan-test"),
	}
	in.service = trojan.NewService[trojanUser](adapter.NewUpstreamContextHandler(in.newConnection, in.newPacketConnection), nil, in.logger)

	usersBig := []option.TrojanUser{
		{Name: "alice", Password: "p1"},
		{Name: "bob", Password: "p2"},
		{Name: "carol", Password: "p3"},
	}
	usersSmall := []option.TrojanUser{
		{Name: "carol", Password: "p3"},
	}
	in.UpdateUsers(usersBig)
	in.UpdateUsers(usersSmall)

	// Stale index 2 from old list still resolves to "carol" without panicking.
	c1, c2 := net.Pipe()
	defer c2.Close()
	ctx := auth.ContextWithUser(context.Background(), trojanUser{index: 2, name: "carol"})
	in.newConnection(ctx, c1, adapter.InboundContext{}, nil)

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
				uCtx := auth.ContextWithUser(context.Background(), trojanUser{index: 2, name: "carol"})
				in.newConnection(uCtx, a, adapter.InboundContext{}, nil)
			}
		}()
	}
	wg.Wait()
}
