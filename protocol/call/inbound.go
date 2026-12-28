//go:build !with_call_client || with_call_server

package call

import (
	"context"
	"net"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/dialer"
	H "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/common/listener"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/call"
	"github.com/sagernet/sing-box/transport/call/vk"
	vkparasite "github.com/sagernet/sing-box/transport/call/vk-parasite"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/bufio/deadline"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.CallInboundOptions](registry, C.TypeCall, NewInbound)
}

var _ H.CallsPoolManager = (*Inbound)(nil)

type Inbound struct {
	inbound.Adapter
	ctx      context.Context
	router   adapter.ConnectionRouterEx
	logger   logger.ContextLogger
	options  option.CallInboundOptions
	dialer   N.Dialer
	bridge   *call.Bridge
	listener *listener.Listener
	server   *vkparasite.Server
	roomPool *vk.RoomPool
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.CallInboundOptions) (adapter.Inbound, error) {
	mode := options.Mode
	if mode == "" {
		mode = "p2p"
	}
	if !H.SupportsCallMode(mode) {
		return nil, E.New("call mode is not included in this HydraCore role: ", mode)
	}
	if options.Platform == "" {
		return nil, E.New("missing platform")
	}
	outboundDialer, err := dialer.NewWithOptions(dialer.Options{
		Context:          ctx,
		Options:          options.DialerOptions,
		RemoteIsDomain:   true,
		ResolverOnDetour: true,
	})
	if err != nil {
		return nil, err
	}
	h := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeCall, tag),
		ctx:     ctx,
		router:  router,
		logger:  logger,
		options: options,
		dialer:  outboundDialer,
	}
	if options.Mode == "vk_parasite" {
		if options.Platform != "vk" {
			return nil, E.New("call vk_parasite is only supported for vk")
		}
		if options.Listen == nil || options.ListenPort == 0 {
			return nil, E.New("missing listen or listen_port")
		}
		h.listener = listener.New(listener.Options{
			Context: ctx,
			Logger:  logger,
			Listen: option.ListenOptions{
				Listen:        options.Listen,
				ListenPort:    options.ListenPort,
				BindInterface: options.BindInterface,
				RoutingMark:   options.RoutingMark,
				ReuseAddr:     options.ReuseAddr,
				NetNs:         options.NetNs,
				UDPFragment:   options.UDPFragment,
				Detour:        options.Detour,
			},
		})
		users := make([]vkparasite.ServerUser, 0, len(options.Users))
		for _, user := range options.Users {
			users = append(users, vkparasite.ServerUser{Name: user.Name, Password: user.Password, MaxSessions: user.MaxSessions})
		}
		h.server, err = vkparasite.NewServer(ctx, vkparasite.ServerOptions{
			ObfsPassword:          options.ObfsPassword,
			Users:                 users,
			MaxSessions:           options.MaxSessions,
			MaxWorkersPerSession:  options.MaxWorkersPerSession,
			MaxPendingHandshakes:  options.MaxPendingHandshakes,
			HandshakeTimeout:      time.Duration(options.HandshakeTimeout),
			SessionIdleTimeout:    time.Duration(options.SessionIdleTimeout),
			UDPReceiveBufferBytes: options.UDPReceiveBufferBytes,
			UDPSendBufferBytes:    options.UDPSendBufferBytes,
			SessionHandler:        h.handleParasiteSession,
		}, logger)
		if err != nil {
			return nil, err
		}
		poolOpts := vk.RoomPoolOptions{
			AutoStart: options.RoomPool != nil && options.RoomPool.Enabled,
		}
		if options.RoomPool != nil {
			poolOpts.Size = options.RoomPool.Size
			poolOpts.RefreshInterval = time.Duration(options.RoomPool.RefreshInterval)
			poolOpts.ProbeInterval = time.Duration(options.RoomPool.ProbeInterval)
			poolOpts.ConfirmationDelay = time.Duration(options.RoomPool.ConfirmationDelay)
			poolOpts.PeerID = options.RoomPool.PeerID
		}
		dnsRouter := service.FromContext[adapter.DNSRouter](ctx)
		var lookupHost vk.HostLookupFunc
		if dnsRouter != nil {
			lookupHost = func(lookupCtx context.Context, host string) ([]string, error) {
				addrs, lookupErr := dnsRouter.Lookup(lookupCtx, host, adapter.DNSQueryOptions{})
				if lookupErr != nil {
					return nil, lookupErr
				}
				out := make([]string, 0, len(addrs))
				for _, addr := range addrs {
					out = append(out, addr.String())
				}
				return out, nil
			}
		}
		roomClient := vk.NewDefaultRoomClient(h.dialer, lookupHost, logger)
		h.roomPool, err = vk.NewRoomPool(ctx, roomClient, logger, poolOpts)
		if err != nil {
			return nil, err
		}
		if len(options.Cookies) > 0 {
			if seedErr := h.roomPool.SeedCredentials(options.Cookies.Header()); seedErr != nil {
				return nil, seedErr
			}
		}
	}
	return h, nil
}

func (h *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage == adapter.StartStateStart {
		scope.Add(h.Close)
	}
	if h.server != nil {
		if stage == adapter.StartStateStart {
			packetConn, err := h.listener.ListenUDP()
			if err != nil {
				return err
			}
			return h.server.Start(packetConn)
		}
		if stage == adapter.StartStatePostStart && h.roomPool != nil {
			h.roomPool.Start()
		}
		return nil
	}
	if stage != adapter.StartStatePostStart {
		return nil
	}
	go h.run()
	return nil
}

func (h *Inbound) Close() error {
	if h.server != nil {
		var poolErr error
		if h.roomPool != nil {
			poolErr = h.roomPool.Close()
		}
		serverErr := h.server.Close()
		listenerErr := h.listener.Close()
		if poolErr != nil {
			return poolErr
		}
		if serverErr != nil {
			return serverErr
		}
		return listenerErr
	}
	if h.bridge == nil {
		return nil
	}
	return h.bridge.Close()
}

func (h *Inbound) PoolStatus() H.CallsRoomPoolStatus {
	if h.roomPool == nil {
		return H.CallsRoomPoolStatus{
			Tag:        h.Tag(),
			State:      "unconfigured",
			AuthState:  "missing",
			JoinLinks:  []string{},
			JoinTokens: []string{},
			Slots:      []H.CallsRoomSlotStatus{},
		}
	}
	status := h.roomPool.Status()
	status.Tag = h.Tag()
	return status
}

func (h *Inbound) SetPoolCredentials(ctx context.Context, cookieHeader string, validate bool, bootstrap bool) (H.CallsRoomPoolStatus, error) {
	if h.roomPool == nil {
		return h.PoolStatus(), E.New("call inbound is not in vk_parasite server mode")
	}
	status, err := h.roomPool.SetCredentials(ctx, cookieHeader, validate, bootstrap)
	status.Tag = h.Tag()
	return status, err
}

func (h *Inbound) RotatePool(ctx context.Context, slot int) (H.CallsRoomPoolStatus, error) {
	if h.roomPool == nil {
		return h.PoolStatus(), E.New("call inbound is not in vk_parasite server mode")
	}
	status, err := h.roomPool.Rotate(ctx, slot)
	status.Tag = h.Tag()
	return status, err
}

func (h *Inbound) UpdateUsers(users []option.CallUser) error {
	if h.server == nil {
		return E.New("call inbound is not in vk_parasite server mode")
	}
	converted := make([]vkparasite.ServerUser, 0, len(users))
	for _, user := range users {
		converted = append(converted, vkparasite.ServerUser{
			Name:        user.Name,
			Password:    user.Password,
			MaxSessions: user.MaxSessions,
		})
	}
	return h.server.UpdateUsers(converted)
}

func (h *Inbound) run() {
	dnsRouter := service.FromContext[adapter.DNSRouter](h.ctx)
	bridge, err := call.Connect(h.ctx, call.Config{
		Platform:     h.options.Platform,
		Mode:         h.options.Mode,
		JoinLink:     h.options.JoinLink,
		CookieString: h.options.Cookies.Header(),
		Email:        h.options.Email,
		Password:     h.options.Password,
		ReadBuffer:   h.options.ReadBuffer,
		Role:         call.RoleCreator,
		Dialer:       h.dialer,
		DNSRouter:    dnsRouter,
		Logger:       h.logger,
	})
	if err != nil {
		h.logger.ErrorContext(h.ctx, err)
		return
	}
	h.bridge = bridge
	bridge.SetAcceptHandler(func(conn net.Conn, destination string) {
		h.handleConnection(conn, M.ParseSocksaddr(destination), "")
	})
	bridge.SetUDPAcceptHandler(func(conn net.Conn, destination string) {
		h.handlePacketConnection(bufio.NewUnbindPacketConnWithAddr(conn, M.ParseSocksaddr(destination)), M.ParseSocksaddr(destination), "")
	})
}

func (h *Inbound) handleParasiteSession(info vkparasite.SessionInfo, relay *vkparasite.QUICRelay) error {
	relay.SetAcceptHandler(func(conn net.Conn, destination string) {
		h.handleConnection(conn, M.ParseSocksaddr(destination), info.User)
	})
	relay.SetUDPAcceptHandler(func(conn net.Conn, destination string) {
		parsed := M.ParseSocksaddr(destination)
		h.handlePacketConnection(bufio.NewUnbindPacketConnWithAddr(conn, parsed), parsed, info.User)
	})
	return nil
}

func normalizedReadBuffer(value int) int {
	if value <= 0 {
		return 32768
	}
	return value
}

func (h *Inbound) handleConnection(conn net.Conn, destination M.Socksaddr, user string) {
	ctx := log.ContextWithNewID(h.ctx)
	var metadata adapter.InboundContext
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	metadata.Source = M.Socksaddr{}
	metadata.Destination = destination
	metadata.User = user
	h.logger.InfoContext(ctx, "inbound connection to ", destination)
	h.router.RouteConnectionEx(ctx, deadline.NewConn(conn), metadata, N.OnceClose(func(it error) {
		conn.Close()
	}))
}

func (h *Inbound) handlePacketConnection(conn N.PacketConn, destination M.Socksaddr, user string) {
	ctx := log.ContextWithNewID(h.ctx)
	var metadata adapter.InboundContext
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	metadata.Source = M.Socksaddr{}
	metadata.Destination = destination
	metadata.User = user
	h.logger.InfoContext(ctx, "inbound packet connection to ", destination)
	h.router.RoutePacketConnectionEx(ctx, conn, metadata, N.OnceClose(func(it error) {
		conn.Close()
	}))
}
