package shadowtls

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net"
	"sync/atomic"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/dialer"
	"github.com/sagernet/sing-box/common/listener"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-shadowtls"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.ShadowTLSInboundOptions](registry, C.TypeShadowTLS, NewInbound)
}

type Inbound struct {
	inbound.Adapter
	router     adapter.Router
	logger     logger.ContextLogger
	listener   *listener.Listener
	baseConfig shadowtls.ServiceConfig
	service    atomic.Pointer[shadowtls.Service]
	references []string
}

func buildShadowTLSService(base shadowtls.ServiceConfig, users []option.ShadowTLSUser) (*shadowtls.Service, error) {
	cfg := base
	if cfg.Version == 3 {
		if len(users) == 0 {
			var dummy [32]byte
			if _, err := rand.Read(dummy[:]); err != nil {
				return nil, err
			}
			cfg.Users = []shadowtls.User{{
				Name:     "",
				Password: hex.EncodeToString(dummy[:]),
			}}
		} else {
			cfg.Users = common.Map(users, func(it option.ShadowTLSUser) shadowtls.User {
				return shadowtls.User(it)
			})
		}
	} else {
		cfg.Users = common.Map(users, func(it option.ShadowTLSUser) shadowtls.User {
			return shadowtls.User(it)
		})
	}
	return shadowtls.NewService(cfg)
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.ShadowTLSInboundOptions) (adapter.Inbound, error) {
	inbound := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeShadowTLS, tag),
		router:  router,
		logger:  logger,
	}

	if options.Version == 0 {
		options.Version = 1
	}

	var handshakeForServerName map[string]shadowtls.HandshakeConfig
	if options.Version > 1 {
		handshakeForServerName = make(map[string]shadowtls.HandshakeConfig)
		if options.HandshakeForServerName != nil {
			for _, entry := range options.HandshakeForServerName.Entries() {
				if entry.Value.Detour != "" {
					inbound.references = append(inbound.references, entry.Value.Detour)
				}
				handshakeDialer, err := dialer.New(ctx, entry.Value.DialerOptions, entry.Value.ServerIsDomain())
				if err != nil {
					return nil, err
				}
				handshakeForServerName[entry.Key] = shadowtls.HandshakeConfig{
					Server: entry.Value.ServerOptions.Build(),
					Dialer: handshakeDialer,
				}
			}
		}
	}
	serverIsDomain := options.Handshake.ServerIsDomain()
	if options.WildcardSNI != option.ShadowTLSWildcardSNIOff {
		serverIsDomain = true
	}
	handshakeDialer, err := dialer.New(ctx, options.Handshake.DialerOptions, serverIsDomain)
	if err != nil {
		return nil, err
	}
	if options.Handshake.Detour != "" {
		inbound.references = append(inbound.references, options.Handshake.Detour)
	}
	baseConfig := shadowtls.ServiceConfig{
		Version:  options.Version,
		Password: options.Password,
		Handshake: shadowtls.HandshakeConfig{
			Server: options.Handshake.ServerOptions.Build(),
			Dialer: handshakeDialer,
		},
		HandshakeForServerName: handshakeForServerName,
		StrictMode:             options.StrictMode,
		WildcardSNI:            shadowtls.WildcardSNI(options.WildcardSNI),
		Handler:                (*inboundHandler)(inbound),
		Logger:                 logger,
	}
	service, err := buildShadowTLSService(baseConfig, options.Users)
	if err != nil {
		return nil, err
	}
	inbound.baseConfig = baseConfig
	inbound.service.Store(service)
	inbound.listener = listener.New(listener.Options{
		Context:           ctx,
		Logger:            logger,
		Network:           []string{N.NetworkTCP},
		Listen:            options.ListenOptions,
		ConnectionHandler: inbound,
	})
	return inbound, nil
}

func (h *Inbound) UpdateUsersE(users []option.ShadowTLSUser) error {
	if h.baseConfig.Version != 3 {
		return E.New("shadowtls hot user sync requires version 3")
	}
	service, err := buildShadowTLSService(h.baseConfig, users)
	if err != nil {
		return err
	}
	h.service.Store(service)
	return nil
}

func (h *Inbound) UpdateUsers(users []option.ShadowTLSUser) {
	if err := h.UpdateUsersE(users); err != nil {
		h.logger.Error(E.Cause(err, "update users"))
	}
}

func (h *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	err := h.listener.Start()
	if err != nil {
		return err
	}
	scope.Add(h.listener.Close)
	return nil
}

func (h *Inbound) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	err := h.service.Load().NewConnection(adapter.WithContext(log.ContextWithNewID(ctx), &metadata), conn, metadata.Source, metadata.Destination, onClose)
	N.CloseOnHandshakeFailure(conn, onClose, err)
	if err != nil {
		if E.IsClosedOrCanceled(err) {
			h.logger.DebugContext(ctx, "connection closed: ", err)
		} else {
			h.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", metadata.Source))
		}
	}
}

type inboundHandler Inbound

func (h *inboundHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	var metadata adapter.InboundContext
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	//nolint:staticcheck
	metadata.InboundDetour = h.listener.ListenOptions().Detour
	//nolint:staticcheck
	metadata.Source = source
	metadata.Destination = destination
	if userName, _ := auth.UserFromContext[string](ctx); userName != "" {
		metadata.User = userName
		h.logger.InfoContext(ctx, "[", userName, "] inbound connection to ", metadata.Destination)
	} else {
		metadata.User = adapter.ContextFrom(ctx).User
		h.logger.InfoContext(ctx, "inbound connection to ", metadata.Destination)
	}
	h.router.RouteConnectionEx(ctx, conn, metadata, onClose)
}

func (h *Inbound) References() ([]string, []string) {
	return h.references, nil
}
