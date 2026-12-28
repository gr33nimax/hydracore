package snell

import (
	"context"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/common/uot"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	snellprotocol "github.com/sagernet/sing-snell"
	"github.com/sagernet/sing-snell/snellv5"
	"github.com/sagernet/sing-snell/snellv6"
	"github.com/sagernet/sing/common/auth"
	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const maxSnellExpandedPorts = 1024

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.SnellInboundOptions](registry, C.TypeSnell, NewInbound)
}

var _ adapter.TCPInjectableInbound = (*Inbound)(nil)

type snellUser struct {
	index int
	name  string
}

type snellServiceBox struct {
	service   snellprotocol.Service
	multiUser bool
}

type Inbound struct {
	inbound.Adapter
	router    adapter.ConnectionRouterEx
	logger    logger.ContextLogger
	listeners []*listener.Listener
	service   atomic.Pointer[snellServiceBox]
	version   int
	psk       []byte
	obfsMode  snellprotocol.ObfsMode
	v6Mode    snellv6.Mode
	multiUser bool
}

func parsePortNumber(raw string) (uint16, error) {
	trimmed := strings.TrimSpace(raw)
	n, err := strconv.Atoi(trimmed)
	if err != nil || n < 1 || n > 65535 {
		return 0, E.New("snell: invalid port: ", raw)
	}
	return uint16(n), nil
}

func parseListenPorts(listenPort uint16, listenPorts []string) ([]uint16, error) {
	seen := make(map[uint16]struct{})
	addPort := func(p uint16) error {
		if _, exists := seen[p]; exists {
			return nil
		}
		if len(seen) >= maxSnellExpandedPorts {
			return E.New("snell: listen_ports exceeds maximum of ", maxSnellExpandedPorts, " ports")
		}
		seen[p] = struct{}{}
		return nil
	}
	if listenPort != 0 {
		if err := addPort(listenPort); err != nil {
			return nil, err
		}
	}
	for _, entry := range listenPorts {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			return nil, E.New("snell: empty listen_ports entry")
		}
		sep := "-"
		if !strings.Contains(trimmed, "-") && strings.Contains(trimmed, ":") {
			sep = ":"
		}
		if strings.Contains(trimmed, sep) {
			startRaw, endRaw, ok := strings.Cut(trimmed, sep)
			if !ok || strings.Contains(endRaw, sep) {
				return nil, E.New("snell: invalid port range: ", entry)
			}
			start, err := parsePortNumber(startRaw)
			if err != nil {
				return nil, E.New("snell: invalid port range: ", entry)
			}
			end, err := parsePortNumber(endRaw)
			if err != nil {
				return nil, E.New("snell: invalid port range: ", entry)
			}
			if start > end {
				return nil, E.New("snell: inverted port range: ", entry)
			}
			if int(end)-int(start)+1 > maxSnellExpandedPorts {
				return nil, E.New("snell: listen_ports exceeds maximum of ", maxSnellExpandedPorts, " ports")
			}
			for p := int(start); p <= int(end); p++ {
				if err := addPort(uint16(p)); err != nil {
					return nil, err
				}
			}
		} else {
			port, err := parsePortNumber(trimmed)
			if err != nil {
				return nil, err
			}
			if err := addPort(port); err != nil {
				return nil, err
			}
		}
	}
	if len(seen) == 0 {
		return nil, E.New("snell: no valid ports configured")
	}
	ports := make([]uint16, 0, len(seen))
	for p := range seen {
		ports = append(ports, p)
	}
	slices.Sort(ports)
	return ports, nil
}

func (h *Inbound) buildMultiService(users []option.SnellUser) (*snellServiceBox, error) {
	var userList []snellUser
	var keyList [][]byte
	if len(users) > 0 {
		userList = make([]snellUser, len(users))
		keyList = make([][]byte, len(users))
		for index, user := range users {
			userList[index] = snellUser{index: index, name: user.Name}
			keyList[index] = []byte(user.UserKey)
		}
	}
	switch h.version {
	case 5:
		service, err := snellv5.NewMultiService[snellUser](snellv5.ServiceOptions{
			PSK:      h.psk,
			ObfsMode: h.obfsMode,
			Handler:  h,
		})
		if err != nil {
			return nil, err
		}
		if len(users) > 0 {
			if err := service.UpdateUsers(userList, keyList); err != nil {
				return nil, err
			}
		}
		return &snellServiceBox{service: service, multiUser: true}, nil
	case 6:
		service, err := snellv6.NewMultiService[snellUser](snellv6.ServerOptions{
			PSK:     h.psk,
			Mode:    h.v6Mode,
			Handler: h,
		})
		if err != nil {
			return nil, err
		}
		if len(users) > 0 {
			if err := service.UpdateUsers(userList, keyList); err != nil {
				return nil, err
			}
		}
		return &snellServiceBox{service: service, multiUser: true}, nil
	default:
		return nil, E.New("snell: unsupported version: ", h.version)
	}
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.SnellInboundOptions) (adapter.Inbound, error) {
	inbound := &Inbound{
		Adapter:   inbound.NewAdapter(C.TypeSnell, tag),
		router:    uot.NewRouter(router, logger),
		logger:    logger,
		version:   options.Version,
		psk:       []byte(options.PSK),
		multiUser: options.Users != nil,
	}
	var err error
	var box *snellServiceBox
	switch options.Version {
	case 5:
		inbound.obfsMode, err = snellprotocol.ParseObfsMode(options.ObfsOptions.ObfsMode)
		if err != nil {
			return nil, err
		}
		if inbound.multiUser {
			box, err = inbound.buildMultiService(options.Users)
		} else {
			var service snellprotocol.Service
			service, err = snellv5.NewService(snellv5.ServiceOptions{
				PSK:      inbound.psk,
				ObfsMode: inbound.obfsMode,
				Handler:  inbound,
			})
			box = &snellServiceBox{service: service, multiUser: false}
		}
	case 6:
		inbound.v6Mode, err = snellv6.ParseMode(options.V6Options.Mode)
		if err != nil {
			return nil, err
		}
		if inbound.multiUser {
			box, err = inbound.buildMultiService(options.Users)
		} else {
			var service snellprotocol.Service
			service, err = snellv6.NewService(snellv6.ServerOptions{
				PSK:     inbound.psk,
				Mode:    inbound.v6Mode,
				Handler: inbound,
			})
			box = &snellServiceBox{service: service, multiUser: false}
		}
	case 0:
		return nil, E.New("snell: missing version")
	default:
		return nil, E.New("snell: unsupported version: ", options.Version)
	}
	if err != nil {
		return nil, err
	}
	inbound.service.Store(box)
	if len(options.ListenPorts) == 0 {
		inbound.listeners = []*listener.Listener{listener.New(listener.Options{
			Context:           ctx,
			Logger:            logger,
			Network:           []string{N.NetworkTCP},
			Listen:            options.ListenOptions,
			ConnectionHandler: inbound,
		})}
	} else {
		ports, err := parseListenPorts(options.ListenOptions.ListenPort, options.ListenPorts)
		if err != nil {
			return nil, err
		}
		inbound.listeners = make([]*listener.Listener, 0, len(ports))
		for _, port := range ports {
			listenOpts := options.ListenOptions
			listenOpts.ListenPort = port
			inbound.listeners = append(inbound.listeners, listener.New(listener.Options{
				Context:           ctx,
				Logger:            logger,
				Network:           []string{N.NetworkTCP},
				Listen:            listenOpts,
				ConnectionHandler: inbound,
			}))
		}
	}
	return inbound, nil
}

func (h *Inbound) UpdateUsers(users []option.SnellUser) error {
	if !h.multiUser {
		return E.New("snell inbound is not in multi-user mode")
	}
	box, err := h.buildMultiService(users)
	if err != nil {
		return err
	}
	h.service.Store(box)
	return nil
}

func (h *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	for _, l := range h.listeners {
		if err := l.Start(); err != nil {
			return err
		}
		scope.Add(l.Close)
	}
	return nil
}

func (h *Inbound) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	err := h.service.Load().service.NewConnection(adapter.WithContext(ctx, &metadata), conn, metadata.Source, onClose)
	if err != nil {
		N.CloseOnHandshakeFailure(conn, onClose, err)
		if E.IsClosedOrCanceled(err) {
			h.logger.DebugContext(ctx, "connection closed: ", err)
		} else {
			h.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", metadata.Source))
		}
	}
}

func (h *Inbound) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	_, metadata := adapter.ExtendContext(ctx)
	if source.IsValid() {
		metadata.Source = source
	}
	if destination.IsValid() {
		metadata.Destination = destination
	}
	h.newConnection(ctx, conn, *metadata, onClose)
}

func (h *Inbound) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	_, metadata := adapter.ExtendContext(ctx)
	if source.IsValid() {
		metadata.Source = source
	}
	if destination.IsValid() {
		metadata.Destination = destination
	}
	h.newPacketConnection(ctx, conn, *metadata, onClose)
}

func (h *Inbound) newConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	if h.multiUser {
		userIdentity, loaded := auth.UserFromContext[snellUser](ctx)
		if !loaded {
			N.CloseOnHandshakeFailure(conn, onClose, os.ErrInvalid)
			return
		}
		user := userIdentity.name
		if user == "" {
			user = F.ToString(userIdentity.index)
		} else {
			metadata.User = user
		}
		h.logger.InfoContext(ctx, "[", user, "] inbound connection to ", metadata.Destination)
	} else {
		h.logger.InfoContext(ctx, "inbound connection to ", metadata.Destination)
	}
	h.router.RouteConnectionEx(ctx, conn, metadata, onClose)
}

func (h *Inbound) newPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	// The snell client in Surge rejects UDP responses with domain addresses.
	metadata.UDPDisableDomainUnmapping = true
	if h.multiUser {
		userIdentity, loaded := auth.UserFromContext[snellUser](ctx)
		if !loaded {
			N.CloseOnHandshakeFailure(conn, onClose, os.ErrInvalid)
			return
		}
		user := userIdentity.name
		if user == "" {
			user = F.ToString(userIdentity.index)
		} else {
			metadata.User = user
		}
		h.logger.InfoContext(ctx, "[", user, "] inbound packet connection from ", metadata.Source)
	} else {
		h.logger.InfoContext(ctx, "inbound packet connection from ", metadata.Source)
	}
	h.router.RoutePacketConnectionEx(ctx, conn, metadata, onClose)
}
