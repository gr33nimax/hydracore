package wireguard

import (
	"context"
	"encoding/base64"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/endpoint"
	"github.com/sagernet/sing-box/common/dialer"
	"github.com/sagernet/sing-box/common/iponly"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/wireguard"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

var (
	_ adapter.OutboundWithPreferredRoutes = (*Endpoint)(nil)
	_ adapter.InterfaceUpdateListener     = (*Endpoint)(nil)
	_ adapter.OutboundWithMultiplex       = (*Endpoint)(nil)
	_ dialer.PacketDialerWithDestination  = (*Endpoint)(nil)
)

const (
	maxWireGuardWorkers          = 64
	maxWireGuardBuffersPerPool   = 4096
	maxAmneziaJunkPacketCount    = 128
	maxAmneziaPacketPaddingBytes = 65_535
	maxAmneziaHandshakeJunkBytes = 4 * 1024 * 1024
	maxAmneziaTimerSeconds       = 24 * 60 * 60
	maxAmneziaHandshakeAttempts  = 128
	amneziaHeaderKeyBytes        = 32
)

func RegisterEndpoint(registry *endpoint.Registry) {
	endpoint.Register[option.WireGuardEndpointOptions](registry, C.TypeWireGuard, NewEndpoint)
}

type peerUserPrefix struct {
	prefix netip.Prefix
	user   string
}

type Endpoint struct {
	endpoint.Adapter
	ctx              context.Context
	router           adapter.Router
	dnsRouter        adapter.DNSRouter
	logger           logger.ContextLogger
	localAddresses   []netip.Prefix
	endpoint         *wireguard.Endpoint
	peerAccess       sync.RWMutex
	peerUserByAddr   map[netip.Addr]string
	peerUserPrefixes []peerUserPrefix
	bindAccess       sync.Mutex
	started          atomic.Bool
}

func NewEndpoint(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.WireGuardEndpointOptions) (adapter.Endpoint, error) {
	if err := validateEndpointResourceLimits(options); err != nil {
		return nil, err
	}
	ep := &Endpoint{
		Adapter:        endpoint.NewAdapterWithDialerOptions(C.TypeWireGuard, tag, []string{N.NetworkTCP, N.NetworkUDP}, options.DialerOptions),
		ctx:            ctx,
		router:         router,
		dnsRouter:      service.FromContext[adapter.DNSRouter](ctx),
		logger:         logger,
		localAddresses: options.Address,
	}
	ep.setPeerUsers(options.Peers)
	if options.Detour != "" && options.ListenPort != 0 {
		return nil, E.New("`listen_port` is conflict with `detour`")
	}
	outboundDialer, err := dialer.NewWithOptions(dialer.Options{
		Context: ctx,
		Options: options.DialerOptions,
		RemoteIsDomain: common.Any(options.Peers, func(it option.WireGuardPeer) bool {
			return !M.ParseAddr(it.Address).IsValid()
		}),
		ResolverOnDetour: true,
	})
	if err != nil {
		return nil, err
	}
	var udpTimeout time.Duration
	if options.UDPTimeout != 0 {
		udpTimeout = time.Duration(options.UDPTimeout)
	} else {
		udpTimeout = C.UDPTimeout
	}
	var amnezia *wireguard.AmneziaOptions
	if options.Amnezia != nil {
		amnezia = &wireguard.AmneziaOptions{
			JC:                     options.Amnezia.JC,
			JMin:                   options.Amnezia.JMin,
			JMax:                   options.Amnezia.JMax,
			S1:                     options.Amnezia.S1,
			S2:                     options.Amnezia.S2,
			S3:                     options.Amnezia.S3,
			S4:                     options.Amnezia.S4,
			H1:                     options.Amnezia.H1,
			H2:                     options.Amnezia.H2,
			H3:                     options.Amnezia.H3,
			H4:                     options.Amnezia.H4,
			I1:                     options.Amnezia.I1,
			I2:                     options.Amnezia.I2,
			I3:                     options.Amnezia.I3,
			I4:                     options.Amnezia.I4,
			I5:                     options.Amnezia.I5,
			HeaderProtectionKey:    options.Amnezia.HeaderProtectionKey,
			ContentPaddingAddition: options.Amnezia.ContentPaddingAddition,
			RekeyAfterTime:         options.Amnezia.RekeyAfterTime,
			RekeyTimeout:           options.Amnezia.RekeyTimeout,
			RejectAfterTime:        options.Amnezia.RejectAfterTime,
			KeepaliveTimeout:       options.Amnezia.KeepaliveTimeout,
			MaxHandshakeAttempts:   options.Amnezia.MaxHandshakeAttempts,
			RandomTrailers:         options.Amnezia.RandomTrailers,
			DisableCookies:         options.Amnezia.DisableCookies,
		}
	}
	networkManager := service.FromContext[adapter.NetworkManager](ctx)
	wgEndpoint, err := wireguard.NewEndpoint(wireguard.EndpointOptions{
		Context:         ctx,
		Logger:          logger,
		System:          options.System,
		Handler:         ep,
		UDPTimeout:      udpTimeout,
		ICMPTimeout:     C.ICMPTimeout,
		UDPMapping:      tun.NATMapping(options.UDPMapping),
		UDPFiltering:    tun.NATFiltering(options.UDPFiltering),
		UDPNATMax:       options.UDPNATMax,
		InterfaceFinder: networkManager.InterfaceFinder(),
		EgressPoolOptions: tun.UDPEgressPoolOptions{
			Logger:           logger,
			InterfaceFinder:  networkManager.InterfaceFinder(),
			InterfaceMonitor: networkManager.InterfaceMonitor(),
			ExcludeInterface: options.Name,
			IsExempt: func() bool {
				return networkManager.AutoRedirectOutputMark() != 0
			},
		},
		Dialer: outboundDialer,
		CreateDialer: func(interfaceName string) N.Dialer {
			return common.Must1(dialer.NewDefault(ctx, option.DialerOptions{
				AbstractDialerOptions: option.AbstractDialerOptions{
					BindInterface: interfaceName,
				},
			}))
		},
		Tag:        tag,
		Name:       options.Name,
		MTU:        options.MTU,
		Address:    options.Address,
		PrivateKey: options.PrivateKey,
		ListenPort: options.ListenPort,
		ResolvePeer: func(domain string) ([]netip.Addr, error) {
			return ep.dnsRouter.Lookup(ctx, domain, outboundDialer.(dialer.ResolveDialer).QueryOptions())
		},
		Peers:                      toTransportPeers(options.Peers),
		Workers:                    options.Workers,
		PreallocatedBuffersPerPool: options.PreallocatedBuffersPerPool,
		DisablePauses:              options.DisablePauses,
		Amnezia:                    amnezia,
	})
	if err != nil {
		return nil, err
	}
	ep.endpoint = wgEndpoint
	return ep, nil
}

func toTransportPeers(peers []option.WireGuardPeer) []wireguard.PeerOptions {
	return common.Map(peers, func(it option.WireGuardPeer) wireguard.PeerOptions {
		return wireguard.PeerOptions{
			Endpoint:                    M.ParseSocksaddrHostPort(it.Address, it.Port),
			PublicKey:                   it.PublicKey,
			PreSharedKey:                it.PreSharedKey,
			AllowedIPs:                  it.AllowedIPs,
			PersistentKeepaliveInterval: it.PersistentKeepaliveInterval,
		}
	})
}

func (w *Endpoint) UpdatePeers(peers []option.WireGuardPeer) error {
	if err := w.endpoint.UpdatePeers(toTransportPeers(peers)); err != nil {
		return err
	}
	w.setPeerUsers(peers)
	return nil
}

// validateEndpointResourceLimits runs during endpoint construction, so both
// libbox CheckConfig and the real runtime reject dangerous values before the
// WireGuard device starts. The pinned userspace implementation otherwise feeds
// workers directly to sync.WaitGroup.Add and allocates Amnezia junk/padding
// buffers from these publisher-controlled integers.
func validateEndpointResourceLimits(options option.WireGuardEndpointOptions) error {
	if options.Workers < 0 || options.Workers > maxWireGuardWorkers {
		return E.New("wireguard workers must be between 0 and ", maxWireGuardWorkers)
	}
	if options.PreallocatedBuffersPerPool > maxWireGuardBuffersPerPool {
		return E.New("wireguard preallocated_buffers_per_pool must be between 0 and ", maxWireGuardBuffersPerPool)
	}
	amnezia := options.Amnezia
	if amnezia == nil {
		return nil
	}
	if amnezia.JC < 0 || amnezia.JC > maxAmneziaJunkPacketCount {
		return E.New("wireguard amnezia jc must be between 0 and ", maxAmneziaJunkPacketCount)
	}
	if amnezia.JMin < 0 || amnezia.JMin > maxAmneziaPacketPaddingBytes {
		return E.New("wireguard amnezia jmin must be between 0 and ", maxAmneziaPacketPaddingBytes)
	}
	if amnezia.JMax < 0 || amnezia.JMax > maxAmneziaPacketPaddingBytes {
		return E.New("wireguard amnezia jmax must be between 0 and ", maxAmneziaPacketPaddingBytes)
	}
	if amnezia.JMin > amnezia.JMax {
		return E.New("wireguard amnezia jmin must not exceed jmax")
	}
	if int64(amnezia.JC)*int64(amnezia.JMax) > maxAmneziaHandshakeJunkBytes {
		return E.New("wireguard amnezia junk burst exceeds ", maxAmneziaHandshakeJunkBytes, " bytes")
	}
	for _, padding := range []struct {
		name  string
		value int
	}{
		{"s1", amnezia.S1},
		{"s2", amnezia.S2},
		{"s3", amnezia.S3},
		{"s4", amnezia.S4},
	} {
		if padding.value < 0 || padding.value > maxAmneziaPacketPaddingBytes {
			return E.New("wireguard amnezia ", padding.name, " must be between 0 and ", maxAmneziaPacketPaddingBytes)
		}
	}
	for _, headerRange := range []struct {
		name  string
		value *badoption.Range[uint32]
	}{
		{"h1", amnezia.H1},
		{"h2", amnezia.H2},
		{"h3", amnezia.H3},
		{"h4", amnezia.H4},
	} {
		if headerRange.value != nil && headerRange.value.From > headerRange.value.To {
			return E.New("wireguard amnezia ", headerRange.name, " range must be ordered (from <= to)")
		}
	}
	if amnezia.HeaderProtectionKey != "" {
		key, err := base64.StdEncoding.DecodeString(amnezia.HeaderProtectionKey)
		if err != nil || len(key) != amneziaHeaderKeyBytes {
			return E.New("wireguard amnezia header_protection_key must encode exactly ", amneziaHeaderKeyBytes, " bytes")
		}
	}
	for _, boundedRange := range []struct {
		name  string
		value *badoption.Range[uint32]
		max   uint32
	}{
		{"content_padding_addition", amnezia.ContentPaddingAddition, maxAmneziaPacketPaddingBytes},
		{"rekey_after_time", amnezia.RekeyAfterTime, maxAmneziaTimerSeconds},
		{"rekey_timeout", amnezia.RekeyTimeout, maxAmneziaTimerSeconds},
		{"reject_after_time", amnezia.RejectAfterTime, maxAmneziaTimerSeconds},
		{"keepalive_timeout", amnezia.KeepaliveTimeout, maxAmneziaTimerSeconds},
		{"max_handshake_attempts", amnezia.MaxHandshakeAttempts, maxAmneziaHandshakeAttempts},
	} {
		if boundedRange.value == nil {
			continue
		}
		if boundedRange.value.From > boundedRange.value.To || boundedRange.value.To > boundedRange.max {
			return E.New("wireguard amnezia ", boundedRange.name, " must be an ordered range between 0 and ", boundedRange.max)
		}
	}
	return nil
}

func (w *Endpoint) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	switch stage {
	case adapter.StartStateInitialize:
		scope.Add(w.endpoint.Close)
	case adapter.StartStateStart:
		return w.endpoint.Start(false)
	case adapter.StartStatePostStart:
		err := w.endpoint.Start(true)
		if err != nil {
			return err
		}
		w.started.Store(true)
		scope.Add(func() error {
			w.bindAccess.Lock()
			w.started.Store(false)
			w.bindAccess.Unlock()
			return nil
		})
	}
	return nil
}

func (w *Endpoint) MultiplexEnabled() bool {
	return true
}

func (w *Endpoint) InterfaceUpdated(ctx context.Context) {
	if !w.started.Load() {
		return
	}
	go w.updateBind(ctx)
}

func (w *Endpoint) updateBind(ctx context.Context) {
	w.bindAccess.Lock()
	defer w.bindAccess.Unlock()
	if ctx.Err() != nil || !w.started.Load() {
		return
	}
	err := w.endpoint.BindUpdate()
	if err != nil {
		w.logger.Error(E.Cause(err, "update bind"))
	}
}

func (w *Endpoint) PreMatchFlow(network string, destination netip.Addr) adapter.PreMatchAction {
	return adapter.PreMatchFlow
}

func (w *Endpoint) PortAddresses() (netip.Addr, netip.Addr) {
	return w.endpoint.PortAddresses()
}

func (w *Endpoint) PortMTU() uint32 {
	return w.endpoint.PortMTU()
}

func (w *Endpoint) AttachReturn(returnPath tun.Return) error {
	return w.endpoint.AttachReturn(returnPath)
}

func (w *Endpoint) DetachReturn(returnPath tun.Return) error {
	return w.endpoint.DetachReturn(returnPath)
}

func (w *Endpoint) setPeerUsers(peers []option.WireGuardPeer) {
	byAddr := make(map[netip.Addr]string)
	var prefixes []peerUserPrefix
	for _, peer := range peers {
		if peer.Name == "" {
			continue
		}
		for _, allowed := range peer.AllowedIPs {
			prefix := allowed.Masked()
			if !prefix.IsValid() {
				continue
			}
			addr := prefix.Addr().Unmap()
			if (addr.Is4() && prefix.Bits() == 32) || (addr.Is6() && prefix.Bits() == 128) {
				byAddr[addr] = peer.Name
				continue
			}
			prefixes = append(prefixes, peerUserPrefix{
				prefix: prefix,
				user:   peer.Name,
			})
		}
	}
	slices.SortFunc(prefixes, func(a, b peerUserPrefix) int {
		if a.prefix.Bits() != b.prefix.Bits() {
			return b.prefix.Bits() - a.prefix.Bits()
		}
		return 0
	})
	w.peerAccess.Lock()
	w.peerUserByAddr = byAddr
	w.peerUserPrefixes = prefixes
	w.peerAccess.Unlock()
}

func (w *Endpoint) lookupPeerUser(addr netip.Addr) string {
	if !addr.IsValid() {
		return ""
	}
	unmapped := addr.Unmap()
	w.peerAccess.RLock()
	defer w.peerAccess.RUnlock()
	if user, ok := w.peerUserByAddr[unmapped]; ok {
		return user
	}
	for _, entry := range w.peerUserPrefixes {
		if entry.prefix.Contains(unmapped) || entry.prefix.Contains(addr) {
			return entry.user
		}
	}
	return ""
}

func (w *Endpoint) JudgeFlow(network uint8, source netip.AddrPort, destination netip.AddrPort, firstPacket []byte) tun.FlowVerdict {
	for _, localPrefix := range w.localAddresses {
		if destination.Addr() == localPrefix.Addr() {
			return tun.FlowVerdict{Action: tun.ActionAccept}
		}
	}
	return adapter.JudgeFlow(w.router, adapter.InboundContext{
		Inbound:     w.Tag(),
		InboundType: w.Type(),
		User:        w.lookupPeerUser(source.Addr()),
	}, network, source, destination, firstPacket)
}

func (w *Endpoint) NewDNSPacket(payload []byte, source M.Socksaddr, destination M.Socksaddr, writer N.PacketWriter) {
	ctx := log.ContextWithNewID(w.ctx)
	var metadata adapter.InboundContext
	metadata.Inbound = w.Tag()
	metadata.InboundType = w.Type()
	metadata.Network = N.NetworkUDP
	metadata.Source = source
	metadata.Destination = destination
	metadata.Protocol = C.ProtocolDNS
	metadata.User = w.lookupPeerUser(source.Addr)
	if metadata.User != "" {
		w.logger.InfoContext(ctx, "[", metadata.User, "] inbound DNS packet from ", source)
	} else {
		w.logger.InfoContext(ctx, "inbound DNS packet from ", source)
	}
	w.router.HijackDNSPacket(ctx, payload, writer, metadata)
}

func (w *Endpoint) WritePackets(packets [][]byte) error {
	if !w.started.Load() {
		return E.New("WireGuard is not ready yet")
	}
	return w.endpoint.WritePackets(packets)
}

func (w *Endpoint) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	var metadata adapter.InboundContext
	metadata.Inbound = w.Tag()
	metadata.InboundType = w.Type()
	metadata.Source = source
	metadata.User = w.lookupPeerUser(source.Addr)
	for _, localPrefix := range w.localAddresses {
		if destination.Addr == localPrefix.Addr() {
			metadata.OriginDestination = destination
			if destination.Addr.Is4() {
				destination.Addr = netip.AddrFrom4([4]uint8{127, 0, 0, 1})
			} else {
				destination.Addr = netip.IPv6Loopback()
			}
			break
		}
	}
	metadata.Destination = destination
	if metadata.User != "" {
		w.logger.InfoContext(ctx, "[", metadata.User, "] inbound connection from ", source, " to ", metadata.Destination)
	} else {
		w.logger.InfoContext(ctx, "inbound connection from ", source)
		w.logger.InfoContext(ctx, "inbound connection to ", metadata.Destination)
	}
	w.router.RouteConnectionEx(ctx, conn, metadata, onClose)
}

func (w *Endpoint) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	var metadata adapter.InboundContext
	metadata.Inbound = w.Tag()
	metadata.InboundType = w.Type()
	metadata.Source = source
	metadata.Destination = destination
	metadata.User = w.lookupPeerUser(source.Addr)
	for _, localPrefix := range w.localAddresses {
		if destination.Addr == localPrefix.Addr() {
			metadata.OriginDestination = destination
			if destination.Addr.Is4() {
				metadata.Destination.Addr = netip.AddrFrom4([4]uint8{127, 0, 0, 1})
			} else {
				metadata.Destination.Addr = netip.IPv6Loopback()
			}
			conn = bufio.NewNATPacketConn(bufio.NewNetPacketConn(conn), metadata.OriginDestination, metadata.Destination)
		}
	}
	if metadata.User != "" {
		w.logger.InfoContext(ctx, "[", metadata.User, "] inbound packet connection from ", source, " to ", destination)
	} else {
		w.logger.InfoContext(ctx, "inbound packet connection from ", source)
		w.logger.InfoContext(ctx, "inbound packet connection to ", destination)
	}
	w.router.RoutePacketConnectionEx(ctx, conn, metadata, onClose)
}

func (w *Endpoint) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	switch network {
	case N.NetworkTCP:
		w.logger.InfoContext(ctx, "outbound connection to ", destination)
	case N.NetworkUDP:
		w.logger.InfoContext(ctx, "outbound packet connection to ", destination)
	}
	if !w.started.Load() {
		return nil, E.New("WireGuard is not ready yet")
	}
	if destination.IsDomain() {
		destinationAddresses, err := w.dnsRouter.Lookup(ctx, destination.Fqdn, adapter.DNSQueryOptions{})
		if err != nil {
			return nil, err
		}
		return N.DialSerial(ctx, w.endpoint, network, destination, destinationAddresses)
	} else if !destination.Addr.IsValid() {
		return nil, E.New("invalid destination: ", destination)
	}
	return w.endpoint.DialContext(ctx, network, destination)
}

func (w *Endpoint) ListenPacketWithDestination(ctx context.Context, destination M.Socksaddr) (net.PacketConn, netip.Addr, error) {
	w.logger.InfoContext(ctx, "outbound packet connection to ", destination)
	if !w.started.Load() {
		return nil, netip.Addr{}, E.New("WireGuard is not ready yet")
	}
	if destination.IsDomain() {
		destinationAddresses, err := w.dnsRouter.Lookup(ctx, destination.Fqdn, adapter.DNSQueryOptions{})
		if err != nil {
			return nil, netip.Addr{}, err
		}
		packetConn, destinationAddress, err := N.ListenSerial(ctx, w.endpoint, destination, destinationAddresses)
		if err != nil {
			return nil, netip.Addr{}, err
		}
		return iponly.NewPacketConn(w.logger, packetConn), destinationAddress, nil
	}
	packetConn, err := w.endpoint.ListenPacket(ctx, destination)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	if destination.IsIP() {
		return iponly.NewPacketConn(w.logger, packetConn), destination.Addr, nil
	}
	return iponly.NewPacketConn(w.logger, packetConn), netip.Addr{}, nil
}

func (w *Endpoint) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	packetConn, destinationAddress, err := w.ListenPacketWithDestination(ctx, destination)
	if err != nil {
		return nil, err
	}
	if destinationAddress.IsValid() && destination != M.SocksaddrFrom(destinationAddress, destination.Port) {
		return bufio.NewNATPacketConn(bufio.NewPacketConn(packetConn), M.SocksaddrFrom(destinationAddress, destination.Port), destination), nil
	}
	return packetConn, nil
}

func (w *Endpoint) PreferredDomain(metadata *adapter.InboundContext, domain string) bool {
	return false
}

func (w *Endpoint) PreferredAddress(metadata *adapter.InboundContext, address netip.Addr) bool {
	if !w.started.Load() {
		return false
	}
	return w.endpoint.Lookup(address) != nil
}
