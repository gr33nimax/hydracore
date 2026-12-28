package wireguard

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"

	"github.com/sagernet/sing-box/common/dialer"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
	"github.com/sagernet/wireguard-go/conn"
	"github.com/sagernet/wireguard-go/device"

	"go4.org/netipx"
)

type Endpoint struct {
	options        EndpointOptions
	peers          []peerConfig
	ipcConf        string
	allowedAddress []netip.Prefix
	tunDevice      Device
	returnDevice   *returnDeviceWrapper
	device         *device.Device
	bind           conn.Bind
	allowedIPs     *device.AllowedIPs
	egressPool     *tun.UDPEgressPool
	pause          pause.Manager
	pauseCallback  *list.Element[pause.Callback]
	stateAccess    sync.Mutex
}

type ipcSetter interface {
	IpcSet(string) error
}

func configureWireGuardDevice(device ipcSetter, config string) error {
	if err := device.IpcSet(config); err != nil {
		// The UAPI document contains private and pre-shared keys. Never attach
		// it to an error that can reach application or CI logs.
		return E.Cause(err, "setup wireguard")
	}
	return nil
}

func parsePeerConfigs(rawPeers []PeerOptions) ([]peerConfig, []netip.Prefix, error) {
	peers := make([]peerConfig, 0, len(rawPeers))
	seen := make(map[string]struct{}, len(rawPeers))
	var allowedPrefixBuilder netipx.IPSetBuilder
	for peerIndex, rawPeer := range rawPeers {
		peer := peerConfig{
			allowedIPs: rawPeer.AllowedIPs,
			keepalive:  rawPeer.PersistentKeepaliveInterval,
		}
		if rawPeer.Endpoint.Addr.IsValid() {
			peer.endpoint = rawPeer.Endpoint.AddrPort()
		} else if rawPeer.Endpoint.IsDomain() {
			peer.destination = rawPeer.Endpoint
		}
		publicKeyBytes, err := base64.StdEncoding.DecodeString(rawPeer.PublicKey)
		if err != nil {
			return nil, nil, E.Cause(err, "decode public key for peer ", peerIndex)
		}
		if len(publicKeyBytes) != device.NoisePublicKeySize {
			return nil, nil, E.New("invalid public key length for peer ", peerIndex, ": ", len(publicKeyBytes))
		}
		peer.publicKeyHex = hex.EncodeToString(publicKeyBytes)
		if _, dup := seen[peer.publicKeyHex]; dup {
			return nil, nil, E.New("duplicate public key for peer ", peerIndex)
		}
		seen[peer.publicKeyHex] = struct{}{}
		if rawPeer.PreSharedKey != "" {
			preSharedKeyBytes, err := base64.StdEncoding.DecodeString(rawPeer.PreSharedKey)
			if err != nil {
				return nil, nil, E.Cause(err, "decode pre shared key for peer ", peerIndex)
			}
			if len(preSharedKeyBytes) != device.NoisePresharedKeySize {
				return nil, nil, E.New("invalid pre shared key length for peer ", peerIndex, ": ", len(preSharedKeyBytes))
			}
			peer.preSharedKeyHex = hex.EncodeToString(preSharedKeyBytes)
		}
		if len(rawPeer.AllowedIPs) == 0 {
			return nil, nil, E.New("missing allowed ips for peer ", peerIndex)
		}
		for _, prefix := range rawPeer.AllowedIPs {
			allowedPrefixBuilder.AddPrefix(prefix)
		}
		peers = append(peers, peer)
	}
	allowedIPSet, err := allowedPrefixBuilder.IPSet()
	if err != nil {
		return nil, nil, err
	}
	return peers, allowedIPSet.Prefixes(), nil
}

func (e *Endpoint) attachDomainPeerResolver(wgDevice *device.Device, bind conn.Bind, peer peerConfig) error {
	if !peer.destination.IsDomain() || bind == nil {
		return nil
	}
	var publicKey device.NoisePublicKey
	common.Must(publicKey.FromHex(peer.publicKeyHex))
	wgPeer, found := wgDevice.LookupActivePeer(publicKey)
	if !found {
		return E.New("missing configured peer: ", peer.destination)
	}
	destination := peer.destination
	wgPeer.SetEndpointResolver(func() ([]conn.Endpoint, error) {
		addresses, lookupErr := e.options.ResolvePeer(destination.Fqdn)
		if lookupErr != nil {
			return nil, lookupErr
		}
		endpoints := make([]conn.Endpoint, 0, len(addresses))
		for _, address := range addresses {
			target := netip.AddrPortFrom(address, destination.Port)
			endpoint, parseErr := bind.ParseEndpoint(target.String())
			if parseErr != nil {
				return nil, parseErr
			}
			endpoints = append(endpoints, endpoint)
		}
		return endpoints, nil
	})
	return nil
}

const zeroPresharedKeyHex = "0000000000000000000000000000000000000000000000000000000000000000"

func buildPeerDiffIpc(oldPeers []peerConfig, newPeers []peerConfig) string {
	oldByKey := make(map[string]peerConfig, len(oldPeers))
	for _, peer := range oldPeers {
		oldByKey[peer.publicKeyHex] = peer
	}
	newKeys := make(map[string]struct{}, len(newPeers))
	for _, peer := range newPeers {
		newKeys[peer.publicKeyHex] = struct{}{}
	}
	var ipc strings.Builder
	for _, peer := range oldPeers {
		if _, keep := newKeys[peer.publicKeyHex]; keep {
			continue
		}
		ipc.WriteString("public_key=" + peer.publicKeyHex + "\nremove=true\n")
	}
	for _, peer := range newPeers {
		ipc.WriteString("public_key=" + peer.publicKeyHex + "\n")
		ipc.WriteString("replace_allowed_ips=true\n")
		for _, allowedIP := range peer.allowedIPs {
			ipc.WriteString("allowed_ip=" + allowedIP.String() + "\n")
		}
		if peer.endpoint.IsValid() {
			ipc.WriteString("endpoint=" + peer.endpoint.String() + "\n")
		}
		oldPeer, existed := oldByKey[peer.publicKeyHex]
		if peer.preSharedKeyHex != "" {
			ipc.WriteString("preshared_key=" + peer.preSharedKeyHex + "\n")
		} else if existed && oldPeer.preSharedKeyHex != "" {
			ipc.WriteString("preshared_key=" + zeroPresharedKeyHex + "\n")
		}
		ipc.WriteString("persistent_keepalive_interval=" + F.ToString(peer.keepalive) + "\n")
	}
	return ipc.String()
}

func (e *Endpoint) UpdatePeers(rawPeers []PeerOptions) error {
	newPeers, allowedAddresses, err := parsePeerConfigs(rawPeers)
	if err != nil {
		return err
	}
	e.stateAccess.Lock()
	defer e.stateAccess.Unlock()
	if e.device != nil {
		diffIpc := buildPeerDiffIpc(e.peers, newPeers)
		if diffIpc != "" {
			if err = configureWireGuardDevice(e.device, diffIpc); err != nil {
				return err
			}
		}
		for _, peer := range newPeers {
			if err = e.attachDomainPeerResolver(e.device, e.bind, peer); err != nil {
				return err
			}
		}
		e.allowedIPs = e.device.AllowedIPs()
	}
	e.peers = newPeers
	e.allowedAddress = allowedAddresses
	return nil
}

func NewEndpoint(options EndpointOptions) (*Endpoint, error) {
	if options.PrivateKey == "" {
		return nil, E.New("missing private key")
	}
	privateKeyBytes, err := base64.StdEncoding.DecodeString(options.PrivateKey)
	if err != nil {
		return nil, E.Cause(err, "decode private key")
	}
	privateKey := hex.EncodeToString(privateKeyBytes)
	ipcConf := "private_key=" + privateKey
	if options.ListenPort != 0 {
		ipcConf += "\nlisten_port=" + F.ToString(options.ListenPort)
	}
	peers, allowedAddresses, err := parsePeerConfigs(options.Peers)
	if err != nil {
		return nil, err
	}
	if options.MTU == 0 {
		options.MTU = 1408
	}
	deviceOptions := DeviceOptions{
		Context:         options.Context,
		Logger:          options.Logger,
		System:          options.System,
		Handler:         options.Handler,
		UDPTimeout:      options.UDPTimeout,
		ICMPTimeout:     options.ICMPTimeout,
		UDPMapping:      options.UDPMapping,
		UDPFiltering:    options.UDPFiltering,
		UDPNATMax:       options.UDPNATMax,
		InterfaceFinder: options.InterfaceFinder,
		CreateDialer:    options.CreateDialer,
		Name:            options.Name,
		MTU:             options.MTU,
		Address:         options.Address,
		AllowedAddress:  allowedAddresses,
	}
	tunDevice, err := NewDevice(deviceOptions)
	if err != nil {
		return nil, E.Cause(err, "create WireGuard device")
	}
	return &Endpoint{
		options:        options,
		peers:          peers,
		ipcConf:        ipcConf,
		allowedAddress: allowedAddresses,
		tunDevice:      tunDevice,
		returnDevice:   &returnDeviceWrapper{Device: tunDevice},
	}, nil
}

func (e *Endpoint) Start(postStart bool) error {
	hasDomainPeer := common.Any(e.peers, func(peer peerConfig) bool {
		return peer.destination.IsDomain()
	})
	if postStart != hasDomainPeer {
		return nil
	}
	var bind conn.Bind
	udpListener, isUDPListener := common.Cast[dialer.UDPListener](e.options.Dialer)
	if isUDPListener {
		listenerControl, _ := udpListener.UDPListenerControl()
		bind = conn.NewDefaultBind(listenerControl)
	} else {
		destination := M.Socksaddr{Addr: netip.IPv4Unspecified()}
		if len(e.peers) == 1 && e.peers[0].endpoint.IsValid() {
			destination = M.SocksaddrFromNetIP(e.peers[0].endpoint)
		}
		bind = NewClientBind(e.options.Context, e.options.Logger, e.options.Dialer, destination)
	}
	err := e.tunDevice.Start()
	if err != nil {
		return err
	}
	logger := &device.Logger{
		Verbosef: func(format string, args ...any) {
			e.options.Logger.Debug(fmt.Sprintf(strings.ToLower(format), args...))
		},
		Errorf: func(format string, args ...any) {
			e.options.Logger.Error(fmt.Sprintf(strings.ToLower(format), args...))
		},
	}
	wgDevice := device.NewDevice(e.options.Context, e.returnDevice, bind, logger, e.options.Workers, e.options.PreallocatedBuffersPerPool, e.options.DisablePauses)
	e.tunDevice.SetDevice(wgDevice)
	var ipcConf strings.Builder
	ipcConf.WriteString(e.ipcConf)
	if err = writeAmneziaOptions(&ipcConf, e.options.Amnezia); err != nil {
		return err
	}
	for _, peer := range e.peers {
		ipcConf.WriteString(peer.GenerateIpcLines())
	}
	err = configureWireGuardDevice(wgDevice, ipcConf.String())
	if err != nil {
		wgDevice.Close()
		return err
	}
	for _, peer := range e.peers {
		if err = e.attachDomainPeerResolver(wgDevice, bind, peer); err != nil {
			wgDevice.Close()
			return err
		}
	}
	e.device = wgDevice
	e.bind = bind
	e.pause = service.FromContext[pause.Manager](e.options.Context)
	if e.pause != nil {
		e.pauseCallback = e.pause.RegisterCallback(e.onPauseUpdated)
	}
	e.allowedIPs = wgDevice.AllowedIPs()
	return nil
}

func (e *Endpoint) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if !destination.Addr.IsValid() {
		return nil, E.Cause(os.ErrInvalid, "invalid non-IP destination")
	}
	return e.tunDevice.DialContext(ctx, network, destination)
}

func (e *Endpoint) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if !destination.Addr.IsValid() {
		return nil, E.Cause(os.ErrInvalid, "invalid non-IP destination")
	}
	return e.tunDevice.ListenPacket(ctx, destination)
}

func (e *Endpoint) Close() error {
	if e.pauseCallback != nil {
		e.pause.UnregisterCallback(e.pauseCallback)
		e.pauseCallback = nil
	}
	if e.egressPool != nil {
		e.egressPool.Close()
		e.egressPool = nil
	}
	e.stateAccess.Lock()
	defer e.stateAccess.Unlock()
	if e.device != nil {
		e.device.Down()
		e.device.Close()
		e.device = nil
		return nil
	}
	return e.tunDevice.Close()
}

func (e *Endpoint) Lookup(address netip.Addr) *device.Peer {
	if e.allowedIPs == nil {
		return nil
	}
	return e.allowedIPs.LookupFromPacket(netip.Addr{}, address, nil)
}

func (e *Endpoint) BindUpdate() error {
	e.stateAccess.Lock()
	defer e.stateAccess.Unlock()
	if e.device == nil || e.pause != nil && e.pause.IsNetworkPaused() {
		return nil
	}
	return e.device.BindUpdate()
}

func (e *Endpoint) onPauseUpdated(event int) {
	switch event {
	case pause.EventNetworkPause, pause.EventNetworkWake:
		go e.updateNetworkPause(event == pause.EventNetworkPause)
	}
}

func (e *Endpoint) updateNetworkPause(paused bool) {
	e.stateAccess.Lock()
	defer e.stateAccess.Unlock()
	if e.device == nil || paused != e.pause.IsNetworkPaused() {
		return
	}
	if paused {
		e.device.Down()
	} else {
		e.device.Up()
	}
}

type peerConfig struct {
	destination     M.Socksaddr
	endpoint        netip.AddrPort
	publicKeyHex    string
	preSharedKeyHex string
	allowedIPs      []netip.Prefix
	keepalive       uint16
}

func (c peerConfig) GenerateIpcLines() string {
	var ipcLines strings.Builder
	ipcLines.WriteString("\npublic_key=" + c.publicKeyHex)
	if c.endpoint.IsValid() {
		ipcLines.WriteString("\nendpoint=" + c.endpoint.String())
	}
	if c.preSharedKeyHex != "" {
		ipcLines.WriteString("\npreshared_key=" + c.preSharedKeyHex)
	}
	for _, allowedIP := range c.allowedIPs {
		ipcLines.WriteString("\nallowed_ip=" + allowedIP.String())
	}
	if c.keepalive > 0 {
		ipcLines.WriteString("\npersistent_keepalive_interval=" + F.ToString(c.keepalive))
	}
	return ipcLines.String()
}
