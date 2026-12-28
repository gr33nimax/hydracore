//go:build with_wireguard && with_gvisor

package wireguard

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/control"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/curve25519"
)

type wgStubNetworkManager struct {
	adapter.NetworkManager
}

func (m *wgStubNetworkManager) InterfaceFinder() control.InterfaceFinder        { return nil }
func (m *wgStubNetworkManager) InterfaceMonitor() tun.DefaultInterfaceMonitor    { return nil }
func (m *wgStubNetworkManager) NetworkMonitor() tun.NetworkUpdateMonitor         { return nil }
func (m *wgStubNetworkManager) AutoDetectInterface() bool                        { return false }
func (m *wgStubNetworkManager) AutoDetectInterfaceFunc() control.Func            { return nil }
func (m *wgStubNetworkManager) ProtectFunc() control.Func                        { return nil }
func (m *wgStubNetworkManager) AutoRedirectOutputMark() uint32                    { return 0 }
func (m *wgStubNetworkManager) AutoRedirectOutputMarkFunc() control.Func          { return nil }
func (m *wgStubNetworkManager) RegisterAutoRedirectOutputMark(uint32) error       { return nil }
func (m *wgStubNetworkManager) DefaultOptions() adapter.NetworkOptions            { return adapter.NetworkOptions{} }
func (m *wgStubNetworkManager) DefaultNetworkInterface() *adapter.NetworkInterface { return nil }

type wgStubDNSTransportManager struct {
	adapter.DNSTransportManager
}

func (m *wgStubDNSTransportManager) Transports() []adapter.DNSTransport { return nil }
func (m *wgStubDNSTransportManager) Default() adapter.DNSTransport      { return nil }

type wgEchoRouter struct {
	adapter.Router
	mu    sync.Mutex
	users map[string]int
}

func newWGEchoRouter() *wgEchoRouter {
	return &wgEchoRouter{users: make(map[string]int)}
}

func (r *wgEchoRouter) RouteConnectionEx(_ context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.mu.Lock()
	r.users[metadata.User]++
	r.mu.Unlock()
	go func() {
		defer func() {
			_ = conn.Close()
			if onClose != nil {
				onClose(nil)
			}
		}()
		_, _ = io.Copy(conn, conn)
	}()
}

func (r *wgEchoRouter) count(user string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.users[user]
}

func generateWGKeyPair(t *testing.T) (privB64, pubB64 string) {
	t.Helper()
	var priv [32]byte
	_, err := rand.Read(priv[:])
	require.NoError(t, err)
	priv[0] &= 248
	priv[31] &= 127
	priv[31] |= 64
	pub, err := curve25519.X25519(priv[:], curve25519.Basepoint)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(priv[:]), base64.StdEncoding.EncodeToString(pub)
}

func reserveUDPPort(t *testing.T) uint16 {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := uint16(pc.LocalAddr().(*net.UDPAddr).Port)
	require.NoError(t, pc.Close())
	return port
}

func startWGEndpoint(t *testing.T, ctx context.Context, router adapter.Router, tag string, opts option.WireGuardEndpointOptions) *Endpoint {
	t.Helper()
	logger := log.NewNOPFactory().NewLogger(tag)
	rawEp, err := NewEndpoint(ctx, router, logger, tag, opts)
	require.NoError(t, err)
	ep := rawEp.(*Endpoint)
	scope := adapter.NewScope(ctx, logger)
	t.Cleanup(func() {
		_ = scope.Close()
	})
	require.NoError(t, ep.Start(adapter.StartStateInitialize, scope))
	require.NoError(t, ep.Start(adapter.StartStateStart, scope))
	require.NoError(t, ep.Start(adapter.StartStatePostStart, scope))
	return ep
}

func TestValidateEndpointRejectsInvertedHeaderRanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*option.WireGuardAmnezia)
	}{
		{"h1", func(a *option.WireGuardAmnezia) { a.H1 = &badoption.Range[uint32]{From: 20, To: 10} }},
		{"h2", func(a *option.WireGuardAmnezia) { a.H2 = &badoption.Range[uint32]{From: 20, To: 10} }},
		{"h3", func(a *option.WireGuardAmnezia) { a.H3 = &badoption.Range[uint32]{From: 20, To: 10} }},
		{"h4", func(a *option.WireGuardAmnezia) { a.H4 = &badoption.Range[uint32]{From: 20, To: 10} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &option.WireGuardAmnezia{}
			tc.mutate(a)
			require.Error(t, validateEndpointResourceLimits(option.WireGuardEndpointOptions{Amnezia: a}))
		})
	}
}

func TestMultiInstanceAmneziaWGConcurrent20_30_31(t *testing.T) {
	ctx := service.ContextWithDefaultRegistry(context.Background())
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	service.MustRegister[adapter.NetworkManager](ctx, &wgStubNetworkManager{})
	service.MustRegister[adapter.DNSTransportManager](ctx, &wgStubDNSTransportManager{})

	router := newWGEchoRouter()
	randomTrailers := true
	disableCookies := false
	var hpKey [32]byte
	_, err := rand.Read(hpKey[:])
	require.NoError(t, err)
	hpKeyB64 := base64.StdEncoding.EncodeToString(hpKey[:])

	type instanceSpec struct {
		tag        string
		user       string
		serverCIDR string
		serverIP   string
		clientCIDR string
		amnezia    *option.WireGuardAmnezia
		srvPort    uint16
		srvPriv    string
		srvPub     string
		cliPriv    string
		cliPub     string
		server     *Endpoint
		client     *Endpoint
	}

	specs := []*instanceSpec{
		{
			tag:        "awg-20",
			user:       "user-20",
			serverCIDR: "10.20.0.1/24",
			serverIP:   "10.20.0.1",
			clientCIDR: "10.20.0.2/24",
			amnezia: &option.WireGuardAmnezia{
				JC: 2, JMin: 40, JMax: 80, S1: 24, S2: 36,
				H1: &badoption.Range[uint32]{From: 10001, To: 10005},
				H2: &badoption.Range[uint32]{From: 20001, To: 20005},
				H3: &badoption.Range[uint32]{From: 30001, To: 30005},
				H4: &badoption.Range[uint32]{From: 40001, To: 40005},
			},
		},
		{
			tag:        "awg-30",
			user:       "user-30",
			serverCIDR: "10.30.0.1/24",
			serverIP:   "10.30.0.1",
			clientCIDR: "10.30.0.2/24",
			amnezia: &option.WireGuardAmnezia{
				JC: 2, JMin: 40, JMax: 80, S1: 20, S2: 32, S3: 12, S4: 16,
				H1: &badoption.Range[uint32]{From: 11001, To: 11005},
				H2: &badoption.Range[uint32]{From: 21001, To: 21005},
				H3: &badoption.Range[uint32]{From: 31001, To: 31005},
				H4: &badoption.Range[uint32]{From: 41001, To: 41005},
				I1: "<b 0xc70000000108>",
				I2: "<r 16>",
			},
		},
		{
			tag:        "awg-31",
			user:       "user-31",
			serverCIDR: "10.31.0.1/24",
			serverIP:   "10.31.0.1",
			clientCIDR: "10.31.0.2/24",
			amnezia: &option.WireGuardAmnezia{
				JC: 2, JMin: 40, JMax: 80, S1: 20, S2: 32, S3: 12, S4: 16,
				H1:                     &badoption.Range[uint32]{From: 12001, To: 12005},
				H2:                     &badoption.Range[uint32]{From: 22001, To: 22005},
				H3:                     &badoption.Range[uint32]{From: 32001, To: 32005},
				H4:                     &badoption.Range[uint32]{From: 42001, To: 42005},
				I1:                     "<b 0xc70000000108>",
				I2:                     "<r 16>",
				HeaderProtectionKey:    hpKeyB64,
				ContentPaddingAddition: &badoption.Range[uint32]{From: 10, To: 20},
				RekeyAfterTime:         &badoption.Range[uint32]{From: 100, To: 140},
				RekeyTimeout:           &badoption.Range[uint32]{From: 4, To: 6},
				RejectAfterTime:        &badoption.Range[uint32]{From: 160, To: 200},
				KeepaliveTimeout:       &badoption.Range[uint32]{From: 8, To: 12},
				MaxHandshakeAttempts:   &badoption.Range[uint32]{From: 15, To: 20},
				RandomTrailers:         &randomTrailers,
				DisableCookies:         &disableCookies,
			},
		},
	}

	for _, sp := range specs {
		sp.srvPort = reserveUDPPort(t)
		sp.srvPriv, sp.srvPub = generateWGKeyPair(t)
		sp.cliPriv, sp.cliPub = generateWGKeyPair(t)

		srvPrefix := netip.MustParsePrefix(sp.serverCIDR)
		cliPrefix := netip.MustParsePrefix(sp.clientCIDR)
		cliAllowed := netip.PrefixFrom(cliPrefix.Addr(), 32)
		subnet := srvPrefix.Masked()

		sp.server = startWGEndpoint(t, ctx, router, sp.tag+"-srv", option.WireGuardEndpointOptions{
			Name:       sp.tag,
			MTU:        1280,
			Address:    badoption.Listable[netip.Prefix]{srvPrefix},
			PrivateKey: sp.srvPriv,
			ListenPort: sp.srvPort,
			Peers: []option.WireGuardPeer{{
				Name:       sp.user,
				PublicKey:  sp.cliPub,
				AllowedIPs: badoption.Listable[netip.Prefix]{cliAllowed},
			}},
			Amnezia: sp.amnezia,
		})
		sp.client = startWGEndpoint(t, ctx, router, sp.tag+"-cli", option.WireGuardEndpointOptions{
			Name:       sp.tag + "-c",
			MTU:        1280,
			Address:    badoption.Listable[netip.Prefix]{cliPrefix},
			PrivateKey: sp.cliPriv,
			Peers: []option.WireGuardPeer{{
				Address:    "127.0.0.1",
				Port:       sp.srvPort,
				PublicKey:  sp.srvPub,
				AllowedIPs: badoption.Listable[netip.Prefix]{subnet},
			}},
			Amnezia: sp.amnezia,
		})
	}

	checkEcho := func(sp *instanceSpec, payload string) {
		t.Helper()
		dCtx, dCancel := context.WithTimeout(ctx, 8*time.Second)
		defer dCancel()
		conn, err := sp.client.DialContext(dCtx, N.NetworkTCP, M.SocksaddrFrom(netip.MustParseAddr(sp.serverIP), 9000))
		require.NoError(t, err, "dial failed on %s", sp.tag)
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		_, err = conn.Write([]byte(payload))
		require.NoError(t, err)
		buf := make([]byte, len(payload))
		_, err = io.ReadFull(conn, buf)
		require.NoError(t, err)
		require.Equal(t, payload, string(buf))
	}

	var wg sync.WaitGroup
	for _, sp := range specs {
		wg.Add(1)
		go func(s *instanceSpec) {
			defer wg.Done()
			checkEcho(s, "hello-"+s.tag)
		}(sp)
	}
	wg.Wait()

	for _, sp := range specs {
		require.GreaterOrEqual(t, router.count(sp.user), 1, "expected user %s attribution", sp.user)
	}

	// Live UpdatePeers on awg-31 adds user-31-extra without disrupting existing peers.
	sp31 := specs[2]
	extraPriv, extraPub := generateWGKeyPair(t)
	require.NoError(t, sp31.server.UpdatePeers([]option.WireGuardPeer{
		{
			Name:       sp31.user,
			PublicKey:  sp31.cliPub,
			AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.31.0.2/32")},
		},
		{
			Name:       "user-31-extra",
			PublicKey:  extraPub,
			AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.31.0.3/32")},
		},
	}))
	extraClient := startWGEndpoint(t, ctx, router, "awg-31-extra-cli", option.WireGuardEndpointOptions{
		Name:       "awg-31-e",
		MTU:        1280,
		Address:    badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.31.0.3/24")},
		PrivateKey: extraPriv,
		Peers: []option.WireGuardPeer{{
			Address:    "127.0.0.1",
			Port:       sp31.srvPort,
			PublicKey:  sp31.srvPub,
			AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.31.0.0/24")},
		}},
		Amnezia: sp31.amnezia,
	})
	_ = extraClient

	for _, sp := range specs {
		checkEcho(sp, "after-update-"+sp.tag)
	}
	dCtx, dCancel := context.WithTimeout(ctx, 8*time.Second)
	defer dCancel()
	extraConn, err := extraClient.DialContext(dCtx, N.NetworkTCP, M.SocksaddrFrom(netip.MustParseAddr("10.31.0.1"), 9000))
	require.NoError(t, err)
	defer func() { _ = extraConn.Close() }()
	_ = extraConn.SetDeadline(time.Now().Add(5 * time.Second))
	_, err = extraConn.Write([]byte("extra-31"))
	require.NoError(t, err)
	extraBuf := make([]byte, len("extra-31"))
	_, err = io.ReadFull(extraConn, extraBuf)
	require.NoError(t, err)
	require.Equal(t, "extra-31", string(extraBuf))
	require.GreaterOrEqual(t, router.count("user-31-extra"), 1)
}
