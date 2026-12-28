package wireguard

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"io"
	"net/netip"
	"os"
	"strings"
	"testing"

	"github.com/sagernet/wireguard-go/conn"
	"github.com/sagernet/wireguard-go/device"
	"github.com/sagernet/wireguard-go/tun"
	"github.com/stretchr/testify/require"
)

type memoryTUN struct {
	events chan tun.Event
	closed chan struct{}
}

func newMemoryTUN() *memoryTUN {
	return &memoryTUN{
		events: make(chan tun.Event),
		closed: make(chan struct{}),
	}
}

func (m *memoryTUN) File() *os.File { return nil }

func (m *memoryTUN) Read([][]byte, []int, int) (int, error) {
	<-m.closed
	return 0, io.EOF
}

func (m *memoryTUN) Write(bufs [][]byte, _ int) (int, error) {
	return len(bufs), nil
}

func (m *memoryTUN) MTU() (int, error)     { return 1420, nil }
func (m *memoryTUN) Name() (string, error) { return "memwg0", nil }
func (m *memoryTUN) Events() <-chan tun.Event {
	return m.events
}
func (m *memoryTUN) BatchSize() int { return 1 }
func (m *memoryTUN) Close() error {
	select {
	case <-m.closed:
	default:
		close(m.closed)
		close(m.events)
	}
	return nil
}

func testKeyBase64(b byte) (string, string) {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = b
	}
	raw[0] = b + 1
	return base64.StdEncoding.EncodeToString(raw), hex.EncodeToString(raw)
}

func TestParsePeerConfigsValidation(t *testing.T) {
	key1, _ := testKeyBase64(1)
	psk1, _ := testKeyBase64(9)
	validPrefix := []netip.Prefix{netip.MustParsePrefix("10.8.0.2/32")}

	t.Run("valid peer", func(t *testing.T) {
		peers, allowed, err := parsePeerConfigs([]PeerOptions{{
			PublicKey:    key1,
			PreSharedKey: psk1,
			AllowedIPs:   validPrefix,
		}})
		require.NoError(t, err)
		require.Len(t, peers, 1)
		require.Len(t, allowed, 1)
	})

	t.Run("invalid base64 public key", func(t *testing.T) {
		_, _, err := parsePeerConfigs([]PeerOptions{{PublicKey: "not-base64!!!", AllowedIPs: validPrefix}})
		require.Error(t, err)
	})

	t.Run("wrong public key length", func(t *testing.T) {
		_, _, err := parsePeerConfigs([]PeerOptions{{PublicKey: base64.StdEncoding.EncodeToString([]byte{1, 2, 3}), AllowedIPs: validPrefix}})
		require.Error(t, err)
	})

	t.Run("wrong psk length", func(t *testing.T) {
		_, _, err := parsePeerConfigs([]PeerOptions{{PublicKey: key1, PreSharedKey: base64.StdEncoding.EncodeToString([]byte{1, 2}), AllowedIPs: validPrefix}})
		require.Error(t, err)
	})

	t.Run("missing allowed ips", func(t *testing.T) {
		_, _, err := parsePeerConfigs([]PeerOptions{{PublicKey: key1}})
		require.Error(t, err)
	})

	t.Run("duplicate public keys", func(t *testing.T) {
		_, _, err := parsePeerConfigs([]PeerOptions{
			{PublicKey: key1, AllowedIPs: validPrefix},
			{PublicKey: key1, AllowedIPs: []netip.Prefix{netip.MustParsePrefix("10.8.0.3/32")}},
		})
		require.Error(t, err)
	})
}

func TestBuildPeerDiffIpc(t *testing.T) {
	oldPeers := []peerConfig{
		{
			publicKeyHex:    "aa",
			preSharedKeyHex: "11",
			allowedIPs:      []netip.Prefix{netip.MustParsePrefix("10.8.0.2/32")},
			keepalive:       25,
		},
		{
			publicKeyHex: "bb",
			allowedIPs:   []netip.Prefix{netip.MustParsePrefix("10.8.0.3/32")},
		},
	}
	newPeers := []peerConfig{
		{
			publicKeyHex: "aa",
			allowedIPs:   []netip.Prefix{netip.MustParsePrefix("10.8.0.20/32")},
			keepalive:    0,
		},
		{
			publicKeyHex:    "cc",
			preSharedKeyHex: "22",
			allowedIPs:      []netip.Prefix{netip.MustParsePrefix("10.8.0.4/32")},
			keepalive:       15,
		},
	}
	diff := buildPeerDiffIpc(oldPeers, newPeers)
	require.NotContains(t, diff, "replace_peers=true")
	require.Contains(t, diff, "public_key=bb\nremove=true\n")
	require.Contains(t, diff, "public_key=aa\nreplace_allowed_ips=true\nallowed_ip=10.8.0.20/32\npreshared_key="+zeroPresharedKeyHex+"\npersistent_keepalive_interval=0\n")
	require.Contains(t, diff, "public_key=cc\nreplace_allowed_ips=true\nallowed_ip=10.8.0.4/32\npreshared_key=22\npersistent_keepalive_interval=15\n")
}

func TestEndpointUpdatePeersLiveDevice(t *testing.T) {
	privB64, _ := testKeyBase64(10)
	privBytes, err := base64.StdEncoding.DecodeString(privB64)
	require.NoError(t, err)
	privHex := hex.EncodeToString(privBytes)

	peer1B64, peer1Hex := testKeyBase64(20)
	peer2B64, peer2Hex := testKeyBase64(30)
	peer3B64, peer3Hex := testKeyBase64(40)

	memTun := newMemoryTUN()
	defer memTun.Close()
	bind := conn.NewDefaultBind(nil)
	wgDevice := device.NewDevice(context.Background(), memTun, bind, &device.Logger{
		Verbosef: func(string, ...any) {},
		Errorf:   func(string, ...any) {},
	}, 1, 0, false)
	defer wgDevice.Close()

	initialRaw := []PeerOptions{
		{PublicKey: peer1B64, AllowedIPs: []netip.Prefix{netip.MustParsePrefix("10.8.0.2/32")}, PersistentKeepaliveInterval: 25},
		{PublicKey: peer2B64, AllowedIPs: []netip.Prefix{netip.MustParsePrefix("10.8.0.3/32")}},
	}
	initialPeers, initialAllowed, err := parsePeerConfigs(initialRaw)
	require.NoError(t, err)

	var initIpc strings.Builder
	initIpc.WriteString("private_key=" + privHex)
	for _, p := range initialPeers {
		initIpc.WriteString(p.GenerateIpcLines())
	}
	require.NoError(t, configureWireGuardDevice(wgDevice, initIpc.String()))

	ep := &Endpoint{
		device:         wgDevice,
		bind:           bind,
		peers:          initialPeers,
		allowedAddress: initialAllowed,
		allowedIPs:     wgDevice.AllowedIPs(),
	}

	var pk1, pk2, pk3 device.NoisePublicKey
	require.NoError(t, pk1.FromHex(peer1Hex))
	require.NoError(t, pk2.FromHex(peer2Hex))
	require.NoError(t, pk3.FromHex(peer3Hex))
	origPeer1 := wgDevice.LookupPeer(pk1)
	require.NotNil(t, origPeer1)
	require.NotNil(t, wgDevice.LookupPeer(pk2))

	// Invalid update must fail without touching live peers.
	require.Error(t, ep.UpdatePeers([]PeerOptions{{PublicKey: "bad"}}))
	require.NotNil(t, wgDevice.LookupPeer(pk2))

	// Update peer1 allowed IP, remove peer2, add peer3.
	require.NoError(t, ep.UpdatePeers([]PeerOptions{
		{PublicKey: peer1B64, AllowedIPs: []netip.Prefix{netip.MustParsePrefix("10.8.0.22/32")}},
		{PublicKey: peer3B64, AllowedIPs: []netip.Prefix{netip.MustParsePrefix("10.8.0.4/32")}},
	}))

	// Peer1 object must be preserved (no replace_peers wipe).
	require.Same(t, origPeer1, wgDevice.LookupPeer(pk1))
	require.Nil(t, wgDevice.LookupPeer(pk2))
	require.NotNil(t, wgDevice.LookupPeer(pk3))

	state, err := wgDevice.IpcGet()
	require.NoError(t, err)
	require.Contains(t, state, "public_key="+peer1Hex)
	require.Contains(t, state, "allowed_ip=10.8.0.22/32")
	require.NotContains(t, state, "allowed_ip=10.8.0.2/32")
	require.NotContains(t, state, "public_key="+peer2Hex)
	require.Contains(t, state, "public_key="+peer3Hex)
	require.Contains(t, state, "allowed_ip=10.8.0.4/32")
}
