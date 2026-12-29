//go:build with_gvisor

package csqtt

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
)

type capturePacketRecord struct {
	metadata adapter.InboundContext
	payload  []byte
}

type stubCSQTTRouter struct {
	mu      sync.Mutex
	packets chan capturePacketRecord
}

func newStubCSQTTRouter() *stubCSQTTRouter {
	return &stubCSQTTRouter{
		packets: make(chan capturePacketRecord, 16),
	}
}

func (r *stubCSQTTRouter) Start(adapter.StartStage, *adapter.Scope) error { return nil }
func (r *stubCSQTTRouter) RouteConnection(context.Context, net.Conn, adapter.InboundContext) error {
	return nil
}
func (r *stubCSQTTRouter) RoutePacketConnection(context.Context, N.PacketConn, adapter.InboundContext) error {
	return nil
}
func (r *stubCSQTTRouter) PreMatch(adapter.InboundContext, []byte) adapter.PreMatchResult {
	return adapter.PreMatchResult{}
}
func (r *stubCSQTTRouter) HijackDNSPacket(context.Context, []byte, N.PacketWriter, adapter.InboundContext) {
}
func (r *stubCSQTTRouter) RouteConnectionEx(_ context.Context, conn net.Conn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
	_ = conn.Close()
	if onClose != nil {
		onClose(nil)
	}
}
func (r *stubCSQTTRouter) RoutePacketConnectionEx(_ context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	go func() {
		defer func() {
			_ = conn.Close()
			if onClose != nil {
				onClose(nil)
			}
		}()
		for {
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			pkt := buf.NewPacket()
			addr, err := conn.ReadPacket(pkt)
			if err != nil {
				pkt.Release()
				return
			}
			payload := append([]byte(nil), pkt.Bytes()...)
			pkt.Release()
			r.packets <- capturePacketRecord{metadata: metadata, payload: payload}
			// Echo payload back over gVisor tunnel stack.
			reply := buf.NewPacket()
			_, _ = reply.Write([]byte("ECHO:"))
			_, _ = reply.Write(payload)
			if err := conn.WritePacket(reply, addr); err != nil {
				reply.Release()
				return
			}
		}
	}()
}
func (r *stubCSQTTRouter) RuleSet(string) (adapter.RuleSet, bool)     { return nil, false }
func (r *stubCSQTTRouter) Rules() []adapter.Rule                      { return nil }
func (r *stubCSQTTRouter) NeedFindProcess() bool                      { return false }
func (r *stubCSQTTRouter) NeedFindNeighbor() bool                     { return false }
func (r *stubCSQTTRouter) NeighborResolver() adapter.NeighborResolver { return nil }
func (r *stubCSQTTRouter) AppendTracker(adapter.ConnectionTracker)    {}
func (r *stubCSQTTRouter) ResetNetwork()                              {}

func ipChecksum(b []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(b); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i : i+2]))
	}
	if len(b)%2 == 1 {
		sum += uint32(b[len(b)-1]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}

func buildIPv4UDPPacket(srcIP, dstIP [4]byte, srcPort, dstPort uint16, payload []byte) []byte {
	udpLen := 8 + len(payload)
	totalLen := 20 + udpLen
	pkt := make([]byte, totalLen)
	pkt[0] = 0x45
	binary.BigEndian.PutUint16(pkt[2:4], uint16(totalLen))
	pkt[8] = 64 // TTL
	pkt[9] = 17 // UDP
	copy(pkt[12:16], srcIP[:])
	copy(pkt[16:20], dstIP[:])
	binary.BigEndian.PutUint16(pkt[10:12], ipChecksum(pkt[:20]))

	binary.BigEndian.PutUint16(pkt[20:22], srcPort)
	binary.BigEndian.PutUint16(pkt[22:24], dstPort)
	binary.BigEndian.PutUint16(pkt[24:26], uint16(udpLen))
	copy(pkt[28:], payload)

	// UDP pseudo-header checksum.
	var pseudo []byte
	pseudo = append(pseudo, srcIP[:]...)
	pseudo = append(pseudo, dstIP[:]...)
	pseudo = append(pseudo, 0, 17)
	pseudo = binary.BigEndian.AppendUint16(pseudo, uint16(udpLen))
	pseudo = append(pseudo, pkt[20:]...)
	cs := ipChecksum(pseudo)
	if cs == 0 {
		cs = 0xffff
	}
	binary.BigEndian.PutUint16(pkt[26:28], cs)
	return pkt
}

func startTestInbound(t *testing.T, users []option.CSQTTUser) (*Inbound, *stubCSQTTRouter, netip.AddrPort) {
	t.Helper()
	ctx := service.ContextWithDefaultRegistry(context.Background())
	router := newStubCSQTTRouter()
	logger := log.NewNOPFactory().NewLogger("csqtt-test")
	listenAddr := badoption.Addr(netip.AddrFrom4([4]byte{127, 0, 0, 1}))
	raw, err := NewInbound(ctx, router, logger, "csqtt-in", option.CSQTTInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:     &listenAddr,
			ListenPort: 0,
		},
		Users: users,
	})
	require.NoError(t, err)
	ib := raw.(*Inbound)
	scope := adapter.NewScope(ctx, logger)
	require.NoError(t, ib.Start(adapter.StartStateStart, scope))
	t.Cleanup(func() {
		_ = scope.Close()
	})
	addrPort := ib.LocalAddr().(*net.UDPAddr).AddrPort()
	return ib, router, addrPort
}

type testUDPClient struct {
	t         *testing.T
	conn      *net.UDPConn
	server    netip.AddrPort
	inCipher  *srtpCipher
	outCipher *srtpCipher
	out       *outState
	reasm     *shardedReassembler
}

func newTestUDPClient(t *testing.T, server netip.AddrPort) *testUDPClient {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return &testUDPClient{
		t:      t,
		conn:   conn,
		server: server,
		out:    newOutState(),
		reasm:  newShardedReassembler(),
	}
}

func (c *testUDPClient) sendRaw(data []byte) {
	c.t.Helper()
	_, err := c.conn.WriteToUDPAddrPort(data, c.server)
	require.NoError(c.t, err)
}

func (c *testUDPClient) recvRaw(timeout time.Duration) []byte {
	c.t.Helper()
	require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(timeout)))
	buf := make([]byte, 2048)
	n, _, err := c.conn.ReadFromUDPAddrPort(buf)
	require.NoError(c.t, err)
	return buf[:n]
}

func (c *testUDPClient) sendSRTP(plain []byte) {
	c.t.Helper()
	var wire [2048]byte
	n, err := c.outCipher.wrapInto(wire[:], plain, c.out, time.Now())
	require.NoError(c.t, err)
	c.sendRaw(wire[:n])
}

func (c *testUDPClient) recvSRTP(timeout time.Duration) []byte {
	c.t.Helper()
	raw := c.recvRaw(timeout)
	plain, _, _, err := c.inCipher.unwrapInPlace(raw)
	require.NoError(c.t, err)
	return append([]byte(nil), plain...)
}

func (c *testUDPClient) recvIPPacket(timeout time.Duration) []byte {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rem := time.Until(deadline)
		require.Greater(c.t, rem, time.Duration(0), "timed out waiting for IP packet")
		plain := c.recvSRTP(rem)
		if len(plain) > 0 && plain[0] == csqttFragMagic {
			var assembled []byte
			if c.reasm.processFragment(1, plain, time.Now(), func(p []byte) {
				assembled = append([]byte(nil), p...)
			}) {
				return assembled
			}
			continue
		}
		return plain
	}
}

func (c *testUDPClient) doDTLSHandshake(channelData bool, appData []byte) {
	c.t.Helper()
	dc := newTestDTLSClient(dtlsGroupX25519)
	wrap := func(b []byte) []byte {
		if !channelData {
			return b
		}
		padded := (len(b) + 3) &^ 3
		out := make([]byte, 4+padded)
		out[0], out[1] = 0x40, 0x01
		binary.BigEndian.PutUint16(out[2:4], uint16(len(b)))
		copy(out[4:], b)
		return out
	}
	unwrap := func(b []byte) []byte {
		if !channelData {
			return b
		}
		require.GreaterOrEqual(c.t, len(b), 4)
		require.Equal(c.t, []byte{0x40, 0x01}, b[:2])
		l := int(binary.BigEndian.Uint16(b[2:4]))
		return b[4 : 4+l]
	}

	c.sendRaw(wrap(dc.start()))
	sf := unwrap(c.recvRaw(2 * time.Second))
	cf, err := dc.handleServerFlight(sf, appData, false)
	require.NoError(c.t, err)
	c.sendRaw(wrap(cf))
	sFin := unwrap(c.recvRaw(2 * time.Second))
	require.NoError(c.t, dc.handleServerFinished(sFin))

	var err2 error
	c.outCipher, err2 = newSRTPCipher(dc.srtpKeys.clientCipherKey)
	require.NoError(c.t, err2)
	c.inCipher, err2 = newSRTPCipher(dc.srtpKeys.serverCipherKey)
	require.NoError(c.t, err2)
}

func TestCSQTTEndToEnd(t *testing.T) {
	ib, router, addr := startTestInbound(t, []option.CSQTTUser{
		{Name: "alice", Password: "alice-password"},
	})

	// 1. DTLS 1.2 + ChannelData + GETCONF over SRTP + control messages + L3 data plane.
	c1 := newTestUDPClient(t, addr)
	c1.doDTLSHandshake(true, nil)

	// Path probe (stateless).
	nonce := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	probe := append(append([]byte(pathProbePrefix), nonce...), 0, 0, 0, 0)
	c1.sendSRTP(probe)
	echo := c1.recvSRTP(2 * time.Second)
	require.Equal(t, append([]byte(pathEchoPrefix), nonce...), echo)

	// Wrong password denied.
	c1.sendSRTP([]byte("GETCONF:46000|bad-pw|1|s1|1|3"))
	require.Equal(t, "DENIED:wrong_password", string(c1.recvSRTP(2*time.Second)))

	// Invalid worker denied.
	c1.sendSRTP([]byte("GETCONF:46000|alice-password|1|s1|0|3"))
	require.Equal(t, "DENIED:invalid_worker", string(c1.recvSRTP(2*time.Second)))

	// Valid GETCONF.
	c1.sendSRTP([]byte("GETCONF:46000|alice-password|1|salt-a|1|3"))
	require.Equal(t, "TUNCONF:10.66.67.2:1.1.1.1:46000:stream-v1:workers=3", string(c1.recvSRTP(2*time.Second)))

	// GETWORKERS & READY.
	c1.sendSRTP([]byte("GETWORKERS:alice-password|4"))
	require.Equal(t, "TUNWORKERS:4:64", string(c1.recvSRTP(2*time.Second)))
	c1.sendSRTP([]byte("READY"))
	require.Equal(t, "READY_OK", string(c1.recvSRTP(2*time.Second)))

	// Small IPv4 UDP packet through in-memory gVisor stack -> Router -> echoed back.
	smallPayload := []byte("hello-csqtt-gvisor")
	pkt := buildIPv4UDPPacket([4]byte{10, 66, 67, 2}, [4]byte{198, 51, 100, 10}, 55555, 5353, smallPayload)
	c1.sendSRTP(pkt)

	select {
	case rec := <-router.packets:
		require.Equal(t, "csqtt-in", rec.metadata.Inbound)
		require.Equal(t, "csqtt", rec.metadata.InboundType)
		require.Equal(t, "alice", rec.metadata.User)
		require.Equal(t, M.ParseSocksaddrHostPort("198.51.100.10", 5353), rec.metadata.Destination)
		require.Equal(t, smallPayload, rec.payload)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for routed UDP packet")
	}
	downSmall := c1.recvIPPacket(3 * time.Second)
	require.GreaterOrEqual(t, len(downSmall), 28)
	require.Equal(t, append([]byte("ECHO:"), smallPayload...), downSmall[28:])

	// Fragmented large IPv4 UDP packet (>1272B) uplink & downlink.
	largePayload := make([]byte, 1400)
	for i := range largePayload {
		largePayload[i] = byte(i)
	}
	largePkt := buildIPv4UDPPacket([4]byte{10, 66, 67, 2}, [4]byte{198, 51, 100, 10}, 55556, 5354, largePayload)
	require.Greater(t, len(largePkt), maxFragPayload)
	fragmentPacket(77, largePkt, func(frag []byte) {
		c1.sendSRTP(frag)
	})
	select {
	case rec := <-router.packets:
		require.Equal(t, "alice", rec.metadata.User)
		require.Equal(t, largePayload, rec.payload)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for fragmented UDP packet")
	}
	downLarge := c1.recvIPPacket(3 * time.Second)
	require.GreaterOrEqual(t, len(downLarge), 28)
	require.Equal(t, append([]byte("ECHO:"), largePayload...), downLarge[28:])

	// Anti-spoofing: packet with spoofed IPv4 source must be dropped.
	spoof := buildIPv4UDPPacket([4]byte{10, 66, 67, 99}, [4]byte{198, 51, 100, 10}, 55557, 5355, []byte("spoof"))
	c1.sendSRTP(spoof)
	select {
	case rec := <-router.packets:
		t.Fatalf("spoofed packet leaked to router: %+v", rec.metadata)
	case <-time.After(150 * time.Millisecond):
	}

	// Wrong salt DISCONNECT denied.
	c1.sendSRTP([]byte("DISCONNECT:alice-password|wrong-salt"))
	require.Equal(t, "DENIED:not_owner", string(c1.recvSRTP(2*time.Second)))

	// 2. DTLS handshake with bundled GETCONF in ApplicationData.
	c2 := newTestUDPClient(t, addr)
	c2.doDTLSHandshake(false, []byte("GETCONF:46001|alice-password|2|salt-b|1|3"))
	require.Equal(t, "TUNCONF:10.66.67.2:1.1.1.1:46001:stream-v1:workers=3", string(c2.recvSRTP(2*time.Second)))
	// Epoch replacement retired c1.
	ib.mu.RLock()
	require.Len(t, ib.workersByIPv4[[4]byte{10, 66, 67, 2}], 1)
	ib.mu.RUnlock()

	// 3. Multi-worker registration (worker 2 on same epoch) + DISCONNECT tears down both.
	c3 := newTestUDPClient(t, addr)
	c3.doDTLSHandshake(false, []byte("GETCONF:46002|alice-password|2|salt-b|2|3"))
	require.Equal(t, "TUNCONF:10.66.67.2:1.1.1.1:46002:stream-v1:workers=3", string(c3.recvSRTP(2*time.Second)))
	ib.mu.RLock()
	require.Len(t, ib.workersByIPv4[[4]byte{10, 66, 67, 2}], 2)
	ib.mu.RUnlock()

	c2.sendSRTP([]byte("DISCONNECT:alice-password|salt-b"))
	require.Equal(t, "OK:disconnected", string(c2.recvSRTP(2*time.Second)))
	ib.mu.RLock()
	require.Empty(t, ib.workersByIPv4[[4]byte{10, 66, 67, 2}])
	ib.mu.RUnlock()

	// 4. Legacy WRAP-SRTP & deterministic DTLS-SRTP auth modes.
	wk, err := deriveWrapKey("alice-password")
	require.NoError(t, err)
	cWrap := newTestUDPClient(t, addr)
	cWrap.outCipher, err = newSRTPCipher(wk)
	require.NoError(t, err)
	cWrap.inCipher = cWrap.outCipher
	cWrap.sendSRTP([]byte("GETCONF:46003|alice-password|3|salt-c|1|3"))
	require.Equal(t, "TUNCONF:10.66.67.2:1.1.1.1:46003:stream-v1:workers=3", string(cWrap.recvSRTP(2*time.Second)))

	det := deriveDeterministicDTLSSRTPKeys(wk)
	cDet := newTestUDPClient(t, addr)
	cDet.outCipher, err = newSRTPCipher(det.clientCipherKey)
	require.NoError(t, err)
	cDet.inCipher, err = newSRTPCipher(det.serverCipherKey)
	require.NoError(t, err)
	cDet.sendSRTP([]byte("GETCONF:46004|alice-password|4|salt-d|1|3"))
	require.Equal(t, "TUNCONF:10.66.67.2:1.1.1.1:46004:stream-v1:workers=3", string(cDet.recvSRTP(2*time.Second)))

	// 5. Hot UpdateUsers: add bob, remove alice, reject invalid updates atomically.
	err = ib.UpdateUsers([]option.CSQTTUser{
		{Name: "bob", Password: "bob-password"},
	})
	require.NoError(t, err)
	ib.mu.RLock()
	require.Empty(t, ib.sessionsByPeer)
	ib.mu.RUnlock()

	// Invalid update (duplicate password) leaves bob active.
	err = ib.UpdateUsers([]option.CSQTTUser{
		{Name: "b1", Password: "dup"},
		{Name: "b2", Password: "dup"},
	})
	require.Error(t, err)

	// Invalid update (out-of-subnet static IP) leaves bob active.
	err = ib.UpdateUsers([]option.CSQTTUser{
		{Name: "bob", Password: "bob-password", IP: "192.168.1.5"},
	})
	require.Error(t, err)

	cBob := newTestUDPClient(t, addr)
	cBob.doDTLSHandshake(false, []byte("GETCONF:46005|bob-password|1|salt-bob|1|3"))
	require.Equal(t, "TUNCONF:10.66.67.2:1.1.1.1:46005:stream-v1:workers=3", string(cBob.recvSRTP(2*time.Second)))
}

func TestCSQTTZeroUserStartup(t *testing.T) {
	ib, _, addr := startTestInbound(t, nil)
	require.NotNil(t, ib)
	require.NotEqual(t, uint16(0), addr.Port())
}

func TestCSQTTDTLSFlight2RetransmitAndRehandshake(t *testing.T) {
	_, _, addr := startTestInbound(t, []option.CSQTTUser{
		{Name: "alice", Password: "alice-password"},
	})
	client := newTestUDPClient(t, addr)

	// 1. Complete first DTLS 1.2 handshake.
	dc1 := newTestDTLSClient(dtlsGroupX25519)
	client.sendRaw(dc1.start())
	sf1 := client.recvRaw(2 * time.Second)
	cf1, err := dc1.handleServerFlight(sf1, nil, false)
	require.NoError(t, err)
	client.sendRaw(cf1)
	sFin1 := client.recvRaw(2 * time.Second)
	require.NoError(t, dc1.handleServerFinished(sFin1))

	// 2. Retransmit client Flight 2 (ClientKeyExchange+CCS+Finished) -> exact cached server Flight 2.
	client.sendRaw(cf1)
	sFin1Retry := client.recvRaw(2 * time.Second)
	require.Equal(t, sFin1, sFin1Retry)

	// 3. Same UDP socket starts a fresh ClientHello -> brand new handshake and keys.
	dc2 := newTestDTLSClient(dtlsGroupX25519)
	client.sendRaw(dc2.start())
	sf2 := client.recvRaw(2 * time.Second)
	cf2, err := dc2.handleServerFlight(sf2, nil, false)
	require.NoError(t, err)
	client.sendRaw(cf2)
	sFin2 := client.recvRaw(2 * time.Second)
	require.NoError(t, dc2.handleServerFinished(sFin2))
	require.NotEqual(t, dc1.srtpKeys.clientCipherKey, dc2.srtpKeys.clientCipherKey)

	client.outCipher, err = newSRTPCipher(dc2.srtpKeys.clientCipherKey)
	require.NoError(t, err)
	client.inCipher, err = newSRTPCipher(dc2.srtpKeys.serverCipherKey)
	require.NoError(t, err)
	client.sendSRTP([]byte("GETCONF:46010|alice-password|1|salt-rehs|1|3"))
	require.Equal(t, "TUNCONF:10.66.67.2:1.1.1.1:46010:stream-v1:workers=3", string(client.recvSRTP(2*time.Second)))
}
