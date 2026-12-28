package probe

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/quic-go"
	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/transport/masque"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/curve25519"
)

func TestExpandCandidatesPoolsAndValidation(t *testing.T) {
	// Default MASQUE v4 = 2 * 7 = 14 candidates.
	cands, err := ExpandCandidates(HC.WarpProbeRequest{})
	require.NoError(t, err)
	require.Len(t, cands, 14)

	// Default MASQUE v6 = 4 * 7 = 28 candidates.
	cands, err = ExpandCandidates(HC.WarpProbeRequest{Mode: ModeMasque, IPv6: true})
	require.NoError(t, err)
	require.Len(t, cands, 28)

	// Default MASQUE H2 & WireGuard respect MaxTargets cap.
	cands, err = ExpandCandidates(HC.WarpProbeRequest{Mode: ModeMasqueH2, MaxTargets: 12})
	require.NoError(t, err)
	require.Len(t, cands, 12)

	cands, err = ExpandCandidates(HC.WarpProbeRequest{Mode: ModeWireGuard, MaxTargets: 10})
	require.NoError(t, err)
	require.Len(t, cands, 10)

	// Explicit endpoints deduplicated.
	cands, err = ExpandCandidates(HC.WarpProbeRequest{
		Endpoints: []string{"162.159.198.1:443", "162.159.198.1:443", "162.159.198.2:8443"},
	})
	require.NoError(t, err)
	require.Len(t, cands, 2)

	// Explicit targets + ports.
	cands, err = ExpandCandidates(HC.WarpProbeRequest{
		Targets: []string{"162.159.198.1", "162.159.198.2"},
		Ports:   []uint16{443, 8443},
	})
	require.NoError(t, err)
	require.Len(t, cands, 4)

	// Invalid inputs rejected.
	_, err = ExpandCandidates(HC.WarpProbeRequest{Targets: []string{"162.159.0.0/16"}})
	require.Error(t, err)
	_, err = ExpandCandidates(HC.WarpProbeRequest{Targets: []string{"162.159.198.1", "2606:4700:103::1"}})
	require.Error(t, err)
	_, err = ExpandCandidates(HC.WarpProbeRequest{Mode: "invalid"})
	require.Error(t, err)
	_, err = ExpandCandidates(HC.WarpProbeRequest{Endpoints: []string{"bad-endpoint"}})
	require.Error(t, err)
}

func TestICMPEchoBuildAndMatchV4V6(t *testing.T) {
	// IPv4
	src4 := netip.MustParseAddr("172.16.0.2")
	dst4 := netip.MustParseAddr("1.1.1.1")
	req4, err := buildICMPEchoRequest(src4, dst4, 0x1234, 7, []byte("ping"))
	require.NoError(t, err)
	require.Equal(t, uint16(0), internetChecksum(req4[:ipv4HeaderSize]))
	require.Equal(t, uint16(0), internetChecksum(req4[ipv4HeaderSize:]))

	reply4 := buildTestEchoReply(req4)
	require.True(t, matchICMPEchoReply(reply4, dst4, src4, 0x1234, 7))
	require.False(t, matchICMPEchoReply(reply4, dst4, src4, 0x1234, 8))
	require.False(t, matchICMPEchoReply(reply4, dst4, src4, 0x9999, 7))

	// IPv6
	src6 := netip.MustParseAddr("2606:4700:110::2")
	dst6 := netip.MustParseAddr("2606:4700:4700::1111")
	req6, err := buildICMPEchoRequest(src6, dst6, 0x5678, 3, []byte("ping6"))
	require.NoError(t, err)
	require.Equal(t, uint16(0), icmpv6Checksum(src6.As16(), dst6.As16(), req6[ipv6HeaderSize:]))

	reply6 := buildTestEchoReply(req6)
	require.True(t, matchICMPEchoReply(reply6, dst6, src6, 0x5678, 3))
	require.False(t, matchICMPEchoReply(reply6, dst6, src6, 0x5678, 4))
}

func buildTestEchoReply(req []byte) []byte {
	rep := append([]byte(nil), req...)
	if rep[0]>>4 == 4 {
		copy(rep[12:16], req[16:20])
		copy(rep[16:20], req[12:16])
		rep[ipv4HeaderSize] = 0 // Echo Reply
		rep[10], rep[11] = 0, 0
		binary.BigEndian.PutUint16(rep[10:12], internetChecksum(rep[:ipv4HeaderSize]))
		rep[ipv4HeaderSize+2], rep[ipv4HeaderSize+3] = 0, 0
		binary.BigEndian.PutUint16(rep[ipv4HeaderSize+2:ipv4HeaderSize+4], internetChecksum(rep[ipv4HeaderSize:]))
		return rep
	}
	copy(rep[8:24], req[24:40])
	copy(rep[24:40], req[8:24])
	rep[ipv6HeaderSize] = 129 // ICMPv6 Echo Reply
	rep[ipv6HeaderSize+2], rep[ipv6HeaderSize+3] = 0, 0
	var src, dst [16]byte
	copy(src[:], rep[8:24])
	copy(dst[:], rep[24:40])
	binary.BigEndian.PutUint16(rep[ipv6HeaderSize+2:ipv6HeaderSize+4], icmpv6Checksum(src, dst, rep[ipv6HeaderSize:]))
	return rep
}

type fakeIPConn struct {
	mu      sync.Mutex
	inCh    chan []byte
	closed  bool
	onWrite func(pkt []byte)
}

func newFakeIPConn(onWrite func(c *fakeIPConn, pkt []byte)) *fakeIPConn {
	fc := &fakeIPConn{inCh: make(chan []byte, 16)}
	fc.onWrite = func(pkt []byte) {
		onWrite(fc, pkt)
	}
	return fc
}

func (f *fakeIPConn) deliver(pkt []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	select {
	case f.inCh <- pkt:
	default:
	}
}

func (f *fakeIPConn) ReadPacket() ([]byte, error) {
	pkt, ok := <-f.inCh
	if !ok {
		return nil, net.ErrClosed
	}
	return pkt, nil
}

func (f *fakeIPConn) WritePacket(b []byte) ([]byte, error) {
	f.mu.Lock()
	closed := f.closed
	f.mu.Unlock()
	if closed {
		return nil, net.ErrClosed
	}
	cp := append([]byte(nil), b...)
	f.onWrite(cp)
	return nil, nil
}

func (f *fakeIPConn) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.closed {
		f.closed = true
		close(f.inCh)
	}
	return nil
}

func TestProberMASQUEAndBlackholeRejection(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	peer, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert, err := masque.GenerateCert(priv, &priv.PublicKey)
	require.NoError(t, err)

	acct := &masqueAccount{
		privateKey:    priv,
		peerPublicKey: &peer.PublicKey,
		cert:          cert,
		ipv4:          netip.MustParseAddr("172.16.0.2"),
	}

	p := NewProber(nil, nil)
	p.ensureMasqueAccount = func(context.Context, string) (*masqueAccount, error) {
		return acct, nil
	}
	p.connectMASQUE = func(_ context.Context, _ N.Dialer, _ aTLS.Config, _ *quic.Config, _ string, endpoint net.Addr, _ bool) (io.Closer, masque.IpConn, *http.Response, error) {
		addr := endpoint.String()
		rsp := &http.Response{StatusCode: http.StatusOK}
		switch addr {
		case "162.159.198.1:443": // fast, 0% loss
			return nil, newFakeIPConn(func(fc *fakeIPConn, pkt []byte) {
				go func() {
					time.Sleep(5 * time.Millisecond)
					fc.deliver(buildTestEchoReply(pkt))
				}()
			}), rsp, nil
		case "162.159.198.2:443": // lossy (drops seq 2), slower
			var count atomic.Int32
			return nil, newFakeIPConn(func(fc *fakeIPConn, pkt []byte) {
				if count.Add(1) == 2 {
					return
				}
				go func() {
					time.Sleep(25 * time.Millisecond)
					fc.deliver(buildTestEchoReply(pkt))
				}()
			}), rsp, nil
		case "162.159.198.1:8443": // blackhole: handshake OK, drops all packets
			return nil, newFakeIPConn(func(*fakeIPConn, []byte) {}), rsp, nil
		default: // dial failure
			return nil, nil, nil, errors.New("dial failed")
		}
	}

	resp, err := p.Probe(context.Background(), HC.WarpProbeRequest{
		Mode: ModeMasque,
		Endpoints: []string{
			"162.159.198.2:443",
			"162.159.198.1:8443",
			"162.159.198.2:8443",
			"162.159.198.1:443",
		},
		Attempts:    1,
		Pings:       3,
		TimeoutMs:   500,
		Concurrency: 4,
	})
	require.NoError(t, err)
	require.Equal(t, 4, resp.Probed)
	require.Equal(t, 2, resp.Working)
	require.Equal(t, "162.159.198.1:443", resp.Results[0].Endpoint)
	require.Equal(t, 0, resp.Results[0].LossPercent)
	require.Equal(t, "162.159.198.2:443", resp.Results[1].Endpoint)
	require.Equal(t, 33, resp.Results[1].LossPercent)
}

func startMockWGResponder(t *testing.T, serverPriv [32]byte, silent bool) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })

	go func() {
		var buf [256]byte
		for {
			n, addr, readErr := pc.ReadFrom(buf[:])
			if readErr != nil {
				return
			}
			if silent || n != wgInitiationSize || buf[0] != wgMsgTypeInitiation {
				continue
			}
			resp, ok := buildMockWGResponse(serverPriv, buf[:n])
			if !ok {
				continue
			}
			_, _ = pc.WriteTo(resp[:], addr)
		}
	}()
	return pc.LocalAddr().String()
}

func buildMockWGResponse(serverPriv [32]byte, initMsg []byte) ([wgResponseSize]byte, bool) {
	var out [wgResponseSize]byte
	pubSlice, err := curve25519.X25519(serverPriv[:], curve25519.Basepoint)
	if err != nil {
		return out, false
	}
	var serverPub [32]byte
	copy(serverPub[:], pubSlice)

	senderIdx := binary.LittleEndian.Uint32(initMsg[4:8])
	epubI := initMsg[8:40]
	encStatic := initMsg[40:88]
	encTS := initMsg[88:116]

	c := wgInitialChainingKey
	h := wgHash(wgInitialHash[:], serverPub[:])
	c = wgKDF1(c, epubI)
	h = wgHash(h[:], epubI)

	es, err := curve25519.X25519(serverPriv[:], epubI)
	if err != nil {
		return out, false
	}
	var k [32]byte
	c, k = wgKDF2(c, es)
	aead, err := chacha20poly1305.New(k[:])
	if err != nil {
		return out, false
	}
	var nonce [chacha20poly1305.NonceSize]byte
	spubI, err := aead.Open(nil, nonce[:], encStatic, h[:])
	if err != nil {
		return out, false
	}
	h = wgHash(h[:], encStatic)

	ss, err := curve25519.X25519(serverPriv[:], spubI)
	if err != nil {
		return out, false
	}
	c, k = wgKDF2(c, ss)
	aead, err = chacha20poly1305.New(k[:])
	if err != nil {
		return out, false
	}
	if _, err := aead.Open(nil, nonce[:], encTS, h[:]); err != nil {
		return out, false
	}
	h = wgHash(h[:], encTS)

	eprivR, epubR, err := generateWGKeyPair()
	if err != nil {
		return out, false
	}
	c = wgKDF1(c, epubR[:])
	h = wgHash(h[:], epubR[:])

	ee, err := curve25519.X25519(eprivR[:], epubI)
	if err != nil {
		return out, false
	}
	c = wgKDF1(c, ee)

	se, err := curve25519.X25519(eprivR[:], spubI)
	if err != nil {
		return out, false
	}
	c = wgKDF1(c, se)

	var psk, tau [32]byte
	c, tau, k = wgKDF3(c, psk[:])
	h = wgHash(h[:], tau[:])

	aead, err = chacha20poly1305.New(k[:])
	if err != nil {
		return out, false
	}
	encNothing := aead.Seal(nil, nonce[:], nil, h[:])

	out[0] = wgMsgTypeResponse
	binary.LittleEndian.PutUint32(out[4:8], 42)
	binary.LittleEndian.PutUint32(out[8:12], senderIdx)
	copy(out[12:44], epubR[:])
	copy(out[44:60], encNothing)
	_ = c
	return out, true
}

func TestProberWireGuardNoiseHandshake(t *testing.T) {
	clientPriv, _, err := generateWGKeyPair()
	require.NoError(t, err)
	serverPriv, serverPub, err := generateWGKeyPair()
	require.NoError(t, err)
	wrongPriv, _, err := generateWGKeyPair()
	require.NoError(t, err)

	goodAddr := startMockWGResponder(t, serverPriv, false)
	wrongKeyAddr := startMockWGResponder(t, wrongPriv, false)
	silentAddr := startMockWGResponder(t, serverPriv, true)

	p := NewProber(nil, nil)
	p.ensureWGAccount = func(context.Context) (*wgAccount, error) {
		return &wgAccount{staticPriv: clientPriv, peerStaticPub: serverPub}, nil
	}

	resp, err := p.Probe(context.Background(), HC.WarpProbeRequest{
		Mode:        ModeWireGuard,
		Endpoints:   []string{goodAddr, wrongKeyAddr, silentAddr},
		Attempts:    1,
		TimeoutMs:   500,
		Concurrency: 3,
	})
	require.NoError(t, err)
	require.Equal(t, 3, resp.Probed)
	require.Equal(t, 1, resp.Working)
	require.Equal(t, goodAddr, resp.Results[0].Endpoint)
	require.Equal(t, 0, resp.Results[0].LossPercent)
}
