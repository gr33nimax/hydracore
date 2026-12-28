package listener

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/netip"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

func buildProxyV2Packet(verCmd, famProto byte, addrPayload []byte) []byte {
	var buf bytes.Buffer
	buf.Write(proxyV2Signature[:])
	buf.WriteByte(verCmd)
	buf.WriteByte(famProto)
	var lenBytes [2]byte
	binary.BigEndian.PutUint16(lenBytes[:], uint16(len(addrPayload)))
	buf.Write(lenBytes[:])
	buf.Write(addrPayload)
	return buf.Bytes()
}

func acceptWithPacket(t *testing.T, trusted []netip.Prefix, packet []byte) (net.Conn, net.Conn) {
	t.Helper()
	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawListener.Close() })

	ln := wrapProxyV2Listener(rawListener, trusted)
	accepted := make(chan net.Conn, 1)
	errCh := make(chan error, 1)
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			errCh <- acceptErr
			return
		}
		accepted <- conn
	}()

	client, err := net.Dial("tcp", rawListener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	if len(packet) > 0 {
		_, err = client.Write(packet)
		require.NoError(t, err)
	}

	select {
	case server := <-accepted:
		t.Cleanup(func() { _ = server.Close() })
		return server, client
	case acceptErr := <-errCh:
		t.Fatalf("accept failed: %v", acceptErr)
		return nil, nil
	}
}

func TestProxyV2IPv4AndPayloadIntact(t *testing.T) {
	addr := make([]byte, 12)
	copy(addr[0:4], net.IPv4(203, 0, 113, 42).To4())
	copy(addr[4:8], net.IPv4(127, 0, 0, 1).To4())
	binary.BigEndian.PutUint16(addr[8:10], 54321)
	binary.BigEndian.PutUint16(addr[10:12], 443)

	pkt := append(buildProxyV2Packet(0x21, 0x11, addr), []byte("HELLO")...)
	server, _ := acceptWithPacket(t, []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}, pkt)

	require.NoError(t, UnwrapProxyV2(server))
	require.Equal(t, "203.0.113.42:54321", server.RemoteAddr().String())

	payload := make([]byte, 5)
	_, err := io.ReadFull(server, payload)
	require.NoError(t, err)
	require.Equal(t, "HELLO", string(payload))
}

func TestProxyV2IPv6AndTLVs(t *testing.T) {
	srcIP := net.ParseIP("2001:db8::7").To16()
	dstIP := net.ParseIP("::1").To16()
	addr := make([]byte, 36+5)
	copy(addr[0:16], srcIP)
	copy(addr[16:32], dstIP)
	binary.BigEndian.PutUint16(addr[32:34], 40000)
	binary.BigEndian.PutUint16(addr[34:36], 443)
	copy(addr[36:], []byte{0x01, 0x00, 0x02, 'O', 'K'}) // trailing TLV

	pkt := append(buildProxyV2Packet(0x21, 0x21, addr), []byte("DATA")...)
	server, _ := acceptWithPacket(t, []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}, pkt)

	require.NoError(t, UnwrapProxyV2(server))
	require.Equal(t, "[2001:db8::7]:40000", server.RemoteAddr().String())

	payload := make([]byte, 4)
	_, err := io.ReadFull(server, payload)
	require.NoError(t, err)
	require.Equal(t, "DATA", string(payload))
}

func TestProxyV2LocalCommandKeepsPeerAddr(t *testing.T) {
	pkt := append(buildProxyV2Packet(0x20, 0x00, nil), []byte("PING")...)
	server, client := acceptWithPacket(t, []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}, pkt)

	require.NoError(t, UnwrapProxyV2(server))
	require.Equal(t, client.LocalAddr().String(), server.RemoteAddr().String())

	payload := make([]byte, 4)
	_, err := io.ReadFull(server, payload)
	require.NoError(t, err)
	require.Equal(t, "PING", string(payload))
}

func TestProxyV2UntrustedPeerIgnoresHeader(t *testing.T) {
	addr := make([]byte, 12)
	copy(addr[0:4], net.IPv4(198, 51, 100, 99).To4())
	binary.BigEndian.PutUint16(addr[8:10], 12345)
	pkt := buildProxyV2Packet(0x21, 0x11, addr)

	// Trusted list does not contain 127.0.0.1.
	server, client := acceptWithPacket(t, []netip.Prefix{netip.MustParsePrefix("192.0.2.1/32")}, pkt)

	require.NoError(t, UnwrapProxyV2(server))
	require.Equal(t, client.LocalAddr().String(), server.RemoteAddr().String())

	raw := make([]byte, len(pkt))
	_, err := io.ReadFull(server, raw)
	require.NoError(t, err)
	require.Equal(t, pkt, raw)
}

func TestProxyV2RejectsInvalidHeaders(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}

	t.Run("v1 text header", func(t *testing.T) {
		server, _ := acceptWithPacket(t, trusted, []byte("PROXY TCP4 1.2.3.4 5.6.7.8 1111 443\r\n"))
		require.Error(t, UnwrapProxyV2(server))
	})

	t.Run("bad signature", func(t *testing.T) {
		pkt := make([]byte, 16)
		copy(pkt, "NOT_PROXY_HEADER")
		server, _ := acceptWithPacket(t, trusted, pkt)
		require.Error(t, UnwrapProxyV2(server))
	})

	t.Run("oversized addrLen", func(t *testing.T) {
		var hdr [16]byte
		copy(hdr[:12], proxyV2Signature[:])
		hdr[12] = 0x21
		hdr[13] = 0x11
		binary.BigEndian.PutUint16(hdr[14:16], proxyV2MaxAddrLen+1)
		server, _ := acceptWithPacket(t, trusted, hdr[:])
		require.Error(t, UnwrapProxyV2(server))
	})

	t.Run("read timeout", func(t *testing.T) {
		rawListener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer rawListener.Close()

		serverSide, clientSide := net.Pipe()
		defer serverSide.Close()
		defer clientSide.Close()

		wrapped := &proxyV2Conn{Conn: serverSide}
		start := time.Now()
		err = UnwrapProxyV2(wrapped)
		require.Error(t, err)
		require.Less(t, time.Since(start), 3*time.Second)
	})
}

func TestTrustedHTTPClientAddr(t *testing.T) {
	trusted := []netip.Prefix{
		netip.MustParsePrefix("127.0.0.1/32"),
		netip.MustParsePrefix("10.0.0.0/8"),
	}

	t.Run("trusted multi-hop picks rightmost untrusted", func(t *testing.T) {
		req, _ := http.NewRequest("CONNECT", "example.com:443", nil)
		req.RemoteAddr = "127.0.0.1:54321"
		req.Header.Add("X-Forwarded-For", "1.1.1.1, 203.0.113.10")
		req.Header.Add("X-Forwarded-For", "10.0.0.5")
		got := TrustedHTTPClientAddr(req, trusted)
		require.Equal(t, "203.0.113.10", got.AddrString())
		require.Equal(t, uint16(0), got.Port)
	})

	t.Run("untrusted peer ignores XFF", func(t *testing.T) {
		req, _ := http.NewRequest("CONNECT", "example.com:443", nil)
		req.RemoteAddr = "198.51.100.7:12345"
		req.Header.Set("X-Forwarded-For", "203.0.113.99")
		got := TrustedHTTPClientAddr(req, trusted)
		require.Equal(t, "198.51.100.7", got.AddrString())
		require.Equal(t, uint16(12345), got.Port)
	})

	t.Run("invalid trailing hop fails back to direct peer", func(t *testing.T) {
		req, _ := http.NewRequest("CONNECT", "example.com:443", nil)
		req.RemoteAddr = "127.0.0.1:54321"
		req.Header.Set("X-Forwarded-For", "203.0.113.10, garbage")
		got := TrustedHTTPClientAddr(req, trusted)
		require.Equal(t, "127.0.0.1", got.AddrString())
	})
}

func TestTrustedForwardedClientAddr(t *testing.T) {
	trusted := []netip.Prefix{
		netip.MustParsePrefix("127.0.0.1/32"),
		netip.MustParsePrefix("::1/128"),
		netip.MustParsePrefix("10.0.0.0/8"),
	}

	t.Run("trusted ipv6 proxy resolves ipv6 client", func(t *testing.T) {
		direct := M.SocksaddrFrom(netip.MustParseAddr("::1"), 44321)
		got := TrustedForwardedClientAddr(direct, []string{"2001:db8::99, 10.0.0.2"}, trusted)
		require.Equal(t, "2001:db8::99", got.AddrString())
		require.Equal(t, uint16(0), got.Port)
	})

	t.Run("untrusted direct peer ignores forwarded list", func(t *testing.T) {
		direct := M.SocksaddrFrom(netip.MustParseAddr("198.51.100.20"), 51234)
		got := TrustedForwardedClientAddr(direct, []string{"203.0.113.55"}, trusted)
		require.Equal(t, "198.51.100.20", got.AddrString())
		require.Equal(t, uint16(51234), got.Port)
	})

	t.Run("all hops trusted returns direct peer", func(t *testing.T) {
		direct := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 1234)
		got := TrustedForwardedClientAddr(direct, []string{"10.0.0.1", "10.0.0.2"}, trusted)
		require.Equal(t, "127.0.0.1", got.AddrString())
		require.Equal(t, uint16(1234), got.Port)
	})
}
