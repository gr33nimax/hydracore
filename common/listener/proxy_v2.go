package listener

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
)

const (
	proxyV2HeaderLen    = 16
	proxyV2MaxAddrLen   = 512
	proxyV2ReadTimeout  = 2 * time.Second
	proxyV2VersionMask  = 0xF0
	proxyV2Version2     = 0x20
	proxyV2CommandMask  = 0x0F
	proxyV2CommandLocal = 0x00
	proxyV2CommandProxy = 0x01
	proxyV2Unspec       = 0x00
	proxyV2INETStream   = 0x11
	proxyV2INET6Stream  = 0x21
	proxyV2IPv4AddrLen  = 12
	proxyV2IPv6AddrLen  = 36
)

var proxyV2Signature = [12]byte{
	0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A,
}

type trustedProxiesContextKey struct{}

// WithTrustedProxies stores trusted HTTP reverse-proxy CIDRs in ctx.
func WithTrustedProxies(ctx context.Context, prefixes []netip.Prefix) context.Context {
	if len(prefixes) == 0 {
		return ctx
	}
	return context.WithValue(ctx, trustedProxiesContextKey{}, slices.Clone(prefixes))
}

// TrustedProxiesFromContext retrieves trusted HTTP reverse-proxy CIDRs from ctx.
func TrustedProxiesFromContext(ctx context.Context) []netip.Prefix {
	prefixes, _ := ctx.Value(trustedProxiesContextKey{}).([]netip.Prefix)
	return prefixes
}

func addrMatchesPrefixes(addr netip.Addr, prefixes []netip.Prefix) bool {
	if !addr.IsValid() || len(prefixes) == 0 {
		return false
	}
	unmapped := addr.Unmap()
	for _, prefix := range prefixes {
		if prefix.Contains(unmapped) || prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func peerIPFromAddr(addr net.Addr) netip.Addr {
	if addr == nil {
		return netip.Addr{}
	}
	switch typed := addr.(type) {
	case *net.TCPAddr:
		if typed == nil {
			return netip.Addr{}
		}
		ip, ok := netip.AddrFromSlice(typed.IP)
		if !ok {
			return netip.Addr{}
		}
		return ip.Unmap()
	case *net.UDPAddr:
		if typed == nil {
			return netip.Addr{}
		}
		ip, ok := netip.AddrFromSlice(typed.IP)
		if !ok {
			return netip.Addr{}
		}
		return ip.Unmap()
	default:
		parsed := M.ParseSocksaddr(addr.String())
		if parsed.IsIP() {
			return parsed.Addr.Unmap()
		}
		return netip.Addr{}
	}
}

func parseProxyV2Header(conn net.Conn) (net.Addr, error) {
	var header [proxyV2HeaderLen]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, E.Cause(err, "read PROXY protocol v2 header")
	}
	if !bytes.Equal(header[:12], proxyV2Signature[:]) {
		return nil, E.New("invalid PROXY protocol v2 signature")
	}
	verCmd := header[12]
	if verCmd&proxyV2VersionMask != proxyV2Version2 {
		return nil, E.New("unsupported PROXY protocol version")
	}
	cmd := verCmd & proxyV2CommandMask
	if cmd != proxyV2CommandLocal && cmd != proxyV2CommandProxy {
		return nil, E.New("unsupported PROXY protocol v2 command: ", cmd)
	}
	famProto := header[13]
	addrLen := int(binary.BigEndian.Uint16(header[14:16]))
	if addrLen > proxyV2MaxAddrLen {
		return nil, E.New("PROXY protocol v2 address length exceeds limit: ", addrLen)
	}
	var payload []byte
	if addrLen > 0 {
		payload = make([]byte, addrLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return nil, E.Cause(err, "read PROXY protocol v2 addresses")
		}
	}
	if cmd == proxyV2CommandLocal {
		return conn.RemoteAddr(), nil
	}
	switch famProto {
	case proxyV2Unspec:
		return conn.RemoteAddr(), nil
	case proxyV2INETStream:
		if addrLen < proxyV2IPv4AddrLen {
			return nil, E.New("PROXY protocol v2 IPv4 address truncated: ", addrLen)
		}
		ip := net.IPv4(payload[0], payload[1], payload[2], payload[3])
		port := int(binary.BigEndian.Uint16(payload[8:10]))
		return &net.TCPAddr{IP: ip, Port: port}, nil
	case proxyV2INET6Stream:
		if addrLen < proxyV2IPv6AddrLen {
			return nil, E.New("PROXY protocol v2 IPv6 address truncated: ", addrLen)
		}
		ip := make(net.IP, net.IPv6len)
		copy(ip, payload[0:16])
		port := int(binary.BigEndian.Uint16(payload[32:34]))
		return &net.TCPAddr{IP: ip, Port: port}, nil
	default:
		return nil, E.New("unsupported PROXY protocol v2 address family/protocol: ", famProto)
	}
}

type proxyV2Conn struct {
	net.Conn
	once       sync.Once
	remoteAddr net.Addr
	parseErr   error
}

func (c *proxyV2Conn) ensureParsed() error {
	c.once.Do(func() {
		_ = c.Conn.SetReadDeadline(time.Now().Add(proxyV2ReadTimeout))
		addr, err := parseProxyV2Header(c.Conn)
		_ = c.Conn.SetReadDeadline(time.Time{})
		if err != nil {
			c.parseErr = err
			return
		}
		c.remoteAddr = addr
	})
	return c.parseErr
}

func (c *proxyV2Conn) Read(p []byte) (int, error) {
	if err := c.ensureParsed(); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c *proxyV2Conn) RemoteAddr() net.Addr {
	if err := c.ensureParsed(); err == nil && c.remoteAddr != nil {
		return c.remoteAddr
	}
	return c.Conn.RemoteAddr()
}

// UnwrapProxyV2 eagerly parses the PROXY protocol v2 header if conn came from
// wrapProxyV2Listener. Non-wrapped connections return nil immediately.
func UnwrapProxyV2(conn net.Conn) error {
	wrapped, ok := conn.(*proxyV2Conn)
	if !ok {
		return nil
	}
	return wrapped.ensureParsed()
}

type proxyV2Listener struct {
	net.Listener
	trusted []netip.Prefix
}

func wrapProxyV2Listener(inner net.Listener, trusted []netip.Prefix) net.Listener {
	if len(trusted) == 0 {
		return inner
	}
	return &proxyV2Listener{
		Listener: inner,
		trusted:  slices.Clone(trusted),
	}
}

func (l *proxyV2Listener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if !addrMatchesPrefixes(peerIPFromAddr(conn.RemoteAddr()), l.trusted) {
		return conn, nil
	}
	return &proxyV2Conn{Conn: conn}, nil
}

// TrustedForwardedClientAddr returns the real client address from a direct peer
// and X-Forwarded-For header values. Forwarded values are honored ONLY when the
// direct peer matches trusted; hops are walked right-to-left to prevent
// client-side header spoofing.
func TrustedForwardedClientAddr(direct M.Socksaddr, xffValues []string, trusted []netip.Prefix) M.Socksaddr {
	direct = direct.Unwrap()
	if len(trusted) == 0 || !addrMatchesPrefixes(direct.Addr, trusted) {
		return direct
	}
	if len(xffValues) == 0 {
		return direct
	}
	var hops []string
	for _, value := range xffValues {
		for _, part := range strings.Split(value, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				hops = append(hops, trimmed)
			}
		}
	}
	for i := len(hops) - 1; i >= 0; i-- {
		addr, err := netip.ParseAddr(hops[i])
		if err != nil {
			return direct
		}
		addr = addr.Unmap()
		if !addrMatchesPrefixes(addr, trusted) {
			return M.SocksaddrFrom(addr, 0)
		}
	}
	return direct
}

// TrustedHTTPClientAddr returns the real client address for an HTTP request.
// X-Forwarded-For is honored ONLY when the direct TCP peer matches trusted;
// hops are walked right-to-left to prevent client-side header spoofing.
func TrustedHTTPClientAddr(request *http.Request, trusted []netip.Prefix) M.Socksaddr {
	return TrustedForwardedClientAddr(
		M.ParseSocksaddr(request.RemoteAddr).Unwrap(),
		request.Header.Values("X-Forwarded-For"),
		trusted,
	)
}
