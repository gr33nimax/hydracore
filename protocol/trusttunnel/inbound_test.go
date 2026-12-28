package trusttunnel

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	transportTT "github.com/sagernet/sing-box/transport/trusttunnel"
	"github.com/sagernet/sing/common/json/badoption"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

type stubRouter struct {
	adapter.Router
	mu       sync.Mutex
	captured []adapter.InboundContext
	closed   chan struct{}
}

func (r *stubRouter) RouteConnectionEx(_ context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.mu.Lock()
	r.captured = append(r.captured, metadata)
	closedCh := r.closed
	r.mu.Unlock()
	go func() {
		defer func() {
			_ = conn.Close()
			if onClose != nil {
				onClose(nil)
			}
			if closedCh != nil {
				select {
				case <-closedCh:
				default:
					close(closedCh)
				}
			}
		}()
		_, _ = io.Copy(conn, conn)
	}()
}

func (r *stubRouter) lastMetadata() (adapter.InboundContext, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.captured) == 0 {
		return adapter.InboundContext{}, false
	}
	return r.captured[len(r.captured)-1], true
}

func reserveTCPPort(t *testing.T) uint16 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := uint16(ln.Addr().(*net.TCPAddr).Port)
	require.NoError(t, ln.Close())
	return port
}

func basicAuthHeader(user, pass string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
}

func TestNewInboundTLSRequirements(t *testing.T) {
	logger := log.NewNOPFactory().NewLogger("tt-test")
	router := &stubRouter{}
	ctx := context.Background()

	_, err := NewInbound(ctx, router, logger, "tt-udp", option.TrustTunnelInboundOptions{
		Network: option.NetworkList(N.NetworkUDP),
	})
	require.ErrorIs(t, err, C.ErrTLSRequired)

	_, err = NewInbound(ctx, router, logger, "tt-both", option.TrustTunnelInboundOptions{
		Network: option.NetworkList(N.NetworkTCP + "\n" + N.NetworkUDP),
		InboundTLSOptionsContainer: option.InboundTLSOptionsContainer{
			TLS: &option.InboundTLSOptions{Enabled: false},
		},
	})
	require.ErrorIs(t, err, C.ErrTLSRequired)

	_, err = NewInbound(ctx, router, logger, "tt-default", option.TrustTunnelInboundOptions{
		Users: []option.TrustTunnelUser{{Name: "alice", Password: "secret"}},
	})
	require.ErrorIs(t, err, C.ErrTLSRequired)

	in, err := NewInbound(ctx, router, logger, "tt-tcp", option.TrustTunnelInboundOptions{
		Network: option.NetworkList(N.NetworkTCP),
		Users:   []option.TrustTunnelUser{{Name: "alice", Password: "secret"}},
	})
	require.NoError(t, err)
	require.NotNil(t, in)
}

func TestInboundPlaintextH2CAndHotUpdateUsers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.NewNOPFactory().NewLogger("tt-h2c")
	router := &stubRouter{closed: make(chan struct{})}

	listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
	port := reserveTCPPort(t)
	rawIn, err := NewInbound(ctx, router, logger, "tt-h2c", option.TrustTunnelInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:         &listenIP,
			ListenPort:     port,
			TrustedProxies: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("127.0.0.1/32")},
		},
		Network: option.NetworkList(N.NetworkTCP),
		Users:   []option.TrustTunnelUser{{Name: "alice", Password: "pass1"}},
	})
	require.NoError(t, err)

	in := rawIn.(*Inbound)
	scope := adapter.NewScope(ctx, logger)
	defer func() { _ = scope.Close() }()
	require.NoError(t, in.Start(adapter.StartStateStart, scope))

	addr := net.JoinHostPort("127.0.0.1", netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port).String()[len("127.0.0.1:"):])
	tr := &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, _ string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 5 * time.Second}

	// Health check with valid auth succeeds; wrong auth returns 407.
	doCheck := func(authVal string) int {
		req := &http.Request{
			Method: http.MethodConnect,
			URL:    &url.URL{Scheme: "http", Host: transportTT.HealthCheckMagicAddress},
			Host:   transportTT.HealthCheckMagicAddress,
			Header: http.Header{"Proxy-Authorization": {authVal}},
		}
		resp, err := client.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	require.Equal(t, http.StatusOK, doCheck(basicAuthHeader("alice", "pass1")))
	require.Equal(t, http.StatusProxyAuthRequired, doCheck(basicAuthHeader("alice", "wrong")))

	// CONNECT tunnel with X-Forwarded-For attributes real client IP and echoes bidirectionally.
	pr, pw := io.Pipe()
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Scheme: "http", Host: "example.com:80"},
		Host:   "example.com:80",
		Header: http.Header{
			"Proxy-Authorization": {basicAuthHeader("alice", "pass1")},
			"X-Forwarded-For":     {"198.51.100.7"},
		},
		Body: pr,
	}
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	msg := []byte("hello-h2c")
	_, err = pw.Write(msg)
	require.NoError(t, err)
	buf := make([]byte, len(msg))
	_, err = io.ReadFull(resp.Body, buf)
	require.NoError(t, err)
	require.Equal(t, msg, buf)

	meta, ok := router.lastMetadata()
	require.True(t, ok)
	require.Equal(t, "alice", meta.User)
	require.Equal(t, netip.MustParseAddr("198.51.100.7"), meta.Source.Addr)

	// Hot UpdateUsers removes alice and adds bob; active alice stream closes.
	in.UpdateUsers([]option.TrustTunnelUser{{Name: "bob", Password: "pass2"}})
	select {
	case <-router.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("expected active alice connection to close after UpdateUsers")
	}
	_ = pw.Close()
	_ = resp.Body.Close()

	require.Equal(t, http.StatusProxyAuthRequired, doCheck(basicAuthHeader("alice", "pass1")))
	require.Equal(t, http.StatusOK, doCheck(basicAuthHeader("bob", "pass2")))
}
