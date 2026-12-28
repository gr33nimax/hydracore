package naive

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/json/badoption"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/uot"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

type naiveTestRouter struct {
	adapter.Router
	mu       sync.Mutex
	captured []adapter.InboundContext
	connCh   chan adapter.InboundContext
}

func (r *naiveTestRouter) RouteConnectionEx(_ context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.mu.Lock()
	r.captured = append(r.captured, metadata)
	ch := r.connCh
	r.mu.Unlock()
	if ch != nil {
		select {
		case ch <- metadata:
		default:
		}
	}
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

func (r *naiveTestRouter) lastMetadata() (adapter.InboundContext, bool) {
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

func newH2CClient(addr string) (*http.Client, *http2.Transport) {
	tr := &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, _ string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}
	return &http.Client{Transport: tr, Timeout: 5 * time.Second}, tr
}

func basicAuth(user, pass string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
}

func TestNaiveZeroUserStartAndProbeResistance(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.NewNOPFactory().NewLogger("naive-test")
	router := &naiveTestRouter{}
	listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
	port := reserveTCPPort(t)
	addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port).String()

	rawIn, err := NewInbound(ctx, router, logger, "naive-0", option.NaiveInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:         &listenIP,
			ListenPort:     port,
			TrustedProxies: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("127.0.0.1/32")},
		},
		Network: option.NetworkList(N.NetworkTCP),
		InboundTLSOptionsContainer: option.InboundTLSOptionsContainer{
			TLS: &option.InboundTLSOptions{Enabled: false},
		},
	})
	require.NoError(t, err)
	in := rawIn.(*Inbound)
	scope := adapter.NewScope(ctx, logger)
	defer func() { _ = scope.Close() }()
	require.NoError(t, in.Start(adapter.StartStateStart, scope))

	h2cClient, tr := newH2CClient(addr)
	defer tr.CloseIdleConnections()

	// HTTP/1.1 probes return clean 404 with no Proxy-Authenticate header.
	for _, rawReq := range []string{
		"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n",
		"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nConnection: close\r\n\r\n",
		"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nPadding: abcdefghijklmnopqrstuvwxyz123456\r\nProxy-Authorization: " + basicAuth("alice", "pw") + "\r\nConnection: close\r\n\r\n",
	} {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		require.NoError(t, err)
		_, err = conn.Write([]byte(rawReq))
		require.NoError(t, err)
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		require.NoError(t, err)
		_ = resp.Body.Close()
		_ = conn.Close()
		require.Equal(t, http.StatusNotFound, resp.StatusCode)
		require.Empty(t, resp.Header.Get("Proxy-Authenticate"))
	}

	// h2c probes return clean 404 with no Proxy-Authenticate header.
	resp, err := h2cClient.Get("http://" + addr + "/")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Empty(t, resp.Header.Get("Proxy-Authenticate"))

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Scheme: "http", Host: "example.com:443"},
		Host:   "example.com:443",
		Header: http.Header{
			"Padding":             {"abcdefghijklmnopqrstuvwxyz123456"},
			"Proxy-Authorization": {basicAuth("alice", "pw")},
		},
	}
	resp, err = h2cClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Empty(t, resp.Header.Get("Proxy-Authenticate"))

	// Hot UpdateUsers enables alice; h2c CONNECT with right-to-left X-Forwarded-For works.
	in.UpdateUsers([]auth.User{{Username: "alice", Password: "pw"}})
	pr, pw := io.Pipe()
	authReq := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Scheme: "http", Host: "example.com:443"},
		Host:   "example.com:443",
		Header: http.Header{
			"Padding":             {"abcdefghijklmnopqrstuvwxyz123456"},
			"Proxy-Authorization": {basicAuth("alice", "pw")},
			"X-Forwarded-For":     {"10.0.0.1, 198.51.100.7, 127.0.0.1"},
		},
		Body: pr,
	}
	resp, err = h2cClient.Do(authReq)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NotEmpty(t, resp.Header.Get("Padding"))
	_ = pw.Close()
	_ = resp.Body.Close()

	require.Eventually(t, func() bool {
		meta, ok := router.lastMetadata()
		return ok && meta.User == "alice" && meta.Source.Addr == netip.MustParseAddr("198.51.100.7")
	}, 2*time.Second, 10*time.Millisecond)
}

func TestNaiveMasqueradeStringAndProxy(t *testing.T) {
	t.Run("string", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		logger := log.NewNOPFactory().NewLogger("naive-masq-str")
		router := &naiveTestRouter{}
		rawIn, err := NewInbound(ctx, router, logger, "naive-str", option.NaiveInboundOptions{
			Network: option.NetworkList(N.NetworkTCP),
			Masquerade: &option.Hysteria2Masquerade{
				Type: C.Hysterai2MasqueradeTypeString,
				StringOptions: option.Hysteria2MasqueradeString{
					StatusCode: http.StatusOK,
					Headers:    badoption.HTTPHeader{"X-Decoy": {"yes"}},
					Content:    "welcome-decoy",
				},
			},
		})
		require.NoError(t, err)
		in := rawIn.(*Inbound)

		for _, req := range []*http.Request{
			httptest.NewRequest(http.MethodGet, "http://decoy.test/", nil),
			httptest.NewRequest(http.MethodConnect, "http://decoy.test:443", nil),
		} {
			rec := httptest.NewRecorder()
			in.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, "yes", rec.Header().Get("X-Decoy"))
			require.Equal(t, "welcome-decoy", rec.Body.String())
			require.Empty(t, rec.Header().Get("Proxy-Authenticate"))
		}
	})

	t.Run("proxy", func(t *testing.T) {
		decoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Upstream-Method", r.Method)
			_, _ = w.Write([]byte("proxy-decoy-ok"))
		}))
		defer decoy.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		logger := log.NewNOPFactory().NewLogger("naive-masq-proxy")
		router := &naiveTestRouter{}
		rawIn, err := NewInbound(ctx, router, logger, "naive-proxy", option.NaiveInboundOptions{
			Network: option.NetworkList(N.NetworkTCP),
			Masquerade: &option.Hysteria2Masquerade{
				Type: C.Hysterai2MasqueradeTypeProxy,
				ProxyOptions: option.Hysteria2MasqueradeProxy{
					URL: decoy.URL,
				},
			},
		})
		require.NoError(t, err)
		in := rawIn.(*Inbound)

		connectReq := httptest.NewRequest(http.MethodConnect, "http://decoy.test:443", nil)
		connectReq.Header.Set("Padding", "abcdefghijklmnopqrstuvwxyz123456")
		connectReq.Header.Set("Proxy-Authorization", basicAuth("bad", "cred"))
		rec := httptest.NewRecorder()
		in.ServeHTTP(rec, connectReq)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, http.MethodGet, rec.Header().Get("X-Upstream-Method"))
		require.Equal(t, "proxy-decoy-ok", rec.Body.String())
		require.Empty(t, rec.Header().Get("Proxy-Authenticate"))
	})
}

func TestNaiveUDPOverTCPToggle(t *testing.T) {
	runCase := func(t *testing.T, uotFlag *bool) adapter.InboundContext {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		logger := log.NewNOPFactory().NewLogger("naive-uot")
		connCh := make(chan adapter.InboundContext, 1)
		router := &naiveTestRouter{connCh: connCh}
		listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
		port := reserveTCPPort(t)
		addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port).String()

		rawIn, err := NewInbound(ctx, router, logger, "naive-uot", option.NaiveInboundOptions{
			ListenOptions: option.ListenOptions{
				Listen:     &listenIP,
				ListenPort: port,
			},
			Network:    option.NetworkList(N.NetworkTCP),
			UDPOverTCP: uotFlag,
			Users:      []auth.User{{Username: "alice", Password: "pw"}},
		})
		require.NoError(t, err)
		in := rawIn.(*Inbound)
		scope := adapter.NewScope(ctx, logger)
		defer func() { _ = scope.Close() }()
		require.NoError(t, in.Start(adapter.StartStateStart, scope))

		client, tr := newH2CClient(addr)
		defer tr.CloseIdleConnections()
		pr, pw := io.Pipe()
		req := &http.Request{
			Method: http.MethodConnect,
			URL:    &url.URL{Scheme: "http", Host: uot.MagicAddress + ":0"},
			Host:   uot.MagicAddress + ":0",
			Header: http.Header{
				"Padding":             {"abcdefghijklmnopqrstuvwxyz123456"},
				"Proxy-Authorization": {basicAuth("alice", "pw")},
			},
			Body: pr,
		}
		resp, err := client.Do(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		// Send invalid/empty close immediately; if UoT is enabled it intercepts MagicAddress
		// and never forwards uot.MagicAddress to RouteConnectionEx.
		_ = pw.Close()
		_ = resp.Body.Close()

		select {
		case meta := <-connCh:
			return meta
		case <-time.After(150 * time.Millisecond):
			return adapter.InboundContext{}
		}
	}

	disabled := false
	metaDisabled := runCase(t, &disabled)
	require.Equal(t, uot.MagicAddress, metaDisabled.Destination.Fqdn)

	metaDefault := runCase(t, nil)
	require.NotEqual(t, uot.MagicAddress, metaDefault.Destination.Fqdn)

	enabled := true
	metaEnabled := runCase(t, &enabled)
	require.NotEqual(t, uot.MagicAddress, metaEnabled.Destination.Fqdn)
}
