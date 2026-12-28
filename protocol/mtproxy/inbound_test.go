package mtproxy

import (
	"context"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/netip"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/dolonet/mtg-multi/essentials"
	"github.com/dolonet/mtg-multi/mtglib/obfuscation"
	"github.com/gorilla/websocket"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type mtproxyStubRouter struct {
	adapter.Router
	mu       sync.Mutex
	captured []adapter.InboundContext
}

func (r *mtproxyStubRouter) RouteConnectionEx(_ context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.mu.Lock()
	r.captured = append(r.captured, metadata)
	r.mu.Unlock()
	go func() {
		defer func() {
			_ = conn.Close()
			if onClose != nil {
				onClose(nil)
			}
		}()
		_, obfsConn, err := (obfuscation.Obfuscator{}).ReadHandshake(essentials.WrapNetConn(conn))
		if err != nil {
			return
		}
		_, _ = io.Copy(obfsConn, obfsConn)
	}()
}

func (r *mtproxyStubRouter) lastMetadata() (adapter.InboundContext, bool) {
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

func TestMTProxyOptionAndClientFixes(t *testing.T) {
	var opts option.MTProxyInboundOptions
	require.Equal(t, 6*time.Hour, opts.GetDoppelGangerEach())
	opts.HandshakeTimeout = badoption.Duration(20 * time.Second)
	require.Equal(t, 6*time.Hour, opts.GetDoppelGangerEach())
	opts.DoppelGangerEach = badoption.Duration(45 * time.Minute)
	require.Equal(t, 45*time.Minute, opts.GetDoppelGangerEach())

	na := NewNetworkAdapter(context.Background(), NewDialer(nil))
	client := na.MakeHTTPClient(nil)
	require.Equal(t, 10*time.Second, client.Timeout)

	customCalled := false
	customClient := na.MakeHTTPClient(func(ctx context.Context, network, address string) (essentials.Conn, error) {
		customCalled = true
		return nil, net.ErrClosed
	})
	_, err := customClient.Get("http://127.0.0.1:1/")
	require.Error(t, err)
	require.True(t, customCalled)
}

func TestMTProxyAntiReplayDefaultActive(t *testing.T) {
	cache := newAntiReplayCache(option.MTProxyInboundOptions{})
	id := []byte("session-id-1234567890abcdef12345")
	require.False(t, cache.SeenBefore(id))
	require.True(t, cache.SeenBefore(id))

	noop := newAntiReplayCache(option.MTProxyInboundOptions{DisableAntiReplay: true})
	require.False(t, noop.SeenBefore(id))
	require.False(t, noop.SeenBefore(id))
}

func TestMTProxyWebCapabilityGoldenVectorsAndHostNormalization(t *testing.T) {
	secret, err := hex.DecodeString("000102030405060708090a0b0c0d0e0f")
	require.NoError(t, err)
	padded := append([]byte{0xdd}, secret...)

	require.Equal(t, "IpJrt3e7sKtzPyoXy6w-Zj6GGEvsvclN66JzQEfPYLA", deriveBridgeCapability("proxy.example.com", padded))
	require.Equal(t, "MHLEY5PmW1GWqJkSrlmJpvJUiLhBH_QKy6yKg8a0JPk", deriveBridgeCapability("proxy.example.com", secret))

	host, err := normalizeWebProxyHost("  Proxy.Example.COM  ")
	require.NoError(t, err)
	require.Equal(t, "proxy.example.com", host)

	for _, bad := range []string{
		"",
		"localhost",
		"127.0.0.1",
		"127.1",
		"0x7f.1",
		"proxy.example.com.",
		"proxy.example.com:443",
		"bad_host.example.com",
		"-bad.example.com",
		"bücher.example.com",
	} {
		_, err = normalizeWebProxyHost(bad)
		require.Error(t, err, "expected invalid host: %q", bad)
	}
}

func TestMTProxyWebBridgeE2EAndHotUpdateUsers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.NewNOPFactory().NewLogger("mtproxy-web-test")
	router := &mtproxyStubRouter{}

	domain := "proxy.example.com"
	aliceHex := "000102030405060708090a0b0c0d0e0f"
	bobHex := "101112131415161718191a1b1c1d1e1f"
	aliceKey, err := hex.DecodeString(aliceHex)
	require.NoError(t, err)
	aliceCap := deriveBridgeCapability(domain, append([]byte{0xdd}, aliceKey...))
	bobKey, err := hex.DecodeString(bobHex)
	require.NoError(t, err)
	bobCap := deriveBridgeCapability(domain, append([]byte{0xdd}, bobKey...))

	listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
	webPort := reserveTCPPort(t)
	rawIn, err := NewInbound(ctx, router, logger, "mtproto-web", option.MTProxyInboundOptions{
		Users: []option.MTProxyUser{{Name: "alice", Secret: "dd" + aliceHex}},
		Web: &option.MTProxyWebOptions{
			Mode:           "web-only",
			Listen:         &listenIP,
			ListenPort:     webPort,
			Domain:         domain,
			TrustedProxies: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("127.0.0.1/32")},
		},
	})
	require.NoError(t, err)
	in := rawIn.(*Inbound)
	scope := adapter.NewScope(ctx, logger)
	defer func() { _ = scope.Close() }()
	require.NoError(t, in.Start(adapter.StartStateStart, scope))

	addr := in.webBridge.Addr().String()
	httpClient := &http.Client{Timeout: 5 * time.Second}

	fetchBridge := func(host, capVal string) (*http.Response, string) {
		req, err := http.NewRequest(http.MethodGet, "http://"+addr+"/?bridge="+capVal, nil)
		require.NoError(t, err)
		req.Host = host
		resp, err := httpClient.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		require.NoError(t, err)
		return resp, string(body)
	}

	// Wrong capability and wrong Host both return 404.
	resp, _ := fetchBridge(domain, bobCap)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	resp, _ = fetchBridge("evil.example.com", aliceCap)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// Valid bridge fetch returns 200 with CSP, token, and ws path metadata.
	resp, body := fetchBridge(domain, aliceCap)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, resp.Header.Get("Content-Security-Policy"), "connect-src 'self' wss://"+domain)
	tokenRe := regexp.MustCompile(`<meta name="tproxy-token" content="([A-Za-z0-9_-]{43})">`)
	pathRe := regexp.MustCompile(`<meta name="tproxy-ws-path" content="([^"]+)">`)
	tokenMatch := tokenRe.FindStringSubmatch(body)
	pathMatch := pathRe.FindStringSubmatch(body)
	require.Len(t, tokenMatch, 2)
	require.Len(t, pathMatch, 2)
	token := tokenMatch[1]
	wsPath := pathMatch[1]
	require.Equal(t, webDefaultWSPath, wsPath)

	// Wrong Origin is rejected with 404.
	dialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second}
	badHdr := http.Header{
		"Host":                   {domain},
		"Origin":                 {"https://evil.example.com"},
		"Sec-WebSocket-Protocol": {"tproxy-v1." + token},
	}
	_, badResp, err := dialer.Dial("ws://"+addr+wsPath, badHdr)
	require.Error(t, err)
	require.NotNil(t, badResp)
	require.Equal(t, http.StatusNotFound, badResp.StatusCode)

	// Valid upgrade with trusted X-Forwarded-For succeeds.
	hdr := http.Header{
		"Host":                   {domain},
		"Origin":                 {"https://" + domain},
		"Sec-WebSocket-Protocol": {"tproxy-v1." + token},
		"X-Forwarded-For":        {"203.0.113.42"},
	}
	wsConn, wsResp, err := dialer.Dial("ws://"+addr+wsPath, hdr)
	require.NoError(t, err)
	defer func() { _ = wsConn.Close() }()
	require.Equal(t, http.StatusSwitchingProtocols, wsResp.StatusCode)
	require.Equal(t, "tproxy-v1."+token, wsResp.Header.Get("Sec-WebSocket-Protocol"))

	// Send HELLO and expect exact WELCOME.
	require.NoError(t, wsConn.WriteMessage(websocket.BinaryMessage, encodeWebFrame(frameHello, 0, []byte{1})))
	_ = wsConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	msgType, welcomeBytes, err := wsConn.ReadMessage()
	require.NoError(t, err)
	require.Equal(t, websocket.BinaryMessage, msgType)
	require.Equal(t, encodeWebFrame(frameWelcome, 0, nil), welcomeBytes)

	// Reusing the consumed token fails with 404.
	_, reuseResp, err := dialer.Dial("ws://"+addr+wsPath, hdr)
	require.Error(t, err)
	require.NotNil(t, reuseResp)
	require.Equal(t, http.StatusNotFound, reuseResp.StatusCode)

	// Open stream 1 and send obfuscated2 dd handshake + encrypted payload.
	clientSide, serverBuf := net.Pipe()
	handshakeDone := make(chan essentials.Conn, 1)
	go func() {
		obfsConn, hErr := (obfuscation.Obfuscator{Secret: aliceKey}).SendHandshake(essentials.WrapNetConn(clientSide), 2)
		if hErr == nil {
			handshakeDone <- obfsConn
		}
	}()
	handshakeBytes := make([]byte, 64)
	_, err = io.ReadFull(serverBuf, handshakeBytes)
	require.NoError(t, err)
	clientObfs := <-handshakeDone
	defer func() { _ = clientObfs.Close() }()
	defer func() { _ = serverBuf.Close() }()

	payload := []byte("hello-mtproxy-web")
	writeBuf := append([]byte(nil), payload...)
	writeDone := make(chan error, 1)
	go func() {
		_, wErr := clientObfs.Write(writeBuf)
		writeDone <- wErr
	}()
	encPayload := make([]byte, len(payload))
	_, err = io.ReadFull(serverBuf, encPayload)
	require.NoError(t, err)
	require.NoError(t, <-writeDone)

	openAndData := append(encodeWebFrame(frameOpen, 1, nil), encodeWebFrame(frameData, 1, append(handshakeBytes, encPayload...))...)
	require.NoError(t, wsConn.WriteMessage(websocket.BinaryMessage, openAndData))

	// Read DATA response frames (ignoring WINDOW grants), feed into clientObfs to decrypt.
	var receivedEnc []byte
	for len(receivedEnc) < len(payload) {
		_ = wsConn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, raw, err := wsConn.ReadMessage()
		require.NoError(t, err)
		frames, err := parseWebFrames(raw)
		require.NoError(t, err)
		for _, f := range frames {
			if f.kind == frameData && f.streamID == 1 {
				receivedEnc = append(receivedEnc, f.payload...)
			}
		}
	}
	go func() { _, _ = serverBuf.Write(receivedEnc) }()
	decrypted := make([]byte, len(payload))
	_, err = io.ReadFull(clientObfs, decrypted)
	require.NoError(t, err)
	require.Equal(t, payload, decrypted)

	meta, ok := router.lastMetadata()
	require.True(t, ok)
	require.Equal(t, "alice", meta.User)
	require.Equal(t, netip.MustParseAddr("203.0.113.42"), meta.Source.Addr)

	// Hot UpdateUsersE replaces alice with bob: alice session gets BYE and closes,
	// alice bridge returns 404, bob bridge returns 200.
	require.NoError(t, in.UpdateUsersE([]option.MTProxyUser{{Name: "bob", Secret: "dd" + bobHex}}))
	sawBye := false
	for !sawBye {
		_ = wsConn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := wsConn.ReadMessage()
		if err != nil {
			break
		}
		frames, parseErr := parseWebFrames(raw)
		if parseErr != nil {
			break
		}
		for _, f := range frames {
			if f.kind == frameBye {
				sawBye = true
				break
			}
		}
	}
	require.True(t, sawBye, "expected BYE frame when alice was evicted")

	resp, _ = fetchBridge(domain, aliceCap)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	resp, _ = fetchBridge(domain, bobCap)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestMTProxyHybridStartShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.NewNOPFactory().NewLogger("mtproxy-hybrid-test")
	router := &mtproxyStubRouter{}

	listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
	fakeTLSSecret := "ee000102030405060708090a0b0c0d0e0f" + hex.EncodeToString([]byte("example.com"))
	rawIn, err := NewInbound(ctx, router, logger, "mtproto-hybrid", option.MTProxyInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:     &listenIP,
			ListenPort: reserveTCPPort(t),
		},
		Users: []option.MTProxyUser{{Name: "alice", Secret: fakeTLSSecret}},
		Web: &option.MTProxyWebOptions{
			Mode:       "hybrid",
			Listen:     &listenIP,
			ListenPort: reserveTCPPort(t),
			Domain:     "proxy.example.com",
		},
	})
	require.NoError(t, err)
	in := rawIn.(*Inbound)
	scope := adapter.NewScope(ctx, logger)
	require.NoError(t, in.Start(adapter.StartStateStart, scope))
	require.NoError(t, in.UpdateUsersE(nil))
	require.NoError(t, scope.Close())
}
