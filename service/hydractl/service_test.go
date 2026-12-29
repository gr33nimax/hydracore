package hydractl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
)

type stubInbound struct {
	tag       string
	typ       string
	startErr  error
}

func (i *stubInbound) Start(adapter.StartStage, *adapter.Scope) error { return i.startErr }
func (i *stubInbound) Type() string                                   { return i.typ }
func (i *stubInbound) Tag() string                                    { return i.tag }

type stubVLESSInbound struct {
	stubInbound
	mu    sync.Mutex
	users []option.VLESSUser
}

func (i *stubVLESSInbound) UpdateUsers(users []option.VLESSUser) {
	i.mu.Lock()
	i.users = users
	i.mu.Unlock()
}

type stubBasicAuthInbound struct {
	stubInbound
	mu    sync.Mutex
	users []auth.User
}

func (i *stubBasicAuthInbound) UpdateUsers(users []auth.User) {
	i.mu.Lock()
	i.users = users
	i.mu.Unlock()
}

type stubShadowsocksInbound struct {
	stubInbound
	mu        sync.Mutex
	users     []string
	passwords []string
}

func (i *stubShadowsocksInbound) UpdateUsers(users []string, passwords []string) error {
	i.mu.Lock()
	i.users = users
	i.passwords = passwords
	i.mu.Unlock()
	return nil
}

type stubShadowTLSInbound struct {
	stubInbound
	mu    sync.Mutex
	users []option.ShadowTLSUser
}

func (i *stubShadowTLSInbound) UpdateUsersE(users []option.ShadowTLSUser) error {
	i.mu.Lock()
	i.users = users
	i.mu.Unlock()
	return nil
}

type stubCSQTTInbound struct {
	stubInbound
	mu    sync.Mutex
	users []option.CSQTTUser
	err   error
}

func (i *stubCSQTTInbound) UpdateUsers(users []option.CSQTTUser) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.err != nil {
		return i.err
	}
	i.users = users
	return nil
}

type stubInboundManager struct {
	items map[string]adapter.Inbound
}

func (m *stubInboundManager) Start(adapter.StartStage, *adapter.Scope) error { return nil }
func (m *stubInboundManager) Inbounds() []adapter.Inbound {
	out := make([]adapter.Inbound, 0, len(m.items))
	for _, item := range m.items {
		out = append(out, item)
	}
	return out
}
func (m *stubInboundManager) Get(tag string) (adapter.Inbound, bool) {
	item, ok := m.items[tag]
	return item, ok
}
func (m *stubInboundManager) Create(context.Context, adapter.Router, log.ContextLogger, string, string, any) error {
	return nil
}

type stubEndpoint struct {
	tag   string
	typ   string
	mu    sync.Mutex
	peers []option.WireGuardPeer
}

func (e *stubEndpoint) Start(adapter.StartStage, *adapter.Scope) error { return nil }
func (e *stubEndpoint) Type() string                                   { return e.typ }
func (e *stubEndpoint) Tag() string                                    { return e.tag }
func (e *stubEndpoint) Network() []string                              { return []string{N.NetworkTCP, N.NetworkUDP} }
func (e *stubEndpoint) Dependencies() []string                         { return nil }
func (e *stubEndpoint) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, os.ErrInvalid
}
func (e *stubEndpoint) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}
func (e *stubEndpoint) IsEndpoint() {}
func (e *stubEndpoint) UpdatePeers(peers []option.WireGuardPeer) error {
	e.mu.Lock()
	e.peers = peers
	e.mu.Unlock()
	return nil
}

type stubEndpointManager struct {
	items map[string]adapter.Endpoint
}

func (m *stubEndpointManager) Start(adapter.StartStage, *adapter.Scope) error { return nil }
func (m *stubEndpointManager) StartEndpoint(adapter.Endpoint) error           { return nil }
func (m *stubEndpointManager) Endpoints() []adapter.Endpoint {
	out := make([]adapter.Endpoint, 0, len(m.items))
	for _, item := range m.items {
		out = append(out, item)
	}
	return out
}
func (m *stubEndpointManager) Get(tag string) (adapter.Endpoint, bool) {
	item, ok := m.items[tag]
	return item, ok
}
func (m *stubEndpointManager) Create(context.Context, adapter.Router, log.ContextLogger, string, string, any) error {
	return nil
}

type stubOutbound struct {
	tag string
}

func (o stubOutbound) Type() string           { return "direct" }
func (o stubOutbound) Tag() string            { return o.tag }
func (o stubOutbound) Network() []string      { return []string{N.NetworkTCP, N.NetworkUDP} }
func (o stubOutbound) Dependencies() []string { return nil }
func (o stubOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, os.ErrInvalid
}
func (o stubOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

type stubRouter struct {
	trackers []adapter.ConnectionTracker
}

func (r *stubRouter) Start(adapter.StartStage, *adapter.Scope) error                   { return nil }
func (r *stubRouter) RouteConnection(context.Context, net.Conn, adapter.InboundContext) error {
	return nil
}
func (r *stubRouter) RoutePacketConnection(context.Context, N.PacketConn, adapter.InboundContext) error {
	return nil
}
func (r *stubRouter) PreMatch(adapter.InboundContext, []byte) adapter.PreMatchResult {
	return adapter.PreMatchResult{}
}
func (r *stubRouter) HijackDNSPacket(context.Context, []byte, N.PacketWriter, adapter.InboundContext) {
}
func (r *stubRouter) RouteConnectionEx(context.Context, net.Conn, adapter.InboundContext, N.CloseHandlerFunc) {
}
func (r *stubRouter) RoutePacketConnectionEx(context.Context, N.PacketConn, adapter.InboundContext, N.CloseHandlerFunc) {
}
func (r *stubRouter) RuleSet(string) (adapter.RuleSet, bool)     { return nil, false }
func (r *stubRouter) Rules() []adapter.Rule                      { return nil }
func (r *stubRouter) NeedFindProcess() bool                      { return false }
func (r *stubRouter) NeedFindNeighbor() bool                     { return false }
func (r *stubRouter) NeighborResolver() adapter.NeighborResolver { return nil }
func (r *stubRouter) AppendTracker(tr adapter.ConnectionTracker) { r.trackers = append(r.trackers, tr) }
func (r *stubRouter) ResetNetwork()                              {}

type fakeFlowHandle struct {
	closed atomic.Bool
}

func (h *fakeFlowHandle) CloseFlow() { h.closed.Store(true) }

type fakePacketConn struct {
	net.PacketConn
	closed atomic.Bool
}

func (c *fakePacketConn) Close() error {
	c.closed.Store(true)
	return nil
}

func newUDSClient(socketPath string) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", socketPath)
			},
		},
	}
}

func startTestHydraCtl(t *testing.T, sockPath string, inbounds map[string]adapter.Inbound, endpoints map[string]adapter.Endpoint) (*Service, *stubRouter, *adapter.Scope) {
	t.Helper()
	ctx := service.ContextWithDefaultRegistry(context.Background())
	router := &stubRouter{}
	service.MustRegister[adapter.Router](ctx, router)
	service.MustRegister[adapter.InboundManager](ctx, &stubInboundManager{items: inbounds})
	service.MustRegister[adapter.EndpointManager](ctx, &stubEndpointManager{items: endpoints})

	logger := log.NewNOPFactory().NewLogger("hydractl-test")
	rawSvc, err := NewService(ctx, logger, "ctl", option.HydraCtlServiceOptions{
		ListenUnix: sockPath,
		SocketMode: "0660",
	})
	require.NoError(t, err)
	svc := rawSvc.(*Service)
	scope := adapter.NewScope(ctx, logger)
	require.NoError(t, svc.Start(adapter.StartStateInitialize, scope))
	require.NoError(t, svc.Start(adapter.StartStateStart, scope))
	t.Cleanup(func() {
		_ = scope.Close()
	})
	return svc, router, scope
}

func doJSON(t *testing.T, client *http.Client, method, path string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, "http://unix"+path, reader)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, data
}

func TestHydraCtlSocketLifecycle(t *testing.T) {
	dir := t.TempDir()

	// Refuses to overwrite a regular non-socket file.
	regularFile := filepath.Join(dir, "not-a-socket")
	require.NoError(t, os.WriteFile(regularFile, []byte("keep"), 0o600))
	ctx := service.ContextWithDefaultRegistry(context.Background())
	logger := log.NewNOPFactory().NewLogger("hydractl-test")
	rawSvc, err := NewService(ctx, logger, "ctl", option.HydraCtlServiceOptions{ListenUnix: regularFile})
	require.NoError(t, err)
	scope := adapter.NewScope(ctx, logger)
	require.Error(t, rawSvc.Start(adapter.StartStateStart, scope))
	_, statErr := os.Stat(regularFile)
	require.NoError(t, statErr)

	// Replaces stale Unix socket and applies 0660 mode.
	sockPath := filepath.Join(dir, "core.sock")
	staleLn, err := net.Listen("unix", sockPath)
	require.NoError(t, err)
	require.NoError(t, staleLn.Close())
	// Re-create a dangling socket file by listening on a path or leave if OS kept it.
	if _, err = os.Lstat(sockPath); os.IsNotExist(err) {
		staleLn, err = net.Listen("unix", sockPath)
		require.NoError(t, err)
		defer staleLn.Close()
	}

	svcScope := adapter.NewScope(ctx, logger)
	rawSvc2, err := NewService(ctx, logger, "ctl", option.HydraCtlServiceOptions{
		ListenUnix: sockPath,
		SocketMode: "0660",
	})
	require.NoError(t, err)
	require.NoError(t, rawSvc2.Start(adapter.StartStateInitialize, svcScope))
	require.NoError(t, rawSvc2.Start(adapter.StartStateStart, svcScope))

	info, err := os.Stat(sockPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o660), info.Mode().Perm())

	require.NoError(t, svcScope.Close())
	_, err = os.Lstat(sockPath)
	require.True(t, os.IsNotExist(err))
}

func TestHydraCtlStatsDetourSafetySessionsAndKick(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "core.sock")
	svc, router, _ := startTestHydraCtl(t, sockPath, map[string]adapter.Inbound{
		"trojan-in": &stubInbound{tag: "trojan-in", typ: "trojan"},
	}, nil)
	require.Len(t, router.trackers, 1)
	tracker := svc.Tracker()
	client := newUDSClient(sockPath)

	// 1) Health endpoint.
	status, body := doJSON(t, client, "GET", "/health", nil)
	require.Equal(t, http.StatusOK, status)
	var health healthResponse
	require.NoError(t, json.Unmarshal(body, &health))
	require.Equal(t, "ok", health.Status)
	require.Equal(t, []string{"trojan-in"}, health.Inbounds)

	// 2) Metadata with InboundDetour != "" must be ignored.
	cIgn1, cIgn2 := net.Pipe()
	defer cIgn1.Close()
	defer cIgn2.Close()
	metaSkip := adapter.InboundContext{Inbound: "shadowtls-in", InboundDetour: "trojan-in", User: "ghost"}
	require.Same(t, cIgn1, tracker.RoutedConnection(context.Background(), cIgn1, metaSkip, nil, stubOutbound{tag: "direct"}))
	require.Nil(t, tracker.RoutedFlow(context.Background(), metaSkip, nil, stubOutbound{tag: "direct"}))
	require.Equal(t, 0, tracker.ActiveCount())

	// 3) Detour-resolved TCP conn (shadowtls-in -> trojan-in) counted once under trojan-in.
	cSrv, cCli := net.Pipe()
	defer cCli.Close()
	metaTCP := adapter.InboundContext{
		Inbound:     "trojan-in",
		InboundType: "trojan",
		LastInbound: "shadowtls-in",
		User:        "alice",
		Source:      M.SocksaddrFrom(netip.MustParseAddr("203.0.113.5"), 12345),
		Destination: M.SocksaddrFrom(netip.MustParseAddr("1.1.1.1"), 443),
		OutboundChain: []adapter.Outbound{
			stubOutbound{tag: "selector"},
			stubOutbound{tag: "direct"},
		},
	}
	tracked := tracker.RoutedConnection(context.Background(), cSrv, metaTCP, nil, stubOutbound{tag: "selector"})
	// Calling RoutedConnection again on the already-tracked conn must be a no-op.
	require.Same(t, tracked, tracker.RoutedConnection(context.Background(), tracked, metaTCP, nil, stubOutbound{tag: "selector"}))

	// Write 5 bytes uplink (client -> server Read) and 7 bytes downlink (server Write -> client).
	go func() {
		_, _ = cCli.Write([]byte("hello"))
		buf7 := make([]byte, 7)
		_, _ = io.ReadFull(cCli, buf7)
	}()
	inBuf := make([]byte, 5)
	_, err := io.ReadFull(tracked, inBuf)
	require.NoError(t, err)
	_, err = tracked.Write([]byte("goodbye"))
	require.NoError(t, err)

	// 4) UDP PacketConn double-wrap check.
	a, b := net.Pipe()
	defer b.Close()
	fpc := &fakePacketConn{PacketConn: bufio.NewUnbindPacketConn(a)}
	metaUDP := adapter.InboundContext{
		Inbound:     "hy2-in",
		InboundType: "hysteria2",
		User:        "bob",
		Destination: M.SocksaddrFrom(netip.MustParseAddr("8.8.8.8"), 53),
	}
	trackedPC := tracker.RoutedPacketConnection(context.Background(), bufio.NewPacketConn(fpc), metaUDP, nil, stubOutbound{tag: "direct"})
	require.Same(t, trackedPC, tracker.RoutedPacketConnection(context.Background(), trackedPC, metaUDP, nil, stubOutbound{tag: "direct"}))

	// 5) TUN FlowTracker.
	fh := &fakeFlowHandle{}
	metaFlow := adapter.InboundContext{
		Inbound:     "wg-in",
		InboundType: "wireguard",
		User:        "carol",
		Network:     "udp",
	}
	flow := tracker.RoutedFlow(context.Background(), metaFlow, nil, stubOutbound{tag: "direct"})
	flow.AttachFlow(fh)
	flow.CountForward(100)
	flow.CountReverse(250)

	// Check stats (non-reset).
	status, body = doJSON(t, client, "GET", "/stats", nil)
	require.Equal(t, http.StatusOK, status)
	var stats StatsResponse
	require.NoError(t, json.Unmarshal(body, &stats))
	require.Equal(t, int64(5), stats.Users["alice"].UpBytes)
	require.Equal(t, int64(7), stats.Users["alice"].DownBytes)
	require.Equal(t, int64(1), stats.Users["alice"].Connections)
	require.Equal(t, int64(1), stats.Users["alice"].Active)
	require.Equal(t, int64(5), stats.Inbounds["trojan-in"].UpBytes)
	require.Equal(t, int64(7), stats.Inbounds["trojan-in"].DownBytes)
	_, hasShadow := stats.Inbounds["shadowtls-in"]
	require.False(t, hasShadow)
	require.Equal(t, int64(100), stats.Users["carol"].UpBytes)
	require.Equal(t, int64(250), stats.Users["carol"].DownBytes)
	require.Equal(t, int64(105), stats.Outbounds["direct"].UpBytes)
	require.Equal(t, int64(257), stats.Outbounds["direct"].DownBytes)

	// Reset stats clears byte/conn counters but preserves active counts.
	status, body = doJSON(t, client, "GET", "/stats?reset=true", nil)
	require.Equal(t, http.StatusOK, status)
	status, body = doJSON(t, client, "GET", "/stats", nil)
	require.Equal(t, http.StatusOK, status)
	require.NoError(t, json.Unmarshal(body, &stats))
	require.Equal(t, int64(0), stats.Users["alice"].UpBytes)
	require.Equal(t, int64(0), stats.Users["alice"].Connections)
	require.Equal(t, int64(1), stats.Users["alice"].Active)

	// Sessions listing exposes last_inbound and supports filtering.
	status, body = doJSON(t, client, "GET", "/sessions?user=alice", nil)
	require.Equal(t, http.StatusOK, status)
	var sessResp struct {
		Sessions []SessionInfo `json:"sessions"`
	}
	require.NoError(t, json.Unmarshal(body, &sessResp))
	require.Len(t, sessResp.Sessions, 1)
	require.Equal(t, "shadowtls-in", sessResp.Sessions[0].LastInbound)
	require.Equal(t, "trojan-in", sessResp.Sessions[0].Inbound)
	aliceID := sessResp.Sessions[0].ID

	// Empty kick filter rejected.
	status, _ = doJSON(t, client, "POST", "/sessions/kick", map[string]any{})
	require.Equal(t, http.StatusBadRequest, status)

	// DELETE /sessions/{id} closes alice's TCP session.
	status, _ = doJSON(t, client, "DELETE", "/sessions/"+strconv.FormatUint(aliceID, 10), nil)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, 2, tracker.ActiveCount())

	// POST /sessions/kick closes carol's flow and bob's packet conn.
	status, _ = doJSON(t, client, "POST", "/sessions/kick", map[string]any{"user": "carol"})
	require.Equal(t, http.StatusOK, status)
	require.True(t, fh.closed.Load())
	status, _ = doJSON(t, client, "POST", "/sessions/kick", map[string]any{"all": true})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, 0, tracker.ActiveCount())
	require.Eventually(t, func() bool {
		return tracker.ActiveCount() == 0
	}, time.Second, 10*time.Millisecond)
}

func TestHydraCtlUsersSync(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "core.sock")
	vlessIn := &stubVLESSInbound{stubInbound: stubInbound{tag: "vless-in", typ: "vless"}}
	naiveIn := &stubBasicAuthInbound{stubInbound: stubInbound{tag: "naive-in", typ: "naive"}}
	ssIn := &stubShadowsocksInbound{stubInbound: stubInbound{tag: "ss-in", typ: "shadowsocks"}}
	stlsIn := &stubShadowTLSInbound{stubInbound: stubInbound{tag: "shadowtls-in", typ: "shadowtls"}}
	csqttIn := &stubCSQTTInbound{stubInbound: stubInbound{tag: "csqtt-in", typ: "csqtt"}}
	unsupportedIn := &stubInbound{tag: "mieru-in", typ: "mieru"}
	wgEp := &stubEndpoint{tag: "wg-in", typ: "wireguard"}

	svc, _, _ := startTestHydraCtl(t, sockPath,
		map[string]adapter.Inbound{
			"vless-in":     vlessIn,
			"naive-in":     naiveIn,
			"ss-in":        ssIn,
			"shadowtls-in": stlsIn,
			"csqtt-in":     csqttIn,
			"mieru-in":     unsupportedIn,
		},
		map[string]adapter.Endpoint{
			"wg-in": wgEp,
		},
	)
	tracker := svc.Tracker()
	client := newUDSClient(sockPath)

	// Add active sessions for alice & bob on vless-in, and p1 & p2 on wg-in.
	a1, a2 := net.Pipe()
	defer a2.Close()
	b1, b2 := net.Pipe()
	defer b2.Close()
	p1, p2 := net.Pipe()
	defer p2.Close()
	tracker.RoutedConnection(context.Background(), a1, adapter.InboundContext{Inbound: "vless-in", User: "alice"}, nil, stubOutbound{tag: "direct"})
	tracker.RoutedConnection(context.Background(), b1, adapter.InboundContext{Inbound: "vless-in", User: "bob"}, nil, stubOutbound{tag: "direct"})
	tracker.RoutedConnection(context.Background(), p1, adapter.InboundContext{Inbound: "wg-in", User: "peer-old"}, nil, stubOutbound{tag: "direct"})

	// Sync vless-in with kick_removed=false keeps bob alive.
	kickFalse := false
	status, body := doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag":          "vless-in",
		"kick_removed": kickFalse,
		"users":        []map[string]any{{"name": "alice", "uuid": "11111111-1111-1111-1111-111111111111"}},
	})
	require.Equal(t, http.StatusOK, status)
	var resp usersSyncResponse
	require.NoError(t, json.Unmarshal(body, &resp))
	require.Equal(t, 1, resp.Synced)
	require.Equal(t, 0, resp.Kicked)
	require.Equal(t, 3, tracker.ActiveCount())

	// Sync vless-in with default kick_removed=true kicks bob immediately.
	status, body = doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag":   "vless-in",
		"users": []map[string]any{{"name": "alice", "uuid": "11111111-1111-1111-1111-111111111111"}},
	})
	require.Equal(t, http.StatusOK, status)
	require.NoError(t, json.Unmarshal(body, &resp))
	require.Equal(t, 1, resp.Kicked)
	require.Equal(t, 2, tracker.ActiveCount())

	// Sync naive-in accepting "name" alias.
	status, _ = doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag":   "naive-in",
		"users": []map[string]any{{"name": "dana", "password": "pw"}},
	})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, []auth.User{{Username: "dana", Password: "pw"}}, naiveIn.users)

	// Sync ss-in.
	status, _ = doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag":   "ss-in",
		"users": []map[string]any{{"name": "eve", "password": "secret"}},
	})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, []string{"eve"}, ssIn.users)

	// Sync shadowtls-in kicks removed user.
	s1, s2 := net.Pipe()
	defer s2.Close()
	tracker.RoutedConnection(context.Background(), s1, adapter.InboundContext{Inbound: "shadowtls-in", User: "old-stls"}, nil, stubOutbound{tag: "direct"})
	status, body = doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag":   "shadowtls-in",
		"users": []map[string]any{{"name": "new-stls", "password": "stls-secret"}},
	})
	require.Equal(t, http.StatusOK, status)
	require.NoError(t, json.Unmarshal(body, &resp))
	require.Equal(t, 1, resp.Synced)
	require.Equal(t, 1, resp.Kicked)
	require.Equal(t, []option.ShadowTLSUser{{Name: "new-stls", Password: "stls-secret"}}, stlsIn.users)

	// Sync csqtt-in kicks removed user and surfaces validation errors as 400.
	c1, c2 := net.Pipe()
	defer c2.Close()
	tracker.RoutedConnection(context.Background(), c1, adapter.InboundContext{Inbound: "csqtt-in", User: "old-csqtt"}, nil, stubOutbound{tag: "direct"})
	status, body = doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag":   "csqtt-in",
		"users": []map[string]any{{"name": "new-csqtt", "password": "csqtt-secret"}},
	})
	require.Equal(t, http.StatusOK, status)
	require.NoError(t, json.Unmarshal(body, &resp))
	require.Equal(t, 1, resp.Synced)
	require.Equal(t, 1, resp.Kicked)
	require.Equal(t, []option.CSQTTUser{{Name: "new-csqtt", Password: "csqtt-secret"}}, csqttIn.users)
	csqttIn.err = os.ErrInvalid
	status, _ = doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag":   "csqtt-in",
		"users": []map[string]any{{"name": "bad", "password": "bad"}},
	})
	require.Equal(t, http.StatusBadRequest, status)
	csqttIn.err = nil

	// Sync wg-in via "peers" kicks removed peer-old.
	status, body = doJSON(t, client, "POST", "/users/sync", map[string]any{
		"tag": "wg-in",
		"peers": []map[string]any{{
			"name":        "peer-new",
			"public_key":  "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
			"allowed_ips": []string{"10.8.0.5/32"},
		}},
	})
	require.Equal(t, http.StatusOK, status)
	require.NoError(t, json.Unmarshal(body, &resp))
	require.Equal(t, 1, resp.Synced)
	require.Equal(t, 1, resp.Kicked)
	require.Len(t, wgEp.peers, 1)
	require.Equal(t, "peer-new", wgEp.peers[0].Name)

	// 404 / 501 / 400 error codes.
	status, _ = doJSON(t, client, "POST", "/users/sync", map[string]any{"tag": "missing", "users": []any{}})
	require.Equal(t, http.StatusNotFound, status)
	status, _ = doJSON(t, client, "POST", "/users/sync", map[string]any{"tag": "mieru-in", "users": []any{}})
	require.Equal(t, http.StatusNotImplemented, status)
	status, _ = doJSON(t, client, "POST", "/users/sync", map[string]any{"tag": "vless-in", "users": "not-array"})
	require.Equal(t, http.StatusBadRequest, status)
}
