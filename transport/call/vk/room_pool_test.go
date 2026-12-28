//go:build !with_call_client || with_call_server

package vk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing/common/logger"
	"github.com/stretchr/testify/require"
)

type fakeSignalSession struct {
	mu      sync.Mutex
	sent    [][]byte
	recvCh  chan []byte
	closeCh chan struct{}
	closed  atomic.Bool
	onClose func()
}

func newFakeSignalSession(onClose func()) *fakeSignalSession {
	return &fakeSignalSession{
		recvCh:  make(chan []byte, 16),
		closeCh: make(chan struct{}),
		onClose: onClose,
	}
}

func (s *fakeSignalSession) Send(payload []byte) error {
	if s.closed.Load() {
		return errors.New("session closed")
	}
	cp := append([]byte(nil), payload...)
	s.mu.Lock()
	s.sent = append(s.sent, cp)
	s.mu.Unlock()
	return nil
}

func (s *fakeSignalSession) Recv(ctx context.Context) ([]byte, error) {
	select {
	case msg := <-s.recvCh:
		return msg, nil
	case <-s.closeCh:
		return nil, errors.New("session closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *fakeSignalSession) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		close(s.closeCh)
		if s.onClose != nil {
			s.onClose()
		}
	}
	return nil
}

func (s *fakeSignalSession) sentStrings() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.sent))
	for i, b := range s.sent {
		out[i] = string(b)
	}
	return out
}

type fakeRoomClient struct {
	mu           sync.Mutex
	seq          int
	validateFn   func(ctx context.Context, cookie string) error
	createFn     func(ctx context.Context, cookie, peerID string, seq int) (*CreatedRoom, error)
	joinFn       func(ctx context.Context, cookie, okLink string) (*JoinedRoom, error)
	connectFn    func(ctx context.Context, room JoinedRoom) (SignalSession, error)
	probeFn      func(ctx context.Context, joinLink string) RoomProbeOutcome
	events       []string
	sessions     []*fakeSignalSession
	createCalls  int
	probeCalls   int
	lastProbeURL string
}

func (c *fakeRoomClient) recordEvent(e string) {
	c.mu.Lock()
	c.events = append(c.events, e)
	c.mu.Unlock()
}

func (c *fakeRoomClient) ValidateCredentials(ctx context.Context, cookieHeader string) error {
	if c.validateFn != nil {
		return c.validateFn(ctx, cookieHeader)
	}
	return nil
}

func (c *fakeRoomClient) CreateRoom(ctx context.Context, cookieHeader, peerID string) (*CreatedRoom, error) {
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.createCalls++
	c.mu.Unlock()
	if c.createFn != nil {
		return c.createFn(ctx, cookieHeader, peerID, seq)
	}
	tok := fmt.Sprintf("ROOMTOKEN_%03d", seq)
	c.recordEvent("create:" + tok)
	return &CreatedRoom{
		CallID:     fmt.Sprintf("call-%d", seq),
		JoinLink:   "https://vk.com/call/join/" + tok,
		JoinToken:  tok,
		OKJoinLink: "ok-" + tok,
		WSEndpoint: "wss://example.test/" + tok,
	}, nil
}

func (c *fakeRoomClient) JoinRoom(ctx context.Context, cookieHeader, okJoinLink string) (*JoinedRoom, error) {
	if c.joinFn != nil {
		return c.joinFn(ctx, cookieHeader, okJoinLink)
	}
	return &JoinedRoom{WSEndpoint: "wss://example.test/rejoin/" + okJoinLink}, nil
}

func (c *fakeRoomClient) ConnectSignal(ctx context.Context, room JoinedRoom) (SignalSession, error) {
	if c.connectFn != nil {
		return c.connectFn(ctx, room)
	}
	id := room.WSEndpoint
	c.recordEvent("connect:" + id)
	sess := newFakeSignalSession(func() {
		c.recordEvent("close:" + id)
	})
	c.mu.Lock()
	c.sessions = append(c.sessions, sess)
	c.mu.Unlock()
	return sess, nil
}

func (c *fakeRoomClient) ProbeRoom(ctx context.Context, joinLink string) RoomProbeOutcome {
	c.mu.Lock()
	c.probeCalls++
	c.lastProbeURL = joinLink
	c.mu.Unlock()
	if c.probeFn != nil {
		return c.probeFn(ctx, joinLink)
	}
	return RoomProbeHealthy
}

type captureLogger struct {
	mu    sync.Mutex
	lines []string
}

func (l *captureLogger) write(args ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, fmt.Sprint(args...))
	l.mu.Unlock()
}

func (l *captureLogger) Trace(args ...any)                 { l.write(args...) }
func (l *captureLogger) Debug(args ...any)                 { l.write(args...) }
func (l *captureLogger) Info(args ...any)                  { l.write(args...) }
func (l *captureLogger) Notice(args ...any)                { l.write(args...) }
func (l *captureLogger) Warn(args ...any)                  { l.write(args...) }
func (l *captureLogger) Error(args ...any)                 { l.write(args...) }
func (l *captureLogger) Fatal(args ...any)                 { l.write(args...) }
func (l *captureLogger) Panic(args ...any)                 { l.write(args...) }
func (l *captureLogger) TraceContext(_ context.Context, args ...any) { l.write(args...) }
func (l *captureLogger) DebugContext(_ context.Context, args ...any) { l.write(args...) }
func (l *captureLogger) InfoContext(_ context.Context, args ...any)   { l.write(args...) }
func (l *captureLogger) NoticeContext(_ context.Context, args ...any) { l.write(args...) }
func (l *captureLogger) WarnContext(_ context.Context, args ...any)   { l.write(args...) }
func (l *captureLogger) ErrorContext(_ context.Context, args ...any) { l.write(args...) }
func (l *captureLogger) FatalContext(_ context.Context, args ...any) { l.write(args...) }
func (l *captureLogger) PanicContext(_ context.Context, args ...any) { l.write(args...) }

func (l *captureLogger) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func TestRoomPoolBootstrapAtomicSwapAndKeepalive(t *testing.T) {
	client := &fakeRoomClient{}
	pool, err := NewRoomPool(context.Background(), client, logger.NOP(), RoomPoolOptions{
		Size:          4,
		SlotSpacing:   time.Millisecond,
		ProbeInterval: -1,
	})
	require.NoError(t, err)
	defer func() { _ = pool.Close() }()

	initial := pool.Status()
	require.Equal(t, "unconfigured", initial.State)
	require.Equal(t, "missing", initial.AuthState)
	require.Equal(t, 4, initial.PoolSize)
	require.Empty(t, initial.JoinLinks)

	status, err := pool.SetCredentials(context.Background(), "remixsid=supersecret", true, true)
	require.NoError(t, err)
	require.Equal(t, "ready", status.State)
	require.Equal(t, "valid", status.AuthState)
	require.Equal(t, 4, status.ActiveCount)
	require.Equal(t, []string{"ROOMTOKEN_001", "ROOMTOKEN_002", "ROOMTOKEN_003", "ROOMTOKEN_004"}, status.JoinTokens)
	require.Len(t, status.JoinLinks, 4)

	client.mu.Lock()
	sessions := append([]*fakeSignalSession(nil), client.sessions...)
	client.mu.Unlock()
	require.Len(t, sessions, 4)
	for _, sess := range sessions {
		sent := sess.sentStrings()
		require.NotEmpty(t, sent)
		require.Contains(t, sent[0], `"change-media-settings"`)
	}

	// Send ping to slot 1 and verify pong response.
	sessions[0].recvCh <- []byte("ping")
	require.Eventually(t, func() bool {
		for _, msg := range sessions[0].sentStrings() {
			if msg == "pong" {
				return true
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond)
}

func TestRoomPoolSingleSlotAtomicRollbackAndSwap(t *testing.T) {
	client := &fakeRoomClient{}
	pool, err := NewRoomPool(context.Background(), client, logger.NOP(), RoomPoolOptions{
		Size:          4,
		SlotSpacing:   time.Millisecond,
		ProbeInterval: -1,
	})
	require.NoError(t, err)
	defer func() { _ = pool.Close() }()

	_, err = pool.SetCredentials(context.Background(), "remixsid=valid", false, true)
	require.NoError(t, err)

	client.mu.Lock()
	client.events = nil
	client.mu.Unlock()

	// Rotate slot 2: new room MUST connect BEFORE old room 2 is closed.
	status, err := pool.Rotate(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, "ROOMTOKEN_001", status.JoinTokens[0])
	require.Equal(t, "ROOMTOKEN_005", status.JoinTokens[1])
	require.Equal(t, "ROOMTOKEN_003", status.JoinTokens[2])
	require.Equal(t, "ROOMTOKEN_004", status.JoinTokens[3])

	client.mu.Lock()
	events := append([]string(nil), client.events...)
	client.mu.Unlock()
	connectIdx := -1
	closeOldIdx := -1
	for i, ev := range events {
		if ev == "connect:wss://example.test/ROOMTOKEN_005" {
			connectIdx = i
		}
		if ev == "close:wss://example.test/ROOMTOKEN_002" {
			closeOldIdx = i
		}
	}
	require.GreaterOrEqual(t, connectIdx, 0)
	require.Greater(t, closeOldIdx, connectIdx, "old slot must be closed strictly after new slot connects: %v", events)

	// Simulate failure rotating slot 3: old slot 3 must remain active and untouched.
	client.createFn = func(_ context.Context, _, _ string, _ int) (*CreatedRoom, error) {
		return nil, errors.New("temporary upstream failure")
	}
	status, err = pool.Rotate(context.Background(), 3)
	require.Error(t, err)
	require.Equal(t, "active", status.Slots[2].State)
	require.Equal(t, "ROOMTOKEN_003", status.Slots[2].JoinToken)
}

func TestRoomPoolAuthExpiredAndRecovery(t *testing.T) {
	var expired atomic.Bool
	client := &fakeRoomClient{
		validateFn: func(_ context.Context, cookie string) error {
			if strings.Contains(cookie, "bad") {
				return HC.ErrCallsAuthExpired
			}
			return nil
		},
		joinFn: func(_ context.Context, cookie, okLink string) (*JoinedRoom, error) {
			if expired.Load() && !strings.Contains(cookie, "fresh") {
				return nil, HC.ErrCallsAuthExpired
			}
			return &JoinedRoom{WSEndpoint: "wss://example.test/rejoin/" + okLink}, nil
		},
	}
	pool, err := NewRoomPool(context.Background(), client, logger.NOP(), RoomPoolOptions{
		Size:          2,
		SlotSpacing:   time.Millisecond,
		ProbeInterval: -1,
		RejoinBackoff: []time.Duration{5 * time.Millisecond},
	})
	require.NoError(t, err)
	defer func() { _ = pool.Close() }()

	status, err := pool.SetCredentials(context.Background(), "remixsid=good1", true, true)
	require.NoError(t, err)
	require.Equal(t, "ready", status.State)

	// Pushing invalid credentials MUST return ErrCallsAuthExpired and NOT clobber valid creds/slots.
	status, err = pool.SetCredentials(context.Background(), "remixsid=bad", true, true)
	require.ErrorIs(t, err, HC.ErrCallsAuthExpired)
	require.Equal(t, "valid", status.AuthState)
	require.Equal(t, 2, status.ActiveCount)

	// Background rejoin hits auth_expired.
	expired.Store(true)
	client.mu.Lock()
	slot1Sess := client.sessions[0]
	client.mu.Unlock()
	_ = slot1Sess.Close()

	require.Eventually(t, func() bool {
		st := pool.Status()
		return st.AuthState == "auth_expired" && st.State == "auth_expired"
	}, 2*time.Second, 10*time.Millisecond)

	// Fresh credentials recover pool cleanly to ready.
	expired.Store(false)
	status, err = pool.SetCredentials(context.Background(), "remixsid=fresh", true, true)
	require.NoError(t, err)
	require.Equal(t, "valid", status.AuthState)
	require.Equal(t, "ready", status.State)
	require.Equal(t, 2, status.ActiveCount)
}

func TestRoomPoolTwoStrikeHealthProbe(t *testing.T) {
	nowVal := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return nowVal
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		nowVal = nowVal.Add(d)
		nowMu.Unlock()
	}

	var outcomeMu sync.Mutex
	outcome := RoomProbeDead
	client := &fakeRoomClient{
		probeFn: func(_ context.Context, _ string) RoomProbeOutcome {
			outcomeMu.Lock()
			defer outcomeMu.Unlock()
			return outcome
		},
	}
	setOutcome := func(o RoomProbeOutcome) {
		outcomeMu.Lock()
		outcome = o
		outcomeMu.Unlock()
	}

	pool, err := NewRoomPool(context.Background(), client, logger.NOP(), RoomPoolOptions{
		Size:              2,
		SlotSpacing:       time.Millisecond,
		ProbeInterval:     6 * time.Hour,
		ConfirmationDelay: 15 * time.Minute,
		MinProbeSpacing:   time.Minute,
		Now:               nowFn,
	})
	require.NoError(t, err)
	defer func() { _ = pool.Close() }()

	_, err = pool.SetCredentials(context.Background(), "remixsid=ok", false, true)
	require.NoError(t, err)

	// First dead probe flags confirmation_pending without evicting.
	pool.runHealthStep(context.Background())
	st := pool.Status()
	require.True(t, st.Slots[0].ConfirmationPending)
	require.Equal(t, "dead", st.Slots[0].LastProbeOutcome)
	require.Equal(t, "ROOMTOKEN_001", st.Slots[0].JoinToken)

	// Transient outcomes never evict.
	for _, transient := range []RoomProbeOutcome{RoomProbeRateLimited, RoomProbeCaptcha, RoomProbeNetwork, RoomProbeError} {
		advance(2 * time.Minute)
		setOutcome(transient)
		pool.runHealthStep(context.Background())
		st = pool.Status()
		require.Equal(t, "ROOMTOKEN_001", st.Slots[0].JoinToken)
		require.Equal(t, "ROOMTOKEN_002", st.Slots[1].JoinToken)
	}

	// Second dead probe after confirmation delay replaces ONLY slot 1.
	advance(20 * time.Minute)
	setOutcome(RoomProbeDead)
	pool.runHealthStep(context.Background())
	st = pool.Status()
	require.Equal(t, "ROOMTOKEN_003", st.Slots[0].JoinToken)
	require.Equal(t, "ROOMTOKEN_002", st.Slots[1].JoinToken)
	require.False(t, st.Slots[0].ConfirmationPending)
}

func TestDefaultRoomClientHTTPFlowAndNoSecretLeaks(t *testing.T) {
	const (
		secretCookie   = "remixsid=SECRET_COOKIE_XYZ_987"
		secretVKToken  = "SECRET_VK_BEARER_TOKEN_654"
		secretCallTok  = "SECRET_CALL_TOKEN_321"
		secretSessKey  = "SECRET_OK_SESSION_KEY_111"
		secretJoinTok  = "SECRET_JOIN_TOKEN_222"
		secretTurnCred = "SECRET_TURN_CRED_333"
	)

	var forceAuthExpired atomic.Bool
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			if forceAuthExpired.Load() {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"` + secretCookie + `"}`))
				return
			}
			_, _ = w.Write([]byte(`{"type":"okay","data":{"access_token":"` + secretVKToken + `"}}`))
		case "/method/calls.start":
			if forceAuthExpired.Load() {
				_, _ = w.Write([]byte(`{"error":{"error_code":5,"error_msg":"` + secretVKToken + `"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"response":{"call_id":"cid-1","join_link":"https://vk.com/call/join/` + secretJoinTok + `","ok_join_link":"ok-join-secret"}}`))
		case "/method/calls.getSettings":
			_, _ = w.Write([]byte(`{"response":{"settings":{"public_key":"PUBKEY"}}}`))
		case "/method/messages.getCallToken":
			_, _ = w.Write([]byte(`{"response":{"token":"` + secretCallTok + `","api_base_url":"` + srv.URL + `"}}`))
		case "/fb.do":
			_ = r.ParseForm()
			switch r.Form.Get("method") {
			case "auth.anonymLogin":
				_, _ = w.Write([]byte(`{"session_key":"` + secretSessKey + `"}`))
			case "vchat.joinConversationByLink":
				_, _ = w.Write([]byte(`{"endpoint":"wss://sfu.test/ws","wt_endpoint":"https://sfu.test/wt","turn_server":{"urls":["turn:1.2.3.4:3478"],"username":"u","credential":"` + secretTurnCred + `"}}`))
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	logCap := &captureLogger{}
	client := NewDefaultRoomClient(nil, nil, logCap)
	client.loginBaseURL = srv.URL
	client.apiBaseURL = srv.URL

	// Validate -> Create -> Join
	require.NoError(t, client.ValidateCredentials(context.Background(), secretCookie))
	created, err := client.CreateRoom(context.Background(), secretCookie, "")
	require.NoError(t, err)
	require.Equal(t, secretJoinTok, created.JoinToken)
	require.Equal(t, "wss://sfu.test/ws", created.WSEndpoint)
	require.Equal(t, "https://sfu.test/wt", created.WtEndpoint)

	joined, err := client.JoinRoom(context.Background(), secretCookie, created.OKJoinLink)
	require.NoError(t, err)
	require.Equal(t, "wss://sfu.test/ws", joined.WSEndpoint)

	// Run through RoomPool and trigger auth_expired; ensure zero secret leakage in logs and status errors.
	pool, err := NewRoomPool(context.Background(), client, logCap, RoomPoolOptions{
		Size:          1,
		ProbeInterval: -1,
	})
	require.NoError(t, err)
	defer func() { _ = pool.Close() }()
	client.apiBaseURL = srv.URL
	client.loginBaseURL = srv.URL

	forceAuthExpired.Store(true)
	status, err := pool.SetCredentials(context.Background(), secretCookie, true, true)
	require.ErrorIs(t, err, HC.ErrCallsAuthExpired)
	require.Equal(t, "auth_expired", status.AuthState)

	// Verify none of the secrets appear anywhere in logs or error fields.
	poolJSON, err := json.Marshal(status)
	require.NoError(t, err)
	combined := logCap.all() + "\n" + string(poolJSON) + "\n" + errString(err)
	for _, secret := range []string{secretCookie, secretVKToken, secretCallTok, secretSessKey, secretJoinTok, secretTurnCred} {
		require.NotContains(t, combined, secret, "secret leaked!")
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
