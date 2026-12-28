package hydractl

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"sync"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/option"
	"github.com/stretchr/testify/require"
)

type stubCallsPoolInbound struct {
	stubInbound
	mu           sync.Mutex
	status       HC.CallsRoomPoolStatus
	lastCookie   string
	lastValidate bool
	lastBoot     bool
	lastSlot     int
	setErr       error
	rotateErr    error
}

func (s *stubCallsPoolInbound) PoolStatus() HC.CallsRoomPoolStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *stubCallsPoolInbound) SetPoolCredentials(_ context.Context, cookieHeader string, validate bool, bootstrap bool) (HC.CallsRoomPoolStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastCookie = cookieHeader
	s.lastValidate = validate
	s.lastBoot = bootstrap
	if s.setErr != nil {
		return s.status, s.setErr
	}
	s.status.State = "ready"
	s.status.AuthState = "valid"
	s.status.ActiveCount = 4
	return s.status, nil
}

func (s *stubCallsPoolInbound) RotatePool(_ context.Context, slot int) (HC.CallsRoomPoolStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSlot = slot
	if s.rotateErr != nil {
		return s.status, s.rotateErr
	}
	return s.status, nil
}

func TestHydraCtlCallsPoolEndpoints(t *testing.T) {
	callsIn := &stubCallsPoolInbound{
		stubInbound: stubInbound{tag: "calls-in", typ: "call"},
		status: HC.CallsRoomPoolStatus{
			Tag:        "calls-in",
			State:      "unconfigured",
			AuthState:  "missing",
			PoolSize:   4,
			JoinLinks:  []string{},
			JoinTokens: []string{},
			Slots:      []HC.CallsRoomSlotStatus{},
		},
	}
	inbounds := map[string]adapter.Inbound{
		"calls-in": callsIn,
		"plain-in": &stubInbound{tag: "plain-in", typ: "vless"},
	}
	sockPath := filepath.Join(t.TempDir(), "core.sock")
	_, _, scope := startTestHydraCtl(t, sockPath, inbounds, nil)
	defer func() { _ = scope.Close() }()
	client := newUDSClient(sockPath)

	// GET /calls/pool without tag resolves single calls inbound.
	status, body := doJSON(t, client, "GET", "/calls/pool", nil)
	require.Equal(t, http.StatusOK, status)
	var poolResp HC.CallsRoomPoolStatus
	require.NoError(t, json.Unmarshal(body, &poolResp))
	require.Equal(t, "unconfigured", poolResp.State)

	// GET /calls/pool on non-calls inbound -> 400.
	status, _ = doJSON(t, client, "GET", "/calls/pool?tag=plain-in", nil)
	require.Equal(t, http.StatusBadRequest, status)

	// POST /calls/credentials rejects CRLF and missing payload.
	status, _ = doJSON(t, client, "POST", "/calls/credentials", map[string]any{})
	require.Equal(t, http.StatusBadRequest, status)
	status, _ = doJSON(t, client, "POST", "/calls/credentials", map[string]any{
		"cookie_header": "remixsid=abc\r\nX-Injected: 1",
	})
	require.Equal(t, http.StatusBadRequest, status)

	// POST /calls/credentials with structured cookies list.
	status, body = doJSON(t, client, "POST", "/calls/credentials", map[string]any{
		"cookies": []option.CallCookie{
			{Name: "remixsid", Value: "tok1"},
			{Name: "remixlang", Value: "0"},
		},
	})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "remixsid=tok1; remixlang=0", callsIn.lastCookie)
	require.True(t, callsIn.lastValidate)
	require.True(t, callsIn.lastBoot)
	require.NoError(t, json.Unmarshal(body, &poolResp))
	require.Equal(t, "ready", poolResp.State)

	// POST /calls/credentials auth_expired -> 401 with auth_state.
	callsIn.setErr = HC.ErrCallsAuthExpired
	status, body = doJSON(t, client, "POST", "/calls/credentials", map[string]any{
		"cookie_header": "remixsid=expired",
	})
	require.Equal(t, http.StatusUnauthorized, status)
	var errMap map[string]string
	require.NoError(t, json.Unmarshal(body, &errMap))
	require.Equal(t, "auth_expired", errMap["auth_state"])
	callsIn.setErr = nil

	// POST /calls/rotate single slot, busy -> 409, invalid slot -> 400.
	status, _ = doJSON(t, client, "POST", "/calls/rotate", map[string]any{"slot": 2})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, 2, callsIn.lastSlot)

	callsIn.rotateErr = HC.ErrCallsPoolBusy
	status, _ = doJSON(t, client, "POST", "/calls/rotate", map[string]any{"slot": 0})
	require.Equal(t, http.StatusConflict, status)

	callsIn.rotateErr = HC.ErrCallsInvalidSlot
	status, _ = doJSON(t, client, "POST", "/calls/rotate", map[string]any{"slot": 99})
	require.Equal(t, http.StatusBadRequest, status)
}
