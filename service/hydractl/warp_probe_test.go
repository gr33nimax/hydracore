package hydractl

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"sync"
	"testing"

	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/stretchr/testify/require"
)

type stubWarpProber struct {
	mu      sync.Mutex
	lastReq HC.WarpProbeRequest
	resp    *HC.WarpProbeResponse
	err     error
	blockCh chan struct{}
	enterCh chan struct{}
}

func (s *stubWarpProber) Probe(ctx context.Context, req HC.WarpProbeRequest) (*HC.WarpProbeResponse, error) {
	s.mu.Lock()
	s.lastReq = req
	blockCh := s.blockCh
	enterCh := s.enterCh
	resp := s.resp
	err := s.err
	s.mu.Unlock()
	if enterCh != nil {
		close(enterCh)
	}
	if blockCh != nil {
		select {
		case <-blockCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return resp, err
}

func TestHydraCtlWarpProbeEndpoint(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "core.sock")
	svc, _, scope := startTestHydraCtl(t, sockPath, nil, nil)
	defer func() { _ = scope.Close() }()
	client := newUDSClient(sockPath)

	// 501 when prober is nil.
	svc.warpProber = nil
	status, _ := doJSON(t, client, "POST", "/warp/probe", nil)
	require.Equal(t, http.StatusNotImplemented, status)

	prober := &stubWarpProber{
		resp: &HC.WarpProbeResponse{
			Mode:    "masque",
			Probed:  14,
			Working: 1,
			Results: []HC.WarpProbeEndpoint{{Address: "162.159.198.1", Port: 443, Endpoint: "162.159.198.1:443", RTTMs: 12.5}},
		},
	}
	svc.warpProber = prober

	// Empty body allowed (defaults to masque v4).
	status, body := doJSON(t, client, "POST", "/warp/probe", nil)
	require.Equal(t, http.StatusOK, status)
	var resp HC.WarpProbeResponse
	require.NoError(t, json.Unmarshal(body, &resp))
	require.Equal(t, 1, resp.Working)

	// Explicit request fields forwarded.
	status, _ = doJSON(t, client, "POST", "/warp/probe", map[string]any{
		"mode":        "wireguard",
		"max_targets": 8,
		"endpoints":   []string{"162.159.192.1:2408"},
	})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "wireguard", prober.lastReq.Mode)
	require.Equal(t, 8, prober.lastReq.MaxTargets)

	// Concurrent probe returns 409 Conflict.
	prober.enterCh = make(chan struct{})
	prober.blockCh = make(chan struct{})
	done := make(chan int, 1)
	go func() {
		st, _ := doJSON(t, client, "POST", "/warp/probe", map[string]any{"mode": "masque"})
		done <- st
	}()
	<-prober.enterCh
	status, _ = doJSON(t, client, "POST", "/warp/probe", map[string]any{"mode": "masque"})
	require.Equal(t, http.StatusConflict, status)
	close(prober.blockCh)
	require.Equal(t, http.StatusOK, <-done)
}
