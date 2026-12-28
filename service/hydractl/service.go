package hydractl

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	boxService "github.com/sagernet/sing-box/adapter/service"
	"github.com/sagernet/sing-box/common/hydracore"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service"
)

const (
	DefaultSocketPath            = "/run/hydra/core.sock"
	DefaultSocketMode os.FileMode = 0o660
	maxBodyBytes                 = 4 * 1024 * 1024
)

func RegisterService(registry *boxService.Registry) {
	boxService.Register[option.HydraCtlServiceOptions](registry, C.TypeHydraCtl, NewService)
}

type Service struct {
	boxService.Adapter
	ctx         context.Context
	logger      log.ContextLogger
	createdAt   time.Time
	socketPath  string
	socketMode  os.FileMode
	router      adapter.Router
	inbounds    adapter.InboundManager
	endpoints   adapter.EndpointManager
	tracker     *Tracker
	warpProber  hydracore.WarpProber
	warpProbeMu sync.Mutex
	httpServer  *http.Server
	listener    net.Listener
}

func parseSocketMode(raw string) (os.FileMode, error) {
	if raw == "" {
		return DefaultSocketMode, nil
	}
	parsed, err := strconv.ParseUint(raw, 8, 32)
	if err != nil || parsed > 0o777 {
		return 0, E.New("invalid socket_mode (expected octal 0000..0777): ", raw)
	}
	return os.FileMode(parsed), nil
}

func NewService(ctx context.Context, logger log.ContextLogger, tag string, options option.HydraCtlServiceOptions) (adapter.Service, error) {
	socketPath := options.ListenUnix
	if socketPath == "" {
		socketPath = DefaultSocketPath
	}
	socketMode, err := parseSocketMode(options.SocketMode)
	if err != nil {
		return nil, err
	}
	s := &Service{
		Adapter:    boxService.NewAdapter(C.TypeHydraCtl, tag),
		ctx:        ctx,
		logger:     logger,
		createdAt:  time.Now(),
		socketPath: socketPath,
		socketMode: socketMode,
		router:     service.FromContext[adapter.Router](ctx),
		inbounds:   service.FromContext[adapter.InboundManager](ctx),
		endpoints:  service.FromContext[adapter.EndpointManager](ctx),
		tracker:    NewTracker(),
		warpProber: newDefaultWarpProber(ctx, logger),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /stats", s.handleStats)
	mux.HandleFunc("GET /sessions", s.handleSessions)
	mux.HandleFunc("POST /sessions/kick", s.handleSessionsKick)
	mux.HandleFunc("DELETE /sessions/{id}", s.handleSessionDelete)
	mux.HandleFunc("POST /users/sync", s.handleUsersSync)
	mux.HandleFunc("GET /calls/pool", s.handleCallsPool)
	mux.HandleFunc("POST /calls/credentials", s.handleCallsCredentials)
	mux.HandleFunc("POST /calls/rotate", s.handleCallsRotate)
	mux.HandleFunc("POST /warp/probe", s.handleWarpProbe)
	s.httpServer = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

func (s *Service) Tracker() *Tracker {
	return s.tracker
}

func (s *Service) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	switch stage {
	case adapter.StartStateInitialize:
		if s.router != nil {
			s.router.AppendTracker(s.tracker)
		}
	case adapter.StartStateStart:
		if err := os.MkdirAll(filepath.Dir(s.socketPath), 0o755); err != nil {
			return E.Cause(err, "create hydractl socket directory")
		}
		if info, err := os.Lstat(s.socketPath); err == nil {
			if info.Mode()&os.ModeSocket == 0 {
				return E.New("refusing to overwrite non-socket path: ", s.socketPath)
			}
			if removeErr := os.Remove(s.socketPath); removeErr != nil {
				return E.Cause(removeErr, "remove stale hydractl socket")
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return E.Cause(err, "stat hydractl socket")
		}
		ln, err := net.Listen("unix", s.socketPath)
		if err != nil {
			return E.Cause(err, "listen hydractl unix socket ", s.socketPath)
		}
		if err = os.Chmod(s.socketPath, s.socketMode); err != nil {
			_ = ln.Close()
			_ = os.Remove(s.socketPath)
			return E.Cause(err, "chmod hydractl socket")
		}
		s.listener = ln
		s.logger.Notice("hydractl listening at unix://", s.socketPath)
		go func() {
			if serveErr := s.httpServer.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				s.logger.Error(E.Cause(serveErr, "hydractl server error"))
			}
		}()
		scope.Add(func() error {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = s.httpServer.Shutdown(shutdownCtx)
			_ = s.httpServer.Close()
			_ = ln.Close()
			if err := os.Remove(s.socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			return nil
		})
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

type healthResponse struct {
	Status         string                    `json:"status"`
	Version        string                    `json:"version"`
	UptimeSec      int64                     `json:"uptime_sec"`
	Contract       hydracore.ProductContract `json:"contract"`
	Inbounds       []string                  `json:"inbounds"`
	Endpoints      []string                  `json:"endpoints"`
	ActiveSessions int                       `json:"active_sessions"`
}

func (s *Service) handleHealth(w http.ResponseWriter, _ *http.Request) {
	inbounds := []string{}
	if s.inbounds != nil {
		for _, in := range s.inbounds.Inbounds() {
			inbounds = append(inbounds, in.Tag())
		}
	}
	slices.Sort(inbounds)
	endpoints := []string{}
	if s.endpoints != nil {
		for _, ep := range s.endpoints.Endpoints() {
			endpoints = append(endpoints, ep.Tag())
		}
	}
	slices.Sort(endpoints)
	writeJSON(w, http.StatusOK, healthResponse{
		Status:         "ok",
		Version:        C.Version,
		UptimeSec:      int64(time.Since(s.createdAt).Seconds()),
		Contract:       hydracore.Contract(),
		Inbounds:       inbounds,
		Endpoints:      endpoints,
		ActiveSessions: s.tracker.ActiveCount(),
	})
}

func (s *Service) handleStats(w http.ResponseWriter, r *http.Request) {
	rawReset := r.URL.Query().Get("reset")
	reset := rawReset == "1" || rawReset == "true"
	writeJSON(w, http.StatusOK, s.tracker.Stats(reset))
}

func (s *Service) handleSessions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sessions := s.tracker.Sessions(q.Get("user"), q.Get("inbound"))
	writeJSON(w, http.StatusOK, map[string]any{
		"sessions": sessions,
	})
}

func (s *Service) handleSessionsKick(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var filter KickFilter
	if err := json.NewDecoder(r.Body).Decode(&filter); err != nil {
		writeError(w, http.StatusBadRequest, "invalid kick request: "+err.Error())
		return
	}
	if !filter.All && len(filter.IDs) == 0 && filter.User == "" && filter.Inbound == "" {
		writeError(w, http.StatusBadRequest, "kick filter must specify ids, user, inbound, or all=true")
		return
	}
	kicked := s.tracker.Kick(filter)
	writeJSON(w, http.StatusOK, map[string]int{"kicked": kicked})
}

func (s *Service) handleSessionDelete(w http.ResponseWriter, r *http.Request) {
	rawID := r.PathValue("id")
	id, err := strconv.ParseUint(rawID, 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, "invalid session id")
		return
	}
	kicked := s.tracker.Kick(KickFilter{IDs: []uint64{id}})
	if kicked == 0 {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"kicked": kicked})
}

func (s *Service) handleUsersSync(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req usersSyncRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid users sync request: "+err.Error())
		return
	}
	resp, syncErr := s.syncTarget(r.Context(), req)
	if syncErr != nil {
		writeError(w, syncErr.status, syncErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
