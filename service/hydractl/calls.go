package hydractl

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
)

type callsCredentialsRequest struct {
	Tag          string              `json:"tag"`
	Cookies      []option.CallCookie `json:"cookies"`
	CookieHeader string              `json:"cookie_header"`
	Validate     *bool               `json:"validate,omitempty"`
	Bootstrap    *bool               `json:"bootstrap,omitempty"`
}

type callsRotateRequest struct {
	Tag  string `json:"tag"`
	Slot int    `json:"slot"`
}

func (s *Service) resolveCallsPool(tag string) (HC.CallsPoolManager, int, error) {
	if s.inbounds == nil {
		return nil, http.StatusNotFound, E.New("calls inbound not found")
	}
	if tag != "" {
		inbound, found := s.inbounds.Get(tag)
		if !found {
			return nil, http.StatusNotFound, E.New("inbound not found: ", tag)
		}
		mgr, ok := inbound.(HC.CallsPoolManager)
		if !ok {
			return nil, http.StatusBadRequest, E.New("inbound does not support vk calls room pool: ", tag)
		}
		return mgr, 0, nil
	}
	var matched HC.CallsPoolManager
	count := 0
	for _, inbound := range s.inbounds.Inbounds() {
		mgr, ok := inbound.(HC.CallsPoolManager)
		if !ok {
			continue
		}
		matched = mgr
		count++
	}
	switch count {
	case 0:
		return nil, http.StatusNotFound, E.New("no vk calls room pool inbound configured")
	case 1:
		return matched, 0, nil
	default:
		return nil, http.StatusBadRequest, E.New("multiple calls inbounds configured; specify tag")
	}
}

func writeCallsPoolError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, HC.ErrCallsAuthExpired):
		writeJSON(w, http.StatusUnauthorized, map[string]string{
			"error":      err.Error(),
			"auth_state": "auth_expired",
		})
	case errors.Is(err, HC.ErrCallsFloodControl):
		writeError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, HC.ErrCallsCaptchaRequired):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, HC.ErrCallsPoolBusy):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, HC.ErrCallsCredentialsMissing), errors.Is(err, HC.ErrCallsInvalidSlot):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusBadGateway, err.Error())
	}
}

func (s *Service) handleCallsPool(w http.ResponseWriter, r *http.Request) {
	mgr, status, err := s.resolveCallsPool(r.URL.Query().Get("tag"))
	if err != nil {
		writeError(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, mgr.PoolStatus())
}

func (s *Service) handleCallsCredentials(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req callsCredentialsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid calls credentials request: "+err.Error())
		return
	}
	mgr, status, err := s.resolveCallsPool(req.Tag)
	if err != nil {
		writeError(w, status, err.Error())
		return
	}
	cookieHeader := strings.TrimSpace(req.CookieHeader)
	if cookieHeader == "" && len(req.Cookies) > 0 {
		cookieHeader = option.CallCookieList(req.Cookies).Header()
	}
	if cookieHeader == "" {
		writeError(w, http.StatusBadRequest, "missing cookies or cookie_header")
		return
	}
	if strings.ContainsAny(cookieHeader, "\r\n\x00") {
		writeError(w, http.StatusBadRequest, "cookie header contains invalid control characters")
		return
	}
	validate := req.Validate == nil || *req.Validate
	bootstrap := req.Bootstrap == nil || *req.Bootstrap
	poolStatus, err := mgr.SetPoolCredentials(r.Context(), cookieHeader, validate, bootstrap)
	if err != nil {
		writeCallsPoolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, poolStatus)
}

func (s *Service) handleCallsRotate(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req callsRotateRequest
	if r.ContentLength > 0 {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid calls rotate request: "+err.Error())
			return
		}
	}
	mgr, status, err := s.resolveCallsPool(req.Tag)
	if err != nil {
		writeError(w, status, err.Error())
		return
	}
	poolStatus, err := mgr.RotatePool(r.Context(), req.Slot)
	if err != nil {
		writeCallsPoolError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, poolStatus)
}
