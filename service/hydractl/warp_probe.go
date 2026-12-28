package hydractl

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	HC "github.com/sagernet/sing-box/common/hydracore"
)

func (s *Service) handleWarpProbe(w http.ResponseWriter, r *http.Request) {
	if s.warpProber == nil {
		writeError(w, http.StatusNotImplemented, "warp prober is not included in this build")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req HC.WarpProbeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid warp probe request: "+err.Error())
		return
	}
	if !s.warpProbeMu.TryLock() {
		writeError(w, http.StatusConflict, HC.ErrWarpProbeBusy.Error())
		return
	}
	defer s.warpProbeMu.Unlock()

	resp, err := s.warpProber.Probe(r.Context(), req)
	if err != nil {
		if errors.Is(err, HC.ErrWarpProbeBusy) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if errors.Is(err, HC.ErrWarpProbeInvalidRequest) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
