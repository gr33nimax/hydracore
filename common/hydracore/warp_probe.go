package hydracore

import (
	"context"
	"errors"
)

var (
	ErrWarpProbeBusy           = errors.New("warp probe already in progress")
	ErrWarpProbeInvalidRequest = errors.New("invalid warp probe request")
)

type WarpProbeRequest struct {
	Mode        string   `json:"mode,omitempty"`
	IPv6        bool     `json:"ipv6,omitempty"`
	Endpoints   []string `json:"endpoints,omitempty"`
	Targets     []string `json:"targets,omitempty"`
	Ports       []uint16 `json:"ports,omitempty"`
	SNI         string   `json:"sni,omitempty"`
	MaxTargets  int      `json:"max_targets,omitempty"`
	Concurrency int      `json:"concurrency,omitempty"`
	TimeoutMs   int      `json:"timeout_ms,omitempty"`
	Attempts    int      `json:"attempts,omitempty"`
	Pings       int      `json:"pings,omitempty"`
	MasqueTag   string   `json:"masque_tag,omitempty"`
}

type WarpProbeEndpoint struct {
	Address     string  `json:"address"`
	Port        uint16  `json:"port"`
	Endpoint    string  `json:"endpoint"`
	HandshakeMs float64 `json:"handshake_ms"`
	RTTMs       float64 `json:"rtt_ms"`
	LossPercent int     `json:"loss_percent"`
}

type WarpProbeResponse struct {
	Mode       string              `json:"mode"`
	Probed     int                 `json:"probed"`
	Working    int                 `json:"working"`
	DurationMs int64               `json:"duration_ms"`
	Results    []WarpProbeEndpoint `json:"results"`
}

type WarpProber interface {
	Probe(ctx context.Context, req WarpProbeRequest) (*WarpProbeResponse, error)
}
