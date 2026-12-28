package probe

import (
	"fmt"
	"math/rand"
	"net/netip"
	"strings"

	HC "github.com/sagernet/sing-box/common/hydracore"
)

const (
	ModeMasque    = "masque"
	ModeMasqueH2  = "masque_h2"
	ModeWireGuard = "wireguard"

	maxProbeTargetsHard = 256
	maxProbeConcurrency = 32
	minTargetBitsV4     = 20
)

var (
	masquePoolsV4 = []netip.Prefix{
		netip.MustParsePrefix("162.159.198.1/32"),
		netip.MustParsePrefix("162.159.198.2/32"),
	}
	masquePoolsV6 = []netip.Prefix{
		netip.MustParsePrefix("2606:4700:103::1/128"),
		netip.MustParsePrefix("2606:4700:103::2/128"),
		netip.MustParsePrefix("2606:4700:104::1/128"),
		netip.MustParsePrefix("2606:4700:104::2/128"),
	}
	masqueH2PoolsV4 = []netip.Prefix{
		netip.MustParsePrefix("162.159.198.0/24"),
		netip.MustParsePrefix("162.159.199.0/24"),
	}
	masqueH2PoolsV6 = []netip.Prefix{
		netip.MustParsePrefix("2606:4700:103::/48"),
		netip.MustParsePrefix("2606:4700:104::/48"),
	}
	wireguardPoolsV4 = []netip.Prefix{
		netip.MustParsePrefix("8.6.112.0/24"),
		netip.MustParsePrefix("8.34.70.0/24"),
		netip.MustParsePrefix("8.34.146.0/24"),
		netip.MustParsePrefix("8.35.211.0/24"),
		netip.MustParsePrefix("8.39.125.0/24"),
		netip.MustParsePrefix("8.39.204.0/24"),
		netip.MustParsePrefix("8.39.214.0/24"),
		netip.MustParsePrefix("8.47.69.0/24"),
		netip.MustParsePrefix("162.159.192.0/24"),
		netip.MustParsePrefix("162.159.195.0/24"),
		netip.MustParsePrefix("188.114.96.0/24"),
		netip.MustParsePrefix("188.114.97.0/24"),
		netip.MustParsePrefix("188.114.98.0/24"),
		netip.MustParsePrefix("188.114.99.0/24"),
	}
	wireguardPoolsV6 = []netip.Prefix{
		netip.MustParsePrefix("2606:4700:d0::/48"),
		netip.MustParsePrefix("2606:4700:d1::/48"),
	}

	masquePorts    = []uint16{443, 500, 1701, 4500, 4443, 8443, 8095}
	masqueH2Ports  = []uint16{443, 8443, 4443}
	wireguardPorts = []uint16{2408, 500, 1701, 4500}
)

type normalizedRequest struct {
	mode        string
	ipv6        bool
	sni         string
	maxTargets  int
	concurrency int
	timeoutMs   int
	attempts    int
	pings       int
	masqueTag   string
}

func normalizeMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", ModeMasque:
		return ModeMasque, nil
	case ModeMasqueH2:
		return ModeMasqueH2, nil
	case ModeWireGuard:
		return ModeWireGuard, nil
	default:
		return "", fmt.Errorf("%w: unsupported warp probe mode %q (expected masque, masque_h2, or wireguard)", HC.ErrWarpProbeInvalidRequest, raw)
	}
}

func normalizeRequest(req HC.WarpProbeRequest) (normalizedRequest, error) {
	mode, err := normalizeMode(req.Mode)
	if err != nil {
		return normalizedRequest{}, err
	}
	maxTargets := req.MaxTargets
	if maxTargets <= 0 {
		switch mode {
		case ModeMasque:
			if req.IPv6 {
				maxTargets = 28
			} else {
				maxTargets = 14
			}
		default:
			maxTargets = 32
		}
	}
	if maxTargets > maxProbeTargetsHard {
		maxTargets = maxProbeTargetsHard
	}

	concurrency := req.Concurrency
	if concurrency <= 0 {
		concurrency = 8
	}
	if concurrency > maxProbeConcurrency {
		concurrency = maxProbeConcurrency
	}

	timeoutMs := req.TimeoutMs
	if timeoutMs <= 0 {
		if mode == ModeWireGuard {
			timeoutMs = 2000
		} else {
			timeoutMs = 3000
		}
	}
	if timeoutMs < 500 {
		timeoutMs = 500
	}
	if timeoutMs > 10000 {
		timeoutMs = 10000
	}

	attempts := req.Attempts
	if attempts <= 0 {
		attempts = 2
	}
	if attempts > 3 {
		attempts = 3
	}

	pings := req.Pings
	if pings <= 0 {
		pings = 3
	}
	if pings > 5 {
		pings = 5
	}

	return normalizedRequest{
		mode:        mode,
		ipv6:        req.IPv6,
		sni:         strings.TrimSpace(req.SNI),
		maxTargets:  maxTargets,
		concurrency: concurrency,
		timeoutMs:   timeoutMs,
		attempts:    attempts,
		pings:       pings,
		masqueTag:   strings.TrimSpace(req.MasqueTag),
	}, nil
}

func defaultPools(mode string, ipv6 bool) ([]netip.Prefix, []uint16) {
	switch mode {
	case ModeMasqueH2:
		if ipv6 {
			return masqueH2PoolsV6, masqueH2Ports
		}
		return masqueH2PoolsV4, masqueH2Ports
	case ModeWireGuard:
		if ipv6 {
			return wireguardPoolsV6, wireguardPorts
		}
		return wireguardPoolsV4, wireguardPorts
	default:
		if ipv6 {
			return masquePoolsV6, masquePorts
		}
		return masquePoolsV4, masquePorts
	}
}

func parseTargetPrefixes(targets []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(targets))
	for _, raw := range targets {
		field := strings.TrimSpace(raw)
		if field == "" {
			continue
		}
		var prefix netip.Prefix
		if addr, err := netip.ParseAddr(field); err == nil {
			unmapped := addr.Unmap()
			prefix = netip.PrefixFrom(unmapped, unmapped.BitLen())
		} else {
			p, pErr := netip.ParsePrefix(field)
			if pErr != nil {
				return nil, fmt.Errorf("%w: invalid target %q (expected IP or CIDR)", HC.ErrWarpProbeInvalidRequest, raw)
			}
			if p.Addr().Is4() && p.Bits() < minTargetBitsV4 {
				return nil, fmt.Errorf("%w: target prefix %s is too wide (use /%d or narrower)", HC.ErrWarpProbeInvalidRequest, field, minTargetBitsV4)
			}
			prefix = p.Masked()
		}
		if len(out) > 0 && out[0].Addr().Is4() != prefix.Addr().Is4() {
			return nil, fmt.Errorf("%w: targets mix IPv4 and IPv6 addresses", HC.ErrWarpProbeInvalidRequest)
		}
		out = append(out, prefix)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: targets list is empty", HC.ErrWarpProbeInvalidRequest)
	}
	return out, nil
}

func expandPrefix(p netip.Prefix, limit int) []netip.Addr {
	p = p.Masked()
	if p.IsSingleIP() {
		return []netip.Addr{p.Addr()}
	}
	if p.Addr().Is4() {
		var ips []netip.Addr
		for a := p.Addr(); p.Contains(a); a = a.Next() {
			ips = append(ips, a)
			if len(ips) >= 4096 {
				break
			}
		}
		if limit > 0 && limit < len(ips) {
			rand.Shuffle(len(ips), func(i, j int) { ips[i], ips[j] = ips[j], ips[i] })
			return ips[:limit]
		}
		return ips
	}
	count := limit
	if count <= 0 || count > 64 {
		count = 64
	}
	base := p.Addr().As16()
	start := (p.Bits() + 7) / 8
	if start < 8 {
		start = 8
	}
	if start >= 16 {
		return []netip.Addr{p.Addr()}
	}
	ips := make([]netip.Addr, 0, count)
	for i := 0; i < count; i++ {
		a := base
		for b := start; b < 16; b++ {
			a[b] = byte(rand.Intn(256))
		}
		ips = append(ips, netip.AddrFrom16(a))
	}
	return ips
}

func ExpandCandidates(req HC.WarpProbeRequest) ([]netip.AddrPort, error) {
	norm, err := normalizeRequest(req)
	if err != nil {
		return nil, err
	}

	seen := make(map[netip.AddrPort]struct{})
	var candidates []netip.AddrPort
	add := func(ap netip.AddrPort) {
		normAP := netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
		if _, exists := seen[normAP]; exists {
			return
		}
		seen[normAP] = struct{}{}
		candidates = append(candidates, normAP)
	}

	if len(req.Endpoints) > 0 {
		for _, raw := range req.Endpoints {
			ap, parseErr := netip.ParseAddrPort(strings.TrimSpace(raw))
			if parseErr != nil || ap.Port() == 0 {
				return nil, fmt.Errorf("%w: invalid endpoint %q (expected ip:port)", HC.ErrWarpProbeInvalidRequest, raw)
			}
			add(ap)
		}
		if len(candidates) > norm.maxTargets {
			candidates = candidates[:norm.maxTargets]
		}
		return candidates, nil
	}

	pools, ports := defaultPools(norm.mode, norm.ipv6)
	if len(req.Targets) > 0 {
		pools, err = parseTargetPrefixes(req.Targets)
		if err != nil {
			return nil, err
		}
	}
	if len(req.Ports) > 0 {
		ports = make([]uint16, 0, len(req.Ports))
		for _, p := range req.Ports {
			if p == 0 {
				return nil, fmt.Errorf("%w: invalid port 0", HC.ErrWarpProbeInvalidRequest)
			}
			ports = append(ports, p)
		}
	}

	perPool := 1
	if len(pools) > 0 && len(ports) > 0 {
		targetIPs := (norm.maxTargets + len(ports) - 1) / len(ports)
		if targetIPs > len(pools) {
			perPool = (targetIPs + len(pools) - 1) / len(pools)
		}
		if perPool < 4 && (norm.mode == ModeMasqueH2 || norm.mode == ModeWireGuard) && len(req.Targets) == 0 {
			perPool = 4
		}
		if len(pools) == 1 && norm.maxTargets > perPool {
			perPool = norm.maxTargets
		}
	}

	// Preserve deterministic order for explicit single-IP pools (e.g., MASQUE QUIC v4/v6),
	// and sample across subnets for wide /24 or /48 pools.
	allSingle := true
	for _, p := range pools {
		if !p.IsSingleIP() {
			allSingle = false
			break
		}
	}
	if allSingle {
		for _, p := range pools {
			for _, port := range ports {
				add(netip.AddrPortFrom(p.Addr(), port))
			}
		}
	} else {
		ips := make([]netip.Addr, 0, len(pools)*perPool)
		for _, p := range pools {
			ips = append(ips, expandPrefix(p, perPool)...)
		}
		for _, ip := range ips {
			for _, port := range ports {
				add(netip.AddrPortFrom(ip, port))
			}
		}
		if len(candidates) > norm.maxTargets {
			rand.Shuffle(len(candidates), func(i, j int) {
				candidates[i], candidates[j] = candidates[j], candidates[i]
			})
			candidates = candidates[:norm.maxTargets]
		}
		return candidates, nil
	}
	if len(candidates) > norm.maxTargets {
		candidates = candidates[:norm.maxTargets]
	}
	return candidates, nil
}
