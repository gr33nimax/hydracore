package probe

import (
	"context"
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/quic-go"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/cloudflare"
	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/masque"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"
)

type masqueAccount struct {
	privateKey    *ecdsa.PrivateKey
	peerPublicKey *ecdsa.PublicKey
	cert          [][]byte
	ipv4          netip.Addr
	ipv6          netip.Addr
}

type wgAccount struct {
	staticPriv    [32]byte
	peerStaticPub [32]byte
}

type directDialer struct{}

func (directDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, network, destination.String())
}

func (directDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	var lc net.ListenConfig
	network := "udp"
	if destination.IsIPv4() {
		network = "udp4"
	} else if destination.IsIPv6() {
		network = "udp6"
	}
	return lc.ListenPacket(ctx, network, "")
}

type cachedMASQUEConfigJSON struct {
	PrivateKey     string `json:"private_key"`
	EndpointPubKey string `json:"endpoint_pub_key"`
	IPv4           string `json:"ipv4"`
	IPv6           string `json:"ipv6"`
}

type connectMASQUEFunc func(
	ctx context.Context,
	dialer N.Dialer,
	tlsConfig aTLS.Config,
	quicConfig *quic.Config,
	connectURI string,
	endpoint net.Addr,
	useHTTP2 bool,
) (io.Closer, masque.IpConn, *http.Response, error)

type Prober struct {
	cacheFile adapter.CacheFile
	logger    log.ContextLogger

	mu          sync.Mutex
	masqueCreds *masqueAccount
	wgCreds     *wgAccount

	ensureMasqueAccount func(ctx context.Context, masqueTag string) (*masqueAccount, error)
	ensureWGAccount     func(ctx context.Context) (*wgAccount, error)
	connectMASQUE       connectMASQUEFunc
	probeWG             func(ctx context.Context, endpoint netip.AddrPort, acct *wgAccount, attempts int, timeout time.Duration) (HC.WarpProbeEndpoint, bool)
}

func NewProber(cacheFile adapter.CacheFile, logger log.ContextLogger) *Prober {
	if logger == nil {
		logger = log.NewNOPFactory().NewLogger("warp-probe")
	}
	p := &Prober{
		cacheFile: cacheFile,
		logger:    logger,
	}
	p.ensureMasqueAccount = p.defaultEnsureMasqueAccount
	p.ensureWGAccount = p.defaultEnsureWGAccount
	p.connectMASQUE = func(ctx context.Context, dialer N.Dialer, tlsConfig aTLS.Config, quicConfig *quic.Config, connectURI string, endpoint net.Addr, useHTTP2 bool) (io.Closer, masque.IpConn, *http.Response, error) {
		return masque.ConnectTunnel(ctx, dialer, tlsConfig, quicConfig, connectURI, endpoint, useHTTP2, nil)
	}
	p.probeWG = func(ctx context.Context, endpoint netip.AddrPort, acct *wgAccount, attempts int, timeout time.Duration) (HC.WarpProbeEndpoint, bool) {
		return probeWireGuardEndpoint(ctx, endpoint, acct.staticPriv, acct.peerStaticPub, attempts, timeout)
	}
	return p
}

func parseMasqueAccount(privateKeyB64, peerPubPEM, ipv4Str, ipv6Str string) (*masqueAccount, error) {
	privDER, err := base64.StdEncoding.DecodeString(privateKeyB64)
	if err != nil {
		return nil, fmt.Errorf("decode masque private key: %w", err)
	}
	privKey, err := x509.ParseECPrivateKey(privDER)
	if err != nil {
		return nil, fmt.Errorf("parse masque private key: %w", err)
	}
	block, _ := pem.Decode([]byte(peerPubPEM))
	if block == nil {
		return nil, errors.New("decode masque peer public key PEM failed")
	}
	parsedPub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse masque peer public key: %w", err)
	}
	peerPub, ok := parsedPub.(*ecdsa.PublicKey)
	if !ok {
		return nil, errors.New("masque peer public key is not ECDSA")
	}
	cert, err := masque.GenerateCert(privKey, &privKey.PublicKey)
	if err != nil {
		return nil, fmt.Errorf("generate masque client cert: %w", err)
	}
	var v4, v6 netip.Addr
	if ipv4Str != "" {
		v4, _ = netip.ParseAddr(ipv4Str)
	}
	if ipv6Str != "" {
		v6, _ = netip.ParseAddr(ipv6Str)
	}
	if !v4.IsValid() && !v6.IsValid() {
		return nil, errors.New("masque account has no assigned tunnel IP")
	}
	return &masqueAccount{
		privateKey:    privKey,
		peerPublicKey: peerPub,
		cert:          cert,
		ipv4:          v4,
		ipv6:          v6,
	}, nil
}

func (p *Prober) defaultEnsureMasqueAccount(ctx context.Context, masqueTag string) (*masqueAccount, error) {
	if masqueTag != "" && p.cacheFile != nil && p.cacheFile.StoreMASQUEConfig() {
		if saved := p.cacheFile.LoadMASQUEConfig(masqueTag); saved != nil {
			var cfg cachedMASQUEConfigJSON
			if err := json.Unmarshal(saved.Content, &cfg); err == nil {
				if acct, parseErr := parseMasqueAccount(cfg.PrivateKey, cfg.EndpointPubKey, cfg.IPv4, cfg.IPv6); parseErr == nil {
					return acct, nil
				}
			}
		}
	}
	p.mu.Lock()
	if p.masqueCreds != nil {
		acct := p.masqueCreds
		p.mu.Unlock()
		return acct, nil
	}
	p.mu.Unlock()

	wgPubB64, err := masque.GenerateRandomWgPubkey()
	if err != nil {
		return nil, err
	}
	api := cloudflare.NewCloudflareApi()
	profile, err := api.CreateProfile(ctx, wgPubB64)
	if err != nil {
		return nil, fmt.Errorf("register cloudflare warp device: %w", err)
	}
	privDER, pubDER, err := masque.GenerateEcKeyPair()
	if err != nil {
		return nil, fmt.Errorf("generate masque key pair: %w", err)
	}
	updated, err := api.EnrollKey(ctx, profile.Token, profile.ID, cloudflare.KeyTypeMasque, cloudflare.TunTypeMasque, base64.StdEncoding.EncodeToString(pubDER))
	if err != nil {
		return nil, fmt.Errorf("enroll masque key: %w", err)
	}
	if len(updated.Config.Peers) == 0 {
		return nil, errors.New("cloudflare returned empty MASQUE peers")
	}
	acct, err := parseMasqueAccount(
		base64.StdEncoding.EncodeToString(privDER),
		updated.Config.Peers[0].PublicKey,
		updated.Config.Interface.Addresses.V4,
		updated.Config.Interface.Addresses.V6,
	)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.masqueCreds = acct
	p.mu.Unlock()
	return acct, nil
}

func (p *Prober) defaultEnsureWGAccount(ctx context.Context) (*wgAccount, error) {
	p.mu.Lock()
	if p.wgCreds != nil {
		acct := p.wgCreds
		p.mu.Unlock()
		return acct, nil
	}
	p.mu.Unlock()

	priv, pub, err := generateWGKeyPair()
	if err != nil {
		return nil, err
	}
	api := cloudflare.NewCloudflareApi()
	profile, err := api.CreateProfile(ctx, base64.StdEncoding.EncodeToString(pub[:]))
	if err != nil {
		return nil, fmt.Errorf("register cloudflare warp wireguard device: %w", err)
	}
	peerPubB64 := defaultCloudflareWGPubKey
	if len(profile.Config.Peers) > 0 && profile.Config.Peers[0].PublicKey != "" {
		peerPubB64 = profile.Config.Peers[0].PublicKey
	}
	rawPeerPub, err := base64.StdEncoding.DecodeString(peerPubB64)
	if err != nil {
		return nil, err
	}
	peerPub, err := validateWGKeyBytes(rawPeerPub)
	if err != nil {
		return nil, err
	}
	acct := &wgAccount{
		staticPriv:    priv,
		peerStaticPub: peerPub,
	}
	p.mu.Lock()
	p.wgCreds = acct
	p.mu.Unlock()
	return acct, nil
}

func (p *Prober) Probe(ctx context.Context, req HC.WarpProbeRequest) (*HC.WarpProbeResponse, error) {
	started := time.Now()
	norm, err := normalizeRequest(req)
	if err != nil {
		return nil, err
	}
	candidates, err := ExpandCandidates(req)
	if err != nil {
		return nil, err
	}

	timeout := time.Duration(norm.timeoutMs) * time.Millisecond
	var (
		masqueAcct *masqueAccount
		wgAcct     *wgAccount
	)
	if norm.mode == ModeWireGuard {
		wgAcct, err = p.ensureWGAccount(ctx)
		if err != nil {
			return nil, err
		}
	} else {
		masqueAcct, err = p.ensureMasqueAccount(ctx, norm.masqueTag)
		if err != nil {
			return nil, err
		}
	}

	jobs := make(chan netip.AddrPort, len(candidates))
	for _, ap := range candidates {
		jobs <- ap
	}
	close(jobs)

	var (
		mu      sync.Mutex
		results []HC.WarpProbeEndpoint
		wg      sync.WaitGroup
	)
	workers := norm.concurrency
	if workers > len(candidates) {
		workers = len(candidates)
	}
	if workers < 1 {
		workers = 1
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ep := range jobs {
				if ctx.Err() != nil {
					return
				}
				var (
					res HC.WarpProbeEndpoint
					ok  bool
				)
				if norm.mode == ModeWireGuard {
					res, ok = p.probeWG(ctx, ep, wgAcct, norm.attempts, timeout)
				} else {
					res, ok = p.probeMASQUEEndpoint(ctx, ep, masqueAcct, norm, timeout)
				}
				if ok {
					mu.Lock()
					results = append(results, res)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()

	if results == nil {
		results = []HC.WarpProbeEndpoint{}
	}
	slices.SortFunc(results, func(a, b HC.WarpProbeEndpoint) int {
		if a.LossPercent != b.LossPercent {
			if a.LossPercent < b.LossPercent {
				return -1
			}
			return 1
		}
		if a.RTTMs != b.RTTMs {
			if a.RTTMs < b.RTTMs {
				return -1
			}
			return 1
		}
		if a.HandshakeMs != b.HandshakeMs {
			if a.HandshakeMs < b.HandshakeMs {
				return -1
			}
			return 1
		}
		if a.Address != b.Address {
			if a.Address < b.Address {
				return -1
			}
			return 1
		}
		if a.Port < b.Port {
			return -1
		}
		if a.Port > b.Port {
			return 1
		}
		return 0
	})

	return &HC.WarpProbeResponse{
		Mode:       norm.mode,
		Probed:     len(candidates),
		Working:    len(results),
		DurationMs: time.Since(started).Milliseconds(),
		Results:    results,
	}, nil
}

func (p *Prober) probeMASQUEEndpoint(ctx context.Context, ep netip.AddrPort, acct *masqueAccount, norm normalizedRequest, timeout time.Duration) (HC.WarpProbeEndpoint, bool) {
	useHTTP2 := norm.mode == ModeMasqueH2
	serverName := norm.sni
	if serverName == "" {
		serverName = cloudflare.ConnectSNI
	}
	localIP, targetIP := selectTunnelPair(acct, norm.ipv6)
	if !localIP.IsValid() || !targetIP.IsValid() {
		return HC.WarpProbeEndpoint{}, false
	}

	var remote net.Addr
	if useHTTP2 {
		remote = net.TCPAddrFromAddrPort(ep)
	} else {
		remote = net.UDPAddrFromAddrPort(ep)
	}
	maxIdle := timeout
	if maxIdle < 5*time.Second {
		maxIdle = 5 * time.Second
	}

	for attempt := 0; attempt < norm.attempts; attempt++ {
		if ctx.Err() != nil {
			return HC.WarpProbeEndpoint{}, false
		}
		tlsCfg, err := tls.NewMASQUEClient(ctx, p.logger, serverName, acct.cert, acct.privateKey, acct.peerPublicKey, option.MASQUEOutboundTLSOptions{})
		if err != nil {
			return HC.WarpProbeEndpoint{}, false
		}
		quicCfg := &quic.Config{
			EnableDatagrams:      true,
			KeepAlivePeriod:      30 * time.Second,
			HandshakeIdleTimeout: timeout,
			MaxIdleTimeout:       maxIdle,
		}
		dialCtx, cancelDial := context.WithTimeout(ctx, timeout)
		hsStart := time.Now()
		closer, ipConn, rsp, err := p.connectMASQUE(dialCtx, directDialer{}, tlsCfg, quicCfg, cloudflare.ConnectURI, remote, useHTTP2)
		if err != nil {
			cancelDial()
			if ipConn != nil {
				_ = ipConn.Close()
			}
			if closer != nil {
				_ = closer.Close()
			}
			continue
		}
		if rsp != nil && rsp.StatusCode != http.StatusOK {
			cancelDial()
			if ipConn != nil {
				_ = ipConn.Close()
			}
			if closer != nil {
				_ = closer.Close()
			}
			continue
		}
		hsMs := float64(time.Since(hsStart)) / float64(time.Millisecond)

		pingCtx, cancelPing := context.WithTimeout(ctx, time.Duration(norm.pings)*timeout)
		medianRTT, lossPct, ok := pingMASQUETunnel(pingCtx, ipConn, localIP, targetIP, norm.pings, timeout)
		cancelPing()
		cancelDial()
		if closer != nil {
			_ = closer.Close()
		}
		if ok {
			return HC.WarpProbeEndpoint{
				Address:     ep.Addr().Unmap().String(),
				Port:        ep.Port(),
				Endpoint:    ep.String(),
				HandshakeMs: hsMs,
				RTTMs:       float64(medianRTT) / float64(time.Millisecond),
				LossPercent: lossPct,
			}, true
		}
	}
	return HC.WarpProbeEndpoint{}, false
}

func selectTunnelPair(acct *masqueAccount, preferV6 bool) (localIP, targetIP netip.Addr) {
	if preferV6 && acct.ipv6.IsValid() {
		return acct.ipv6, netip.MustParseAddr("2606:4700:4700::1111")
	}
	if acct.ipv4.IsValid() {
		return acct.ipv4, netip.MustParseAddr("1.1.1.1")
	}
	if acct.ipv6.IsValid() {
		return acct.ipv6, netip.MustParseAddr("2606:4700:4700::1111")
	}
	return netip.Addr{}, netip.Addr{}
}
