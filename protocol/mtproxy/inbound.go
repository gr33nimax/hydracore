package mtproxy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net"
	"strings"
	"sync"

	"github.com/dolonet/mtg-multi/antireplay"
	"github.com/dolonet/mtg-multi/events"
	"github.com/dolonet/mtg-multi/mtglib"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.MTProxyInboundOptions](registry, C.TypeMTProxy, NewInbound)
}

type Inbound struct {
	inbound.Adapter
	ctx          context.Context
	router       adapter.ConnectionRouterEx
	logger       logger.ContextLogger
	listener     *listener.Listener
	proxy        *mtglib.Proxy
	webBridge    *webBridge
	frontingMu   sync.RWMutex
	frontingHost string
}

func parseMTProxyUserSecret(raw string) (key [16]byte, fakeTLSSecret mtglib.Secret, hasFakeTLS bool, err error) {
	trimmed := strings.TrimSpace(raw)
	if setErr := fakeTLSSecret.Set(trimmed); setErr == nil {
		return fakeTLSSecret.Key, fakeTLSSecret, true, nil
	}
	decoded, decErr := hex.DecodeString(trimmed)
	if decErr != nil {
		return key, fakeTLSSecret, false, E.Cause(decErr, "invalid mtproxy secret")
	}
	switch len(decoded) {
	case 16:
		copy(key[:], decoded)
		return key, fakeTLSSecret, false, nil
	case 17:
		if decoded[0] != 0xdd {
			return key, fakeTLSSecret, false, E.New("invalid 17-byte mtproxy secret prefix")
		}
		copy(key[:], decoded[1:17])
		return key, fakeTLSSecret, false, nil
	default:
		return key, fakeTLSSecret, false, E.New("invalid mtproxy secret length: ", len(decoded))
	}
}

func newAntiReplayCache(options option.MTProxyInboundOptions) mtglib.AntiReplayCache {
	if options.DisableAntiReplay {
		return antireplay.NewNoop()
	}
	maxSize := options.AntiReplayMaxSize
	if maxSize == 0 {
		maxSize = antireplay.DefaultStableBloomFilterMaxSize
	}
	errorRate := options.AntiReplayErrorRate
	if errorRate == 0 {
		errorRate = antireplay.DefaultStableBloomFilterErrorRate
	}
	return antireplay.NewStableBloomFilter(maxSize, errorRate)
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.MTProxyInboundOptions) (adapter.Inbound, error) {
	webMode := "off"
	if options.Web != nil && options.Web.Mode != "" {
		webMode = strings.ToLower(strings.TrimSpace(options.Web.Mode))
	}
	switch webMode {
	case "off", "hybrid", "web-only":
	default:
		return nil, E.New("mtproxy: unsupported web mode: ", webMode)
	}

	inbound := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeMTProxy, tag),
		ctx:     ctx,
		router:  router,
		logger:  logger,
		listener: listener.New(listener.Options{
			Context: ctx,
			Logger:  logger,
			Listen:  options.ListenOptions,
		}),
		frontingHost: options.DomainFrontingHost,
	}

	secrets := make(map[string]mtglib.Secret, len(options.Users))
	userKeys := make(map[string][16]byte, len(options.Users))
	for _, user := range options.Users {
		key, fakeTLS, hasFakeTLS, err := parseMTProxyUserSecret(user.Secret)
		if err != nil {
			return nil, E.Cause(err, "invalid secret for user ", user.Name)
		}
		if webMode != "web-only" && !hasFakeTLS {
			return nil, E.New("mtproxy: FakeTLS (ee) secret required for user ", user.Name, " in mode ", webMode)
		}
		if hasFakeTLS {
			secrets[user.Name] = fakeTLS
			if inbound.frontingHost == "" {
				inbound.frontingHost = fakeTLS.Host
			}
		}
		userKeys[user.Name] = key
	}

	dialer := NewDialer(inbound.newConnection)
	networkAdapter := NewNetworkAdapter(ctx, dialer)

	if webMode != "web-only" {
		mtgLogger := NewLoggerAdapter(logger)
		opts := mtglib.ProxyOpts{
			Logger:          mtgLogger,
			Network:         networkAdapter,
			AntiReplayCache: newAntiReplayCache(options),
			EventStream:     events.NewNoopStream(),

			Secrets:                     secrets,
			Concurrency:                 options.GetConcurrency(),
			DomainFrontingPort:          options.GetDomainFrontingPort(),
			DomainFrontingHost:          options.DomainFrontingHost,
			DomainFrontingProxyProtocol: options.DomainFrontingProxyProtocol,
			PreferIP:                    options.GetPreferIP(),
			AutoUpdate:                  options.AutoUpdate,

			AllowFallbackOnUnknownDC: options.AllowFallbackOnUnknownDC,
			TolerateTimeSkewness:     options.TolerateTimeSkewness.Build(),
			IdleTimeout:              options.GetIdleTimeout(),
			HandshakeTimeout:         options.GetHandshakeTimeout(),

			DoppelGangerURLs:    options.DoppelGangerURLs,
			DoppelGangerPerRaid: options.GetDoppelGangerPerRaid(),
			DoppelGangerEach:    options.GetDoppelGangerEach(),
			DoppelGangerDRS:     options.DoppelGangerDRS,

			ThrottleMaxConnections: options.ThrottleMaxConnections,
			ThrottleCheckInterval:  options.GetThrottleCheckInterval(),
		}
		proxy, err := mtglib.NewProxy(opts)
		if err != nil {
			return nil, E.New("cannot create a proxy: ", err)
		}
		inbound.proxy = proxy
	}

	if webMode != "off" {
		webOpts := options.Web
		if webOpts != nil && len(webOpts.TrustedProxies) == 0 && len(options.ListenOptions.TrustedProxies) > 0 {
			copied := *webOpts
			copied.TrustedProxies = options.ListenOptions.TrustedProxies
			webOpts = &copied
		}
		bridge, err := newWebBridge(webBridgeConfig{
			ctx:                      ctx,
			logger:                   logger,
			dialer:                   dialer,
			options:                  webOpts,
			idleTimeout:              options.GetIdleTimeout(),
			handshakeTimeout:         options.GetHandshakeTimeout(),
			preferIP:                 options.GetPreferIP(),
			allowFallbackOnUnknownDC: options.AllowFallbackOnUnknownDC,
			initialUsers:             userKeys,
		})
		if err != nil {
			if inbound.proxy != nil {
				inbound.proxy.Shutdown()
			}
			return nil, err
		}
		inbound.webBridge = bridge
	}

	return inbound, nil
}

func (n *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if n.proxy != nil {
		scope.Add(func() error {
			n.proxy.Shutdown()
			return nil
		})
		tcpListener, err := n.listener.ListenTCP()
		if err != nil {
			return err
		}
		scope.Add(n.listener.Close)
		go n.proxy.Serve(tcpListener)
	}
	if n.webBridge != nil {
		if err := n.webBridge.Start(scope); err != nil {
			return err
		}
	}
	return nil
}

func (h *Inbound) UpdateUsersE(users []option.MTProxyUser) error {
	secrets := make(map[string]mtglib.Secret, len(users))
	userKeys := make(map[string][16]byte, len(users))
	var firstHost string
	for _, user := range users {
		key, fakeTLS, hasFakeTLS, err := parseMTProxyUserSecret(user.Secret)
		if err != nil {
			return E.Cause(err, "invalid secret for user ", user.Name)
		}
		if h.proxy != nil && !hasFakeTLS {
			return E.New("mtproxy: FakeTLS (ee) secret required for user ", user.Name)
		}
		if hasFakeTLS {
			secrets[user.Name] = fakeTLS
			if firstHost == "" {
				firstHost = fakeTLS.Host
			}
		}
		userKeys[user.Name] = key
	}
	if h.proxy != nil {
		h.frontingMu.Lock()
		if firstHost != "" && h.frontingHost == "" {
			h.frontingHost = firstHost
		}
		fallbackHost := h.frontingHost
		h.frontingMu.Unlock()
		if len(secrets) == 0 {
			if fallbackHost == "" {
				fallbackHost = "localhost"
			}
			var dummy mtglib.Secret
			dummy.Host = fallbackHost
			if _, err := rand.Read(dummy.Key[:]); err != nil {
				return err
			}
			secrets[""] = dummy
		}
		h.proxy.UpdateUsers(secrets)
	}
	if h.webBridge != nil {
		h.webBridge.UpdateUsers(userKeys)
	}
	return nil
}

func (h *Inbound) UpdateUsers(users []option.MTProxyUser) {
	if err := h.UpdateUsersE(users); err != nil {
		h.logger.Error(E.Cause(err, "update users"))
	}
}

func (h *Inbound) newConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	//nolint:staticcheck
	metadata.InboundDetour = h.listener.ListenOptions().Detour
	h.logger.InfoContext(ctx, "[", metadata.User, "] inbound connection to ", metadata.Destination)
	h.router.RouteConnectionEx(ctx, conn, metadata, onClose)
}
