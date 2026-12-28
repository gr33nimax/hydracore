package mtproxy

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/dolonet/mtg-multi/essentials"
	"github.com/dolonet/mtg-multi/mtglib/obfuscation"
	"github.com/gorilla/websocket"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
)

const (
	webDefaultMaxSessions = 256
	webDefaultMaxStreams  = 64
	webTokenLifetime      = 120 * time.Second
	webClosedHistorySize  = 256
	webPingInterval       = 30 * time.Second
	webDefaultDC          = 2
	webHandshakeTimeout   = 15 * time.Second
)

type webStreamContext struct {
	context.Context
	clientAddr net.Addr
	secretName string
}

func (c *webStreamContext) ClientAddr() net.Addr {
	return c.clientAddr
}

func (c *webStreamContext) SecretName() string {
	return c.secretName
}

type webUserCapability struct {
	user  string
	value string
}

type webTokenEntry struct {
	token   string
	user    string
	expires time.Time
	active  bool
}

type webTokenStore struct {
	mu      sync.Mutex
	entries []webTokenEntry
}

func newWebTokenStore() *webTokenStore {
	return &webTokenStore{}
}

func (s *webTokenStore) issue(user string, now time.Time, limit int) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.entries[:0]
	for _, entry := range s.entries {
		if entry.expires.After(now) {
			kept = append(kept, entry)
		}
	}
	s.entries = kept
	if len(s.entries) >= limit {
		return "", errors.New("token store capacity exceeded")
	}
	var entropy [32]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	token := base64.RawURLEncoding.EncodeToString(entropy[:])
	s.entries = append(s.entries, webTokenEntry{
		token:   token,
		user:    user,
		expires: now.Add(webTokenLifetime),
	})
	return token, nil
}

func (s *webTokenStore) acquire(token string, now time.Time) (string, bool) {
	if len(token) != webCapabilityLen {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	matchedIdx := -1
	for i := range s.entries {
		if subtle.ConstantTimeCompare([]byte(token), []byte(s.entries[i].token)) == 1 {
			matchedIdx = i
		}
	}
	if matchedIdx < 0 {
		return "", false
	}
	entry := &s.entries[matchedIdx]
	if !entry.expires.After(now) || entry.active {
		return "", false
	}
	entry.active = true
	return entry.user, true
}

func (s *webTokenStore) consume(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		if s.entries[i].token == token {
			last := len(s.entries) - 1
			s.entries[i] = s.entries[last]
			s.entries = s.entries[:last]
			return
		}
	}
}

func (s *webTokenStore) release(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		if s.entries[i].token == token {
			s.entries[i].active = false
			return
		}
	}
}

func (s *webTokenStore) revokeRemoved(keep map[string]struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.entries[:0]
	for _, entry := range s.entries {
		if _, ok := keep[entry.user]; ok {
			kept = append(kept, entry)
		}
	}
	s.entries = kept
}

type webBridge struct {
	ctx                      context.Context
	logger                   logger.ContextLogger
	dialer                   essentials.Dialer
	domain                   string
	wsPath                   string
	listenAddr               string
	checkOrigin              bool
	maxSessions              int
	maxStreams               int
	idleTimeout              time.Duration
	handshakeTimeout         time.Duration
	preferIP                 string
	allowFallbackOnUnknownDC bool
	trustedProxies           []netip.Prefix
	fileServer               http.Handler

	tokens *webTokenStore

	mu           sync.RWMutex
	capabilities []webUserCapability
	userKeys     map[string][16]byte
	sessions     map[*webSession]struct{}
	sessionCount int

	httpServer *http.Server
	tcpLn      net.Listener
}

type webBridgeConfig struct {
	ctx                      context.Context
	logger                   logger.ContextLogger
	dialer                   essentials.Dialer
	options                  *option.MTProxyWebOptions
	idleTimeout              time.Duration
	handshakeTimeout         time.Duration
	preferIP                 string
	allowFallbackOnUnknownDC bool
	initialUsers             map[string][16]byte
}

func newWebBridge(cfg webBridgeConfig) (*webBridge, error) {
	if cfg.options == nil {
		return nil, E.New("missing mtproxy web options")
	}
	domain, err := normalizeWebProxyHost(cfg.options.Domain)
	if err != nil {
		return nil, err
	}
	wsPath := cfg.options.WSPath
	if wsPath == "" {
		wsPath = webDefaultWSPath
	}
	if err := validateWebWSPath(wsPath); err != nil {
		return nil, err
	}
	listenIP := cfg.options.Listen.Build(netip.AddrFrom4([4]byte{127, 0, 0, 1}))
	listenAddr := net.JoinHostPort(listenIP.String(), fmt.Sprintf("%d", cfg.options.ListenPort))
	if !listenIP.IsLoopback() {
		cfg.logger.Warn("mtproxy web bridge listening on non-loopback address ", listenAddr, "; ensure TLS is terminated upstream")
	}
	checkOrigin := true
	if cfg.options.CheckOrigin != nil {
		checkOrigin = *cfg.options.CheckOrigin
	}
	maxSessions := cfg.options.MaxSessions
	if maxSessions <= 0 {
		maxSessions = webDefaultMaxSessions
	}
	maxStreams := cfg.options.MaxStreams
	if maxStreams <= 0 {
		maxStreams = webDefaultMaxStreams
	}
	handshakeTimeout := cfg.handshakeTimeout
	if handshakeTimeout <= 0 {
		handshakeTimeout = webHandshakeTimeout
	}
	idleTimeout := cfg.idleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 5 * time.Minute
	}
	var fileServer http.Handler
	if cfg.options.PublicDir != "" {
		fileServer = http.FileServer(http.Dir(cfg.options.PublicDir))
	}
	b := &webBridge{
		ctx:                      cfg.ctx,
		logger:                   cfg.logger,
		dialer:                   cfg.dialer,
		domain:                   domain,
		wsPath:                   wsPath,
		listenAddr:               listenAddr,
		checkOrigin:              checkOrigin,
		maxSessions:              maxSessions,
		maxStreams:               maxStreams,
		idleTimeout:              idleTimeout,
		handshakeTimeout:         handshakeTimeout,
		preferIP:                 cfg.preferIP,
		allowFallbackOnUnknownDC: cfg.allowFallbackOnUnknownDC,
		trustedProxies:           cfg.options.TrustedProxies,
		fileServer:               fileServer,
		tokens:                   newWebTokenStore(),
		sessions:                 make(map[*webSession]struct{}),
	}
	b.UpdateUsers(cfg.initialUsers)
	return b, nil
}

func (b *webBridge) Start(scope *adapter.Scope) error {
	ln, err := net.Listen("tcp", b.listenAddr)
	if err != nil {
		return E.Cause(err, "listen mtproxy web bridge on ", b.listenAddr)
	}
	b.tcpLn = ln
	b.httpServer = &http.Server{
		Handler:           b,
		ReadHeaderTimeout: b.handshakeTimeout,
		BaseContext: func(net.Listener) context.Context {
			return b.ctx
		},
	}
	scope.Add(func() error {
		b.closeAllSessions()
		return b.httpServer.Close()
	})
	go func() {
		if sErr := b.httpServer.Serve(ln); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
			b.logger.Error("mtproxy web bridge server error: ", sErr)
		}
	}()
	return nil
}

func (b *webBridge) Addr() net.Addr {
	if b.tcpLn != nil {
		return b.tcpLn.Addr()
	}
	return nil
}

func (b *webBridge) UpdateUsers(userKeys map[string][16]byte) {
	caps := make([]webUserCapability, 0, len(userKeys)*2)
	copied := make(map[string][16]byte, len(userKeys))
	keep := make(map[string]struct{}, len(userKeys))
	var padded [17]byte
	padded[0] = 0xdd
	for name, key := range userKeys {
		copied[name] = key
		keep[name] = struct{}{}
		copy(padded[1:], key[:])
		caps = append(caps,
			webUserCapability{user: name, value: deriveBridgeCapability(b.domain, padded[:])},
			webUserCapability{user: name, value: deriveBridgeCapability(b.domain, key[:])},
		)
	}

	b.mu.Lock()
	b.userKeys = copied
	b.capabilities = caps
	var evicted []*webSession
	for s := range b.sessions {
		if _, ok := keep[s.user]; !ok {
			evicted = append(evicted, s)
			delete(b.sessions, s)
			b.sessionCount--
		}
	}
	b.mu.Unlock()

	b.tokens.revokeRemoved(keep)
	for _, s := range evicted {
		s.close(true)
	}
}

func (b *webBridge) closeAllSessions() {
	b.mu.Lock()
	all := make([]*webSession, 0, len(b.sessions))
	for s := range b.sessions {
		all = append(all, s)
		delete(b.sessions, s)
	}
	b.sessionCount = 0
	b.mu.Unlock()
	for _, s := range all {
		s.close(true)
	}
}

func (b *webBridge) matchCapability(presented string) (string, bool) {
	if len(presented) != webCapabilityLen {
		return "", false
	}
	b.mu.RLock()
	caps := b.capabilities
	b.mu.RUnlock()
	var matched string
	found := false
	for _, capEntry := range caps {
		if subtle.ConstantTimeCompare([]byte(presented), []byte(capEntry.value)) == 1 {
			matched = capEntry.user
			found = true
		}
	}
	return matched, found
}

func hostMatches(host, expected string) bool {
	return host == expected || (len(host) == len(expected)+4 && strings.HasPrefix(host, expected) && strings.HasSuffix(host, ":443"))
}

func headerHasToken(values []string, token string) bool {
	for _, val := range values {
		for _, part := range strings.Split(val, ",") {
			if strings.EqualFold(strings.Trim(part, " \t"), token) {
				return true
			}
		}
	}
	return false
}

func requestHasNoBody(r *http.Request) bool {
	return r.ContentLength <= 0 && len(r.TransferEncoding) == 0
}

func (b *webBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && requestHasNoBody(r) && hostMatches(r.Host, b.domain) {
		const bridgePrefix = "/?bridge="
		if len(r.RequestURI) == len(bridgePrefix)+webCapabilityLen && strings.HasPrefix(r.RequestURI, bridgePrefix) {
			presented := r.RequestURI[len(bridgePrefix):]
			if isCanonicalBase64URL43(presented) {
				if user, ok := b.matchCapability(presented); ok {
					b.serveBridgePage(w, user)
					return
				}
			}
		}
		if token, ok := extractCarrierToken(r, b.wsPath, b.domain); ok {
			b.serveWebSocket(w, r, token)
			return
		}
	}
	q := r.URL.Query()
	for _, key := range []string{"bridge", "b"} {
		if presented := q.Get(key); presented != "" {
			if _, ok := b.matchCapability(presented); ok {
				http.NotFound(w, r)
				return
			}
		}
	}
	if b.fileServer != nil {
		b.fileServer.ServeHTTP(w, r)
		return
	}
	http.NotFound(w, r)
}

func extractCarrierToken(r *http.Request, wsPath, domain string) (string, bool) {
	if r.RequestURI != wsPath || !hostMatches(r.Host, domain) {
		return "", false
	}
	if !headerHasToken(r.Header.Values("Upgrade"), "websocket") || !headerHasToken(r.Header.Values("Connection"), "upgrade") {
		return "", false
	}
	if r.Header.Get("Sec-WebSocket-Version") != "13" || r.Header.Get("Sec-WebSocket-Key") == "" {
		return "", false
	}
	protos := r.Header.Values("Sec-WebSocket-Protocol")
	if len(protos) != 1 {
		return "", false
	}
	const prefix = "tproxy-v1."
	if len(protos[0]) != len(prefix)+webCapabilityLen || !strings.HasPrefix(protos[0], prefix) {
		return "", false
	}
	return protos[0][len(prefix):], true
}

func (b *webBridge) serveBridgePage(w http.ResponseWriter, user string) {
	limit := min(b.maxSessions*4+32, 4096)
	token, err := b.tokens.issue(user, time.Now(), limit)
	if err != nil {
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
		return
	}
	var nonceBytes [18]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	nonce := base64.RawURLEncoding.EncodeToString(nonceBytes[:])
	body, err := renderSessionBridgeHTML(b.wsPath, token, nonce)
	if err != nil {
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-DNS-Prefetch-Control", "off")
	h.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=(), usb=(), clipboard-read=(), clipboard-write=()")
	h.Set("Content-Security-Policy", fmt.Sprintf(
		"default-src 'none'; script-src 'nonce-%s'; connect-src 'self' wss://%s; base-uri 'none'; form-action 'none'; frame-ancestors http://127.0.0.1:*; sandbox allow-scripts allow-same-origin",
		nonce, b.domain,
	))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (b *webBridge) serveWebSocket(w http.ResponseWriter, r *http.Request, token string) {
	if b.checkOrigin {
		origin := r.Header.Get("Origin")
		if origin != "" && origin != "https://"+b.domain {
			http.NotFound(w, r)
			return
		}
	}
	user, ok := b.tokens.acquire(token, time.Now())
	if !ok {
		http.NotFound(w, r)
		return
	}
	b.mu.Lock()
	if b.sessionCount >= b.maxSessions {
		b.mu.Unlock()
		b.tokens.release(token)
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
		return
	}
	b.sessionCount++
	b.mu.Unlock()

	subprotocol := "tproxy-v1." + token
	upgrader := websocket.Upgrader{
		Subprotocols: []string{subprotocol},
		CheckOrigin:  func(*http.Request) bool { return true },
	}
	wsConn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		b.mu.Lock()
		b.sessionCount--
		b.mu.Unlock()
		b.tokens.release(token)
		return
	}
	wsConn.SetReadLimit(webMaxPayload*2 + webHeaderSize)

	clientAddr := resolveWebClientTCPAddr(r, b.trustedProxies, wsConn.RemoteAddr())
	sessCtx, cancel := context.WithCancel(b.ctx)
	session := &webSession{
		bridge:     b,
		ctx:        sessCtx,
		cancel:     cancel,
		ws:         wsConn,
		user:       user,
		token:      token,
		clientAddr: clientAddr,
		streams:    make(map[uint32]*webStreamConn),
		closedRing: make([]uint32, webClosedHistorySize),
		done:       make(chan struct{}),
	}
	b.mu.Lock()
	b.sessions[session] = struct{}{}
	b.mu.Unlock()

	b.runSession(session)
}

func resolveWebClientTCPAddr(r *http.Request, trusted []netip.Prefix, fallback net.Addr) net.Addr {
	var source M.Socksaddr
	if len(trusted) > 0 {
		source = listener.TrustedHTTPClientAddr(r, trusted)
	} else {
		source = M.ParseSocksaddr(r.RemoteAddr).Unwrap()
	}
	if source.IsIP() {
		ip := source.Addr.Unmap()
		return &net.TCPAddr{
			IP:   net.IP(ip.AsSlice()),
			Port: int(source.Port),
		}
	}
	if tcpAddr, ok := fallback.(*net.TCPAddr); ok {
		return tcpAddr
	}
	return &net.TCPAddr{}
}

func (b *webBridge) runSession(s *webSession) {
	tokenConsumed := false
	defer func() {
		if !tokenConsumed {
			b.tokens.release(s.token)
		}
		b.mu.Lock()
		if _, exists := b.sessions[s]; exists {
			delete(b.sessions, s)
			b.sessionCount--
		}
		b.mu.Unlock()
		s.close(false)
		close(s.done)
	}()

	_ = s.ws.SetReadDeadline(time.Now().Add(b.handshakeTimeout))
	msgType, message, err := s.ws.ReadMessage()
	if err != nil || msgType != websocket.BinaryMessage {
		return
	}
	frames, err := parseWebFrames(message)
	if err != nil || len(frames) != 1 || validateClientWebFrameShape(false, frames[0]) != nil || frames[0].kind != frameHello {
		s.close(true)
		return
	}
	s.welcomed = true
	b.tokens.consume(s.token)
	tokenConsumed = true
	if err := s.sendFrame(frameWelcome, 0, nil); err != nil {
		return
	}

	pingDone := make(chan struct{})
	defer close(pingDone)
	go func() {
		ticker := time.NewTicker(webPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-pingDone:
				return
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				var payload [8]byte
				_, _ = rand.Read(payload[:])
				if err := s.sendFrame(framePing, 0, payload[:]); err != nil {
					s.close(false)
					return
				}
			}
		}
	}()

	for {
		_ = s.ws.SetReadDeadline(time.Now().Add(b.idleTimeout))
		msgType, message, err := s.ws.ReadMessage()
		if err != nil {
			return
		}
		if msgType != websocket.BinaryMessage {
			s.close(true)
			return
		}
		batch, err := parseWebFrames(message)
		if err != nil || !s.validateBatch(batch) {
			s.close(true)
			return
		}
		for _, f := range batch {
			if err := s.handleFrame(f); err != nil {
				s.close(true)
				return
			}
		}
	}
}

type webSession struct {
	bridge     *webBridge
	ctx        context.Context
	cancel     context.CancelFunc
	ws         *websocket.Conn
	user       string
	token      string
	clientAddr net.Addr
	welcomed   bool
	done       chan struct{}

	writeMu sync.Mutex

	mu         sync.Mutex
	closed     bool
	streams    map[uint32]*webStreamConn
	closedRing []uint32
	closedPos  int
}

func (s *webSession) sendFrame(kind byte, streamID uint32, payload []byte) error {
	raw := encodeWebFrame(kind, streamID, payload)
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_ = s.ws.SetWriteDeadline(time.Now().Add(s.bridge.handshakeTimeout))
	return s.ws.WriteMessage(websocket.BinaryMessage, raw)
}

func (s *webSession) close(sendBye bool) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	streams := make([]*webStreamConn, 0, len(s.streams))
	for id, st := range s.streams {
		streams = append(streams, st)
		delete(s.streams, id)
	}
	s.mu.Unlock()

	s.cancel()
	if sendBye {
		_ = s.sendFrame(frameBye, 0, nil)
		s.writeMu.Lock()
		_ = s.ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
		s.writeMu.Unlock()
	}
	_ = s.ws.Close()
	for _, st := range streams {
		st.closeInternal(false)
	}
}

func (s *webSession) recentlyClosedLocked(id uint32) bool {
	if id == 0 {
		return false
	}
	for _, seen := range s.closedRing {
		if seen == id {
			return true
		}
	}
	return false
}

func (s *webSession) rememberClosedLocked(id uint32) {
	if id == 0 || s.recentlyClosedLocked(id) {
		return
	}
	s.closedRing[s.closedPos] = id
	s.closedPos = (s.closedPos + 1) % len(s.closedRing)
}

func (s *webSession) validateBatch(batch []webFrame) bool {
	type scratchState struct {
		exists     bool
		closed     bool
		recvWindow uint32
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	scratch := make(map[uint32]scratchState)
	for _, f := range batch {
		if validateClientWebFrameShape(s.welcomed, f) != nil {
			return false
		}
		if f.streamID == 0 {
			continue
		}
		st, ok := scratch[f.streamID]
		if !ok {
			if s.recentlyClosedLocked(f.streamID) {
				st.closed = true
			} else if live, found := s.streams[f.streamID]; found {
				st.exists = true
				live.mu.Lock()
				st.recvWindow = live.recvWindow
				live.mu.Unlock()
			}
		}
		switch f.kind {
		case frameOpen:
			if st.exists || st.closed {
				return false
			}
			st.exists = true
			st.recvWindow = webInitialStreamWindow
		case frameData:
			if st.closed {
				continue
			}
			if !st.exists || uint64(len(f.payload)) > uint64(st.recvWindow) {
				return false
			}
			st.recvWindow -= uint32(len(f.payload))
		case frameWindow:
			if st.closed {
				continue
			}
			if !st.exists {
				return false
			}
		case frameClose:
			if st.closed {
				continue
			}
			if !st.exists {
				return false
			}
			st.exists = false
			st.closed = true
		}
		scratch[f.streamID] = st
	}
	return true
}

func (s *webSession) handleFrame(f webFrame) error {
	if f.streamID == 0 {
		if f.kind == framePong {
			return nil
		}
		return errWebProtocol
	}
	s.mu.Lock()
	st, exists := s.streams[f.streamID]
	if !exists {
		if s.recentlyClosedLocked(f.streamID) {
			s.mu.Unlock()
			return nil
		}
		if f.kind != frameOpen {
			s.mu.Unlock()
			return errWebProtocol
		}
		if len(s.streams) >= s.bridge.maxStreams {
			s.rememberClosedLocked(f.streamID)
			s.mu.Unlock()
			_ = s.sendFrame(frameClose, f.streamID, nil)
			return nil
		}
		st = newWebStreamConn(s, f.streamID)
		s.streams[f.streamID] = st
		s.mu.Unlock()
		go s.bridge.handleStream(s, st)
		return nil
	}
	s.mu.Unlock()

	switch f.kind {
	case frameData:
		st.deliverData(f.payload)
	case frameWindow:
		amount, ok := readWindowDelta(f.payload)
		if !ok {
			return errWebProtocol
		}
		st.addSendWindow(amount)
	case frameClose:
		s.removeStream(f.streamID, st, false)
	default:
		return errWebProtocol
	}
	return nil
}

func (s *webSession) removeStream(id uint32, st *webStreamConn, notifyClient bool) {
	s.mu.Lock()
	if cur, ok := s.streams[id]; ok && cur == st {
		delete(s.streams, id)
		s.rememberClosedLocked(id)
	} else {
		notifyClient = false
	}
	closed := s.closed
	s.mu.Unlock()
	st.closeInternal(notifyClient && !closed)
}

func (b *webBridge) dcAddresses(dcID int) []struct{ network, address string } {
	ips := essentials.TelegramCoreAddresses[dcID]
	if len(ips) == 0 && b.allowFallbackOnUnknownDC {
		ips = essentials.TelegramCoreAddresses[webDefaultDC]
	}
	var v4, v6 []struct{ network, address string }
	for _, addr := range ips {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			continue
		}
		ip := net.ParseIP(host)
		if ip == nil {
			continue
		}
		if ip.To4() == nil {
			v6 = append(v6, struct{ network, address string }{network: "tcp6", address: addr})
		} else {
			v4 = append(v4, struct{ network, address string }{network: "tcp4", address: addr})
		}
	}
	switch strings.ToLower(b.preferIP) {
	case "only-ipv4":
		return v4
	case "only-ipv6":
		return v6
	case "prefer-ipv6":
		return append(v6, v4...)
	default:
		return append(v4, v6...)
	}
}

func (b *webBridge) handleStream(s *webSession, st *webStreamConn) {
	defer s.removeStream(st.id, st, true)
	b.mu.RLock()
	userKey, ok := b.userKeys[s.user]
	b.mu.RUnlock()
	if !ok {
		return
	}
	obfs := obfuscation.Obfuscator{Secret: userKey[:]}
	dcID, clientObfsConn, err := obfs.ReadHandshake(essentials.WrapNetConn(st))
	if err != nil {
		return
	}
	streamCtx := &webStreamContext{
		Context:    s.ctx,
		clientAddr: s.clientAddr,
		secretName: s.user,
	}
	var dcConn essentials.Conn
	for _, candidate := range b.dcAddresses(dcID) {
		rawConn, dErr := b.dialer.DialContext(streamCtx, candidate.network, candidate.address)
		if dErr == nil {
			dcConn = essentials.WrapNetConn(rawConn)
			break
		}
	}
	if dcConn == nil {
		return
	}
	defer func() { _ = dcConn.Close() }()

	tgConn, err := (obfuscation.Obfuscator{}).SendHandshake(dcConn, dcID)
	if err != nil {
		return
	}
	_ = bufio.CopyConn(streamCtx, clientObfsConn, tgConn)
}

type webStreamConn struct {
	session *webSession
	id      uint32

	mu            sync.Mutex
	cond          *sync.Cond
	closed        bool
	readBuf       []byte
	recvWindow    uint32
	pendingGrant  uint32
	sendWindow    uint32
	readDeadline  time.Time
	deadlineTimer *time.Timer
}

func newWebStreamConn(s *webSession, id uint32) *webStreamConn {
	c := &webStreamConn{
		session:    s,
		id:         id,
		recvWindow: webInitialStreamWindow,
		sendWindow: webInitialStreamWindow,
	}
	c.cond = sync.NewCond(&c.mu)
	return c
}

func (c *webStreamConn) deliverData(payload []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if uint64(len(payload)) <= uint64(c.recvWindow) {
		c.recvWindow -= uint32(len(payload))
	} else {
		c.recvWindow = 0
	}
	c.readBuf = append(c.readBuf, payload...)
	c.cond.Broadcast()
}

func (c *webStreamConn) addSendWindow(amount uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := uint64(c.sendWindow) + uint64(amount)
	if next > uint64(^uint32(0)) {
		c.sendWindow = ^uint32(0)
	} else {
		c.sendWindow = uint32(next)
	}
	c.cond.Broadcast()
}

func (c *webStreamConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	for len(c.readBuf) == 0 && !c.closed {
		if !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline) {
			c.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		c.cond.Wait()
	}
	if len(c.readBuf) == 0 {
		c.mu.Unlock()
		return 0, io.EOF
	}
	n := copy(p, c.readBuf)
	if n == len(c.readBuf) {
		c.readBuf = c.readBuf[:0]
	} else {
		copy(c.readBuf, c.readBuf[n:])
		c.readBuf = c.readBuf[:len(c.readBuf)-n]
	}
	var grant uint32
	headroom := webInitialStreamWindow - c.recvWindow
	delta := min(uint32(n), headroom)
	c.recvWindow += delta
	c.pendingGrant += delta
	if c.pendingGrant >= webWindowFlushBytes || (len(c.readBuf) == 0 && c.pendingGrant > 0) {
		grant = c.pendingGrant
		c.pendingGrant = 0
	}
	c.mu.Unlock()
	if grant > 0 {
		payload := encodeWindowPayload(grant)
		_ = c.session.sendFrame(frameWindow, c.id, payload[:])
	}
	return n, nil
}

func (c *webStreamConn) Write(p []byte) (int, error) {
	written := 0
	for written < len(p) {
		c.mu.Lock()
		for c.sendWindow == 0 && !c.closed {
			c.cond.Wait()
		}
		if c.closed {
			c.mu.Unlock()
			return written, net.ErrClosed
		}
		chunkLen := len(p) - written
		if chunkLen > webDataFrameSize {
			chunkLen = webDataFrameSize
		}
		if uint32(chunkLen) > c.sendWindow {
			chunkLen = int(c.sendWindow)
		}
		c.sendWindow -= uint32(chunkLen)
		chunk := make([]byte, chunkLen)
		copy(chunk, p[written:written+chunkLen])
		c.mu.Unlock()

		if err := c.session.sendFrame(frameData, c.id, chunk); err != nil {
			c.closeInternal(false)
			return written, err
		}
		written += chunkLen
	}
	return written, nil
}

func (c *webStreamConn) Close() error {
	c.session.removeStream(c.id, c, true)
	return nil
}

func (c *webStreamConn) closeInternal(notifyClient bool) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	if c.deadlineTimer != nil {
		c.deadlineTimer.Stop()
		c.deadlineTimer = nil
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	if notifyClient {
		_ = c.session.sendFrame(frameClose, c.id, nil)
	}
}

func (c *webStreamConn) LocalAddr() net.Addr  { return &net.TCPAddr{} }
func (c *webStreamConn) RemoteAddr() net.Addr { return c.session.clientAddr }

func (c *webStreamConn) SetDeadline(t time.Time) error {
	return c.SetReadDeadline(t)
}

func (c *webStreamConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readDeadline = t
	if c.deadlineTimer != nil {
		c.deadlineTimer.Stop()
		c.deadlineTimer = nil
	}
	if !t.IsZero() {
		d := time.Until(t)
		if d <= 0 {
			c.cond.Broadcast()
		} else {
			c.deadlineTimer = time.AfterFunc(d, func() {
				c.mu.Lock()
				c.cond.Broadcast()
				c.mu.Unlock()
			})
		}
	}
	return nil
}

func (c *webStreamConn) SetWriteDeadline(time.Time) error { return nil }
