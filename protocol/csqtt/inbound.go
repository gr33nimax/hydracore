package csqtt

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const (
	maxDTLSStateEntries = 1024
	dtlsHandshakeTTL    = 30 * time.Second
	dtlsNegotiatedTTL   = 60 * time.Second
	sweepInterval       = 10 * time.Second
	downlinkQueueSize   = 2048
	udpReadBufSize      = 2048
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.CSQTTInboundOptions](registry, C.TypeCSQTT, NewInbound)
}

var (
	_ adapter.Inbound = (*Inbound)(nil)
	_ tun.Handler     = (*Inbound)(nil)
)

type userEpoch struct {
	generationID uint64
	sessionSalt  string
	desiredCount uint16
}

type dtlsHandshakeEntry struct {
	hs        *dtlsServerHandshake
	updatedAt time.Time
}

type dtlsNegotiatedEntry struct {
	keys      dtlsSRTPKeys
	inCipher  *srtpCipher
	outCipher *srtpCipher
	flight2   []byte
	updatedAt time.Time
}

type workerSession struct {
	peer         netip.AddrPort
	inCipher     *srtpCipher
	outCipher    *srtpCipher
	replayMu     sync.Mutex
	replay       replayWindow
	outMu        sync.Mutex
	out          *outState
	lastInbound  atomic.Int64
	user         *userRecord
	generationID uint64
	sessionSalt  string
	workerID     uint16
	desiredCount uint16
	tunnelActive bool
	closed       atomic.Bool
}

type Inbound struct {
	inbound.Adapter
	ctx      context.Context
	router   adapter.Router
	logger   log.ContextLogger
	listener *listener.Listener
	udpConn  *net.UDPConn

	gatewayV4   netip.Prefix
	gatewayV6   netip.Prefix
	dns         string
	mtu         uint32
	maxWorkers  uint16
	idleTimeout time.Duration
	udpTimeout  time.Duration

	cert        *dtlsCertificate
	stack       *tunnelStack
	reassembler *shardedReassembler
	downlinkCh  chan []byte

	updateMu       sync.Mutex
	mu             sync.RWMutex
	users          *userTable
	sessionsByPeer map[netip.AddrPort]*workerSession
	workersByIPv4  map[[4]byte][]*workerSession
	rrByIPv4       map[[4]byte]*atomic.Uint64
	fragIDByIPv4   map[[4]byte]*atomic.Uint32
	epochsByUser   map[string]*userEpoch
	dtlsHandshakes map[netip.AddrPort]*dtlsHandshakeEntry
	dtlsNegotiated map[netip.AddrPort]*dtlsNegotiatedEntry

	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.CSQTTInboundOptions) (adapter.Inbound, error) {
	subnetRaw := options.Subnet
	if subnetRaw == "" {
		subnetRaw = defaultSubnet
	}
	gwV4, err := parseGatewayPrefix(subnetRaw, false)
	if err != nil {
		return nil, err
	}
	ipv6Raw := options.IPv6Subnet
	if ipv6Raw == "" {
		ipv6Raw = defaultIPv6Subnet
	}
	gwV6, err := parseGatewayPrefix(ipv6Raw, true)
	if err != nil {
		return nil, err
	}
	dns := options.DNS
	if dns == "" {
		dns = defaultDNS
	}
	mtu := options.MTU
	if mtu == 0 {
		mtu = defaultMTU
	}
	if mtu < minMTU || mtu > maxMTU {
		return nil, E.New("csqtt: mtu must be between ", minMTU, " and ", maxMTU)
	}
	maxWorkers := options.MaxWorkers
	if maxWorkers == 0 {
		maxWorkers = defaultMaxWorkers
	}
	if maxWorkers > maxStreamWorkers {
		return nil, E.New("csqtt: max_workers must not exceed ", maxStreamWorkers)
	}
	idleTimeout := options.IdleTimeout.Build()
	if idleTimeout <= 0 {
		idleTimeout = defaultIdleTimeout
	}
	udpTimeout := time.Duration(options.UDPTimeout)
	if udpTimeout <= 0 {
		udpTimeout = C.UDPTimeout
	}

	tbl, err := buildUserTable(options.Users, gwV4, gwV6, maxWorkers, nil)
	if err != nil {
		return nil, err
	}
	cert, err := generateDTLSCertificate()
	if err != nil {
		return nil, err
	}

	h := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeCSQTT, tag),
		ctx:     ctx,
		router:  router,
		logger:  logger,
		listener: listener.New(listener.Options{
			Context: ctx,
			Logger:  logger,
			Listen:  options.ListenOptions,
		}),
		gatewayV4:      gwV4,
		gatewayV6:      gwV6,
		dns:            dns,
		mtu:            mtu,
		maxWorkers:     maxWorkers,
		idleTimeout:    idleTimeout,
		udpTimeout:     udpTimeout,
		cert:           cert,
		reassembler:    newShardedReassembler(),
		downlinkCh:     make(chan []byte, downlinkQueueSize),
		users:          tbl,
		sessionsByPeer: make(map[netip.AddrPort]*workerSession),
		workersByIPv4:  make(map[[4]byte][]*workerSession),
		rrByIPv4:       make(map[[4]byte]*atomic.Uint64),
		fragIDByIPv4:   make(map[[4]byte]*atomic.Uint32),
		epochsByUser:   make(map[string]*userEpoch),
		dtlsHandshakes: make(map[netip.AddrPort]*dtlsHandshakeEntry),
		dtlsNegotiated: make(map[netip.AddrPort]*dtlsNegotiatedEntry),
		done:           make(chan struct{}),
	}
	return h, nil
}

func (h *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if scope != nil {
		scope.Add(h.Close)
	}
	ts, err := newTunnelStack(h.ctx, h.logger, h.gatewayV4, h.gatewayV6, h.mtu, h.udpTimeout, h, h.enqueueDownlink)
	if err != nil {
		return err
	}
	if err := ts.Start(); err != nil {
		_ = ts.Close()
		return err
	}
	pc, err := h.listener.ListenUDP()
	if err != nil {
		_ = ts.Close()
		return err
	}
	udpConn, ok := pc.(*net.UDPConn)
	if !ok {
		_ = h.listener.Close()
		_ = ts.Close()
		return E.New("csqtt: expected *net.UDPConn from listener")
	}
	h.stack = ts
	h.udpConn = udpConn

	h.wg.Add(3)
	go h.readLoop()
	go h.downlinkLoop()
	go h.sweepLoop()
	return nil
}

func (h *Inbound) Close() error {
	var err error
	h.closeOnce.Do(func() {
		close(h.done)
		err = h.listener.Close()
		if h.stack != nil {
			err = E.Errors(err, h.stack.Close())
		}
		h.wg.Wait()
	})
	return err
}

func (h *Inbound) LocalAddr() net.Addr {
	if h.udpConn == nil {
		return nil
	}
	return h.udpConn.LocalAddr()
}

func (h *Inbound) enqueueDownlink(pkt []byte) {
	select {
	case h.downlinkCh <- pkt:
	case <-h.done:
	default:
		// Drop rather than blocking gVisor netstack goroutines.
	}
}

func (h *Inbound) readLoop() {
	defer h.wg.Done()
	var buf [udpReadBufSize]byte
	for {
		n, peer, err := h.udpConn.ReadFromUDPAddrPort(buf[:])
		if err != nil {
			select {
			case <-h.done:
				return
			default:
				continue
			}
		}
		if n == 0 {
			continue
		}
		h.handleDatagram(peer, buf[:n])
	}
}

func (h *Inbound) downlinkLoop() {
	defer h.wg.Done()
	for {
		select {
		case <-h.done:
			return
		case pkt := <-h.downlinkCh:
			h.sendDownlinkPacket(pkt)
		}
	}
}

func (h *Inbound) sweepLoop() {
	defer h.wg.Done()
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.done:
			return
		case now := <-ticker.C:
			h.sweepExpired(now)
		}
	}
}

func (h *Inbound) sweepExpired(now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for peer, sess := range h.sessionsByPeer {
		if now.Sub(time.Unix(0, sess.lastInbound.Load())) > h.idleTimeout {
			h.removeSessionLocked(sess)
			delete(h.sessionsByPeer, peer)
		}
	}
	for peer, entry := range h.dtlsHandshakes {
		if now.Sub(entry.updatedAt) > dtlsHandshakeTTL {
			delete(h.dtlsHandshakes, peer)
		}
	}
	for peer, entry := range h.dtlsNegotiated {
		if now.Sub(entry.updatedAt) > dtlsNegotiatedTTL {
			delete(h.dtlsNegotiated, peer)
		}
	}
}

func (h *Inbound) UpdateUsers(users []option.CSQTTUser) error {
	h.updateMu.Lock()
	defer h.updateMu.Unlock()

	h.mu.RLock()
	prev := h.users
	h.mu.RUnlock()

	nextTbl, err := buildUserTable(users, h.gatewayV4, h.gatewayV6, h.maxWorkers, prev)
	if err != nil {
		return err
	}

	h.mu.Lock()
	h.users = nextTbl
	for peer, sess := range h.sessionsByPeer {
		if sess.user == nil {
			continue
		}
		cur, ok := nextTbl.byPassword[sess.user.password]
		if !ok || cur.ip4 != sess.user.ip4 || cur.name != sess.user.name {
			h.removeSessionLocked(sess)
			delete(h.sessionsByPeer, peer)
		} else {
			sess.user = cur
		}
	}
	for pass := range h.epochsByUser {
		if _, ok := nextTbl.byPassword[pass]; !ok {
			delete(h.epochsByUser, pass)
		}
	}
	for ip4 := range h.rrByIPv4 {
		if _, ok := nextTbl.byIPv4[ip4]; !ok {
			delete(h.rrByIPv4, ip4)
		}
	}
	for ip4 := range h.fragIDByIPv4 {
		if _, ok := nextTbl.byIPv4[ip4]; !ok {
			delete(h.fragIDByIPv4, ip4)
		}
	}
	h.mu.Unlock()
	return nil
}

func (h *Inbound) sendDownlinkPacket(pkt []byte) {
	var (
		worker *workerSession
		fragID uint16
	)
	h.mu.RLock()
	var user *userRecord
	if dst4, ok := extractDstIPv4(pkt); ok {
		user = h.users.byIPv4[dst4]
	} else if dst6, ok := extractDstIPv6(pkt); ok {
		user = h.users.byIPv6[dst6]
	}
	if user != nil {
		workers := h.workersByIPv4[user.ip4]
		if len(workers) > 0 {
			rr := h.rrByIPv4[user.ip4]
			idx := uint64(0)
			if rr != nil {
				idx = rr.Add(1) - 1
			}
			worker = workers[idx%uint64(len(workers))]
			if len(pkt) > maxFragPayload {
				fc := h.fragIDByIPv4[user.ip4]
				if fc != nil {
					fragID = uint16(fc.Add(1))
				}
			}
		}
	}
	h.mu.RUnlock()

	if worker == nil || worker.closed.Load() {
		return
	}
	if len(pkt) > maxFragPayload {
		fragmentPacket(fragID, pkt, func(frag []byte) {
			h.sendSRTP(worker, frag)
		})
		return
	}
	h.sendSRTP(worker, pkt)
}

func (h *Inbound) sendSRTP(sess *workerSession, plain []byte) {
	if sess.closed.Load() {
		return
	}
	h.sendSRTPForce(sess, plain)
}

func (h *Inbound) sendSRTPForce(sess *workerSession, plain []byte) {
	if h.udpConn == nil || len(plain) == 0 {
		return
	}
	var wire [udpReadBufSize]byte
	sess.outMu.Lock()
	n, err := sess.outCipher.wrapInto(wire[:], plain, sess.out, time.Now())
	sess.outMu.Unlock()
	if err != nil {
		return
	}
	_, _ = h.udpConn.WriteToUDPAddrPort(wire[:n], sess.peer)
}

func (h *Inbound) sendStatelessSRTP(peer netip.AddrPort, cipher *srtpCipher, plain []byte) {
	if h.udpConn == nil || len(plain) == 0 {
		return
	}
	var wire [udpReadBufSize]byte
	n, err := cipher.wrapInto(wire[:], plain, newOutState(), time.Now())
	if err != nil {
		return
	}
	_, _ = h.udpConn.WriteToUDPAddrPort(wire[:n], peer)
}

func (h *Inbound) handleDatagram(peer netip.AddrPort, wire []byte) {
	if len(wire) == 0 {
		return
	}
	isChannel := false
	var chNum [2]byte
	payload := wire
	if len(wire) >= 4 && wire[0]&0xc0 == 0x40 {
		isChannel = true
		chNum[0], chNum[1] = wire[0], wire[1]
		chLen := int(binary.BigEndian.Uint16(wire[2:4]))
		if chLen <= len(wire)-4 {
			payload = wire[4 : 4+chLen]
		} else {
			payload = wire[4:]
		}
		if len(payload) == 0 {
			return
		}
	}

	if payload[0] >= 20 && payload[0] <= 63 {
		h.handleDTLS(peer, isChannel, chNum, payload)
		return
	}
	if wire[0] >= 128 && wire[0] <= 191 {
		h.handleSRTP(peer, wire)
	}
}

func (h *Inbound) sendDTLSFlight(peer netip.AddrPort, isChannel bool, chNum [2]byte, flight []byte) {
	if h.udpConn == nil || len(flight) == 0 {
		return
	}
	if !isChannel {
		_, _ = h.udpConn.WriteToUDPAddrPort(flight, peer)
		return
	}
	// TURN ChannelData requires 4-byte header + length + 4-byte alignment padding over UDP.
	padded := (len(flight) + 3) &^ 3
	out := make([]byte, 4+padded)
	out[0], out[1] = chNum[0], chNum[1]
	binary.BigEndian.PutUint16(out[2:4], uint16(len(flight)))
	copy(out[4:], flight)
	_, _ = h.udpConn.WriteToUDPAddrPort(out, peer)
}

func isDTLSClientHelloPacket(payload []byte) bool {
	records, err := parseDTLSRecords(payload)
	if err != nil {
		return false
	}
	for _, rec := range records {
		if rec.epoch == 0 && rec.contentType == dtlsContentHS {
			if msgs, pErr := parseDTLSHandshakeMessages(rec.fragment); pErr == nil && len(msgs) > 0 && msgs[0].msgType == dtlsHSClientHello {
				return true
			}
		}
	}
	return false
}

func (h *Inbound) handleDTLS(peer netip.AddrPort, isChannel bool, chNum [2]byte, payload []byte) {
	now := time.Now()
	isCH := isDTLSClientHelloPacket(payload)
	var (
		flight      []byte
		appDataList [][]byte
		ready       bool
		inCipher    *srtpCipher
		outCipher   *srtpCipher
	)

	h.mu.Lock()
	entry, ok := h.dtlsHandshakes[peer]
	if !ok {
		if !isCH {
			if neg, hasNeg := h.dtlsNegotiated[peer]; hasNeg && len(neg.flight2) > 0 {
				neg.updatedAt = now
				flight2 := slices.Clone(neg.flight2)
				h.mu.Unlock()
				h.sendDTLSFlight(peer, isChannel, chNum, flight2)
				return
			}
		} else {
			delete(h.dtlsNegotiated, peer)
		}
		if len(h.dtlsHandshakes) >= maxDTLSStateEntries {
			h.evictOldestDTLSHandshakeLocked()
		}
		entry = &dtlsHandshakeEntry{
			hs:        newDTLSServerHandshake(h.cert),
			updatedAt: now,
		}
		h.dtlsHandshakes[peer] = entry
	}
	entry.updatedAt = now
	var err error
	flight, err = entry.hs.handleDatagram(payload)
	if err != nil {
		delete(h.dtlsHandshakes, peer)
		h.mu.Unlock()
		h.logger.Debug("csqtt: DTLS handshake failed from ", peer, ": ", err)
		return
	}
	if entry.hs.isConnected() {
		keys := *entry.hs.srtpKeys
		appDataList = entry.hs.takeApplicationData()
		delete(h.dtlsHandshakes, peer)
		var err1, err2 error
		inCipher, err1 = newSRTPCipher(keys.clientCipherKey)
		outCipher, err2 = newSRTPCipher(keys.serverCipherKey)
		if err1 == nil && err2 == nil {
			ready = true
			if len(h.dtlsNegotiated) >= maxDTLSStateEntries {
				h.evictOldestDTLSNegotiatedLocked()
			}
			h.dtlsNegotiated[peer] = &dtlsNegotiatedEntry{
				keys:      keys,
				inCipher:  inCipher,
				outCipher: outCipher,
				flight2:   slices.Clone(flight),
				updatedAt: now,
			}
		}
	}
	h.mu.Unlock()

	if len(flight) > 0 {
		h.sendDTLSFlight(peer, isChannel, chNum, flight)
	}
	if !ready || len(appDataList) == 0 {
		return
	}
	for _, appData := range appDataList {
		if bytes.HasPrefix(appData, []byte("GETCONF:")) {
			h.handleNewGetconf(peer, inCipher, outCipher, nil, appData, false, 0)
			break
		}
	}
}

func (h *Inbound) evictOldestDTLSHandshakeLocked() {
	var oldestPeer netip.AddrPort
	var oldestTime time.Time
	for p, e := range h.dtlsHandshakes {
		if oldestTime.IsZero() || e.updatedAt.Before(oldestTime) {
			oldestTime = e.updatedAt
			oldestPeer = p
		}
	}
	if oldestPeer.IsValid() {
		delete(h.dtlsHandshakes, oldestPeer)
	}
}

func (h *Inbound) evictOldestDTLSNegotiatedLocked() {
	var oldestPeer netip.AddrPort
	var oldestTime time.Time
	for p, e := range h.dtlsNegotiated {
		if oldestTime.IsZero() || e.updatedAt.Before(oldestTime) {
			oldestTime = e.updatedAt
			oldestPeer = p
		}
	}
	if oldestPeer.IsValid() {
		delete(h.dtlsNegotiated, oldestPeer)
	}
}

func (h *Inbound) handleSRTP(peer netip.AddrPort, wire []byte) {
	h.mu.RLock()
	sess := h.sessionsByPeer[peer]
	h.mu.RUnlock()

	if sess != nil && !sess.closed.Load() {
		plain, seq, _, err := sess.inCipher.unwrapInPlace(wire)
		if err == nil {
			h.handleExistingPlain(sess, seq, plain)
			return
		}
		// Auth failed on existing peer: wire is untouched, fall through to handle re-handshake/new keys.
	}
	h.handleUnknownPeer(peer, wire)
}

func (h *Inbound) handleExistingPlain(sess *workerSession, seq uint16, plain []byte) {
	if bytes.HasPrefix(plain, []byte("GETCONF:")) {
		// Allow GETCONF epoch refresh/re-registration without tripping replay.
		sess.lastInbound.Store(time.Now().UnixNano())
		sess.replayMu.Lock()
		sess.replay.accept(seq)
		sess.replayMu.Unlock()
		h.applyGetconf(sess, plain)
		return
	}

	sess.replayMu.Lock()
	ok := sess.replay.accept(seq)
	sess.replayMu.Unlock()
	if !ok {
		return
	}
	sess.lastInbound.Store(time.Now().UnixNano())

	if bytes.Equal(plain, []byte(sessionLeasePayload)) || isIdleKeepalive(plain) {
		return
	}
	if echo, isProbe := handlePathProbe(plain); isProbe {
		h.sendSRTP(sess, echo)
		return
	}
	if bytes.Equal(plain, []byte("READY")) {
		h.handleReady(sess)
		return
	}
	if bytes.HasPrefix(plain, []byte("GETWORKERS:")) {
		h.handleGetworkers(sess, plain)
		return
	}
	if bytes.HasPrefix(plain, []byte("DISCONNECT:")) {
		h.handleDisconnect(sess, plain)
		return
	}
	if isControlPayload(plain) {
		return
	}
	h.handleUplinkData(sess, plain)
}

type keyCandidate struct {
	user      *userRecord
	inCipher  *srtpCipher
	outCipher *srtpCipher
}

func (h *Inbound) handleUnknownPeer(peer netip.AddrPort, wire []byte) {
	var candidates []keyCandidate
	h.mu.RLock()
	if neg, ok := h.dtlsNegotiated[peer]; ok && neg.inCipher != nil && neg.outCipher != nil {
		candidates = append(candidates, keyCandidate{inCipher: neg.inCipher, outCipher: neg.outCipher})
	}
	for _, u := range h.users.users {
		candidates = append(candidates, keyCandidate{
			user:      u,
			inCipher:  u.detInCipher,
			outCipher: u.detOutCipher,
		})
	}
	for _, u := range h.users.users {
		candidates = append(candidates, keyCandidate{
			user:      u,
			inCipher:  u.wrapCipher,
			outCipher: u.wrapCipher,
		})
	}
	h.mu.RUnlock()

	for _, cand := range candidates {
		plain, seq, _, err := cand.inCipher.unwrapInPlace(wire)
		if err != nil {
			continue
		}
		if echo, isProbe := handlePathProbe(plain); isProbe {
			h.sendStatelessSRTP(peer, cand.outCipher, echo)
			return
		}
		if bytes.HasPrefix(plain, []byte("GETCONF:")) {
			h.handleNewGetconf(peer, cand.inCipher, cand.outCipher, cand.user, plain, true, seq)
			return
		}
		// Authenticated packet that isn't PATH_PROBE or GETCONF: ignore without creating session.
		return
	}
}

func (h *Inbound) handleNewGetconf(
	peer netip.AddrPort,
	inCipher *srtpCipher,
	outCipher *srtpCipher,
	keyUser *userRecord,
	plain []byte,
	hasSeq bool,
	seq uint16,
) {
	fallbackPass := ""
	if keyUser != nil {
		fallbackPass = keyUser.password
	}
	req := parseGetconf(plain, fallbackPass)
	if req.errCode != "" {
		h.sendStatelessSRTP(peer, outCipher, []byte(req.errCode))
		return
	}

	h.mu.Lock()
	user, ok := h.users.byPassword[req.password]
	if !ok || (keyUser != nil && !secretEqual(keyUser.password, req.password)) {
		h.mu.Unlock()
		h.sendStatelessSRTP(peer, outCipher, []byte("DENIED:wrong_password"))
		return
	}

	sess := &workerSession{
		peer:      peer,
		inCipher:  inCipher,
		outCipher: outCipher,
		out:       newOutState(),
		user:      user,
	}
	sess.lastInbound.Store(time.Now().UnixNano())
	if hasSeq {
		sess.replay.accept(seq)
	}
	resp := h.admitGetconfLocked(sess, user, req)
	if old := h.sessionsByPeer[peer]; old != nil && old != sess {
		h.removeSessionLocked(old)
	}
	h.sessionsByPeer[peer] = sess
	h.mu.Unlock()

	h.sendSRTP(sess, []byte(resp))
}

func (h *Inbound) applyGetconf(sess *workerSession, plain []byte) {
	h.mu.Lock()
	fallbackPass := ""
	if sess.user != nil {
		fallbackPass = sess.user.password
	}
	req := parseGetconf(plain, fallbackPass)
	if req.errCode != "" {
		h.mu.Unlock()
		h.sendSRTP(sess, []byte(req.errCode))
		return
	}
	user, ok := h.users.byPassword[req.password]
	if !ok || (sess.user != nil && !secretEqual(sess.user.password, req.password)) {
		h.mu.Unlock()
		h.sendSRTP(sess, []byte("DENIED:wrong_password"))
		return
	}
	resp := h.admitGetconfLocked(sess, user, req)
	h.mu.Unlock()

	h.sendSRTP(sess, []byte(resp))
}

func (h *Inbound) admitGetconfLocked(sess *workerSession, user *userRecord, req getconfRequest) string {
	ep, exists := h.epochsByUser[user.password]
	if !exists || ep.generationID != req.generationID || ep.sessionSalt != req.sessionSalt {
		// Retire old epoch worker sessions for this user.
		for p, s := range h.sessionsByPeer {
			if s != sess && s.user != nil && s.user.password == user.password {
				h.removeSessionLocked(s)
				delete(h.sessionsByPeer, p)
			}
		}
		ep = &userEpoch{
			generationID: req.generationID,
			sessionSalt:  req.sessionSalt,
		}
		h.epochsByUser[user.password] = ep
	} else {
		// Duplicate worker_id in same epoch replaces previous endpoint for that worker.
		for p, s := range h.sessionsByPeer {
			if s != sess && s.user != nil && s.user.password == user.password && s.workerID == req.workerID {
				h.removeSessionLocked(s)
				delete(h.sessionsByPeer, p)
			}
		}
	}

	effectiveDesired := uint16(minDesiredWorkers)
	if sess.desiredCount >= minDesiredWorkers && sess.desiredCount <= maxStreamWorkers {
		effectiveDesired = sess.desiredCount
	} else if ep.desiredCount >= minDesiredWorkers && ep.desiredCount <= maxStreamWorkers {
		effectiveDesired = ep.desiredCount
	} else if req.desiredCount > 0 {
		effectiveDesired = req.desiredCount
	}
	if user.maxWorkers > 0 && effectiveDesired > user.maxWorkers {
		effectiveDesired = user.maxWorkers
	}
	if effectiveDesired == 0 {
		effectiveDesired = 1
	}
	ep.desiredCount = effectiveDesired

	sess.user = user
	sess.generationID = req.generationID
	sess.sessionSalt = req.sessionSalt
	sess.workerID = req.workerID
	sess.desiredCount = effectiveDesired

	if req.workerID <= effectiveDesired {
		h.activateWorkerLocked(sess, user)
	}
	return fmt.Sprintf("TUNCONF:%s:%s:%s:stream-v1:workers=%d", user.ip4Addr, h.dns, req.clientPort, effectiveDesired)
}

func (h *Inbound) activateWorkerLocked(sess *workerSession, user *userRecord) {
	sess.tunnelActive = true
	workers := h.workersByIPv4[user.ip4]
	if !slices.Contains(workers, sess) {
		h.workersByIPv4[user.ip4] = append(workers, sess)
	}
	if _, ok := h.rrByIPv4[user.ip4]; !ok {
		h.rrByIPv4[user.ip4] = &atomic.Uint64{}
	}
	if _, ok := h.fragIDByIPv4[user.ip4]; !ok {
		h.fragIDByIPv4[user.ip4] = &atomic.Uint32{}
	}
}

func (h *Inbound) removeSessionLocked(sess *workerSession) {
	sess.closed.Store(true)
	if sess.user == nil {
		return
	}
	ip4 := sess.user.ip4
	workers := h.workersByIPv4[ip4]
	if len(workers) == 0 {
		return
	}
	filtered := workers[:0]
	for _, w := range workers {
		if w != sess {
			filtered = append(filtered, w)
		}
	}
	if len(filtered) == 0 {
		delete(h.workersByIPv4, ip4)
	} else {
		clear(workers[len(filtered):])
		h.workersByIPv4[ip4] = filtered
	}
}

func (h *Inbound) handleReady(sess *workerSession) {
	h.mu.Lock()
	if !sess.tunnelActive && sess.user != nil {
		if _, hasEpoch := h.epochsByUser[sess.user.password]; hasEpoch {
			h.activateWorkerLocked(sess, sess.user)
		}
	}
	h.mu.Unlock()
	h.sendSRTP(sess, []byte("READY_OK"))
}

func (h *Inbound) handleGetworkers(sess *workerSession, plain []byte) {
	h.mu.Lock()
	fallbackPass := ""
	if sess.user != nil {
		fallbackPass = sess.user.password
	}
	pass, requested, errCode := parseGetworkers(plain, fallbackPass)
	if errCode != "" {
		h.mu.Unlock()
		h.sendSRTP(sess, []byte(errCode))
		return
	}
	user, ok := h.users.byPassword[pass]
	if !ok || (sess.user != nil && !secretEqual(sess.user.password, pass)) {
		h.mu.Unlock()
		h.sendSRTP(sess, []byte("DENIED:wrong_password"))
		return
	}
	limit := user.maxWorkers
	agreed := requested
	if agreed < minDesiredWorkers {
		agreed = minDesiredWorkers
	}
	if limit > 0 && agreed > limit {
		agreed = limit
	}
	sess.desiredCount = agreed
	if ep, ok := h.epochsByUser[user.password]; ok {
		ep.desiredCount = agreed
	}
	for _, w := range h.workersByIPv4[user.ip4] {
		w.desiredCount = agreed
	}
	resp := fmt.Sprintf("TUNWORKERS:%d:%d", agreed, limit)
	h.mu.Unlock()

	h.sendSRTP(sess, []byte(resp))
}

func (h *Inbound) handleDisconnect(sess *workerSession, plain []byte) {
	h.mu.Lock()
	fallbackPass := ""
	if sess.user != nil {
		fallbackPass = sess.user.password
	}
	pass, targetSalt, errCode := parseDisconnect(plain, fallbackPass)
	if errCode != "" {
		h.mu.Unlock()
		h.sendSRTP(sess, []byte(errCode))
		return
	}
	if sess.user == nil || !secretEqual(sess.user.password, pass) || sess.sessionSalt != targetSalt {
		h.mu.Unlock()
		h.sendSRTP(sess, []byte("DENIED:not_owner"))
		return
	}
	ep := h.epochsByUser[pass]
	if ep == nil || ep.sessionSalt != targetSalt {
		h.mu.Unlock()
		h.sendSRTP(sess, []byte("DENIED:not_owner"))
		return
	}

	delete(h.epochsByUser, pass)
	for p, s := range h.sessionsByPeer {
		if s == sess || (s.user != nil && secretEqual(s.user.password, pass)) {
			h.removeSessionLocked(s)
			delete(h.sessionsByPeer, p)
		}
	}
	h.mu.Unlock()

	h.sendSRTPForce(sess, []byte("OK:disconnected"))
}

func (h *Inbound) handleUplinkData(sess *workerSession, plain []byte) {
	h.mu.RLock()
	active := sess.tunnelActive && sess.user != nil
	var (
		ip4    [4]byte
		ip6    [16]byte
		hasIP6 bool
	)
	if active {
		ip4 = sess.user.ip4
		ip6 = sess.user.ip6
		hasIP6 = sess.user.hasIP6
	}
	h.mu.RUnlock()

	if !active || h.stack == nil {
		return
	}
	peerKey := uint64(binary.BigEndian.Uint32(ip4[:]))
	now := time.Now()
	offset := 0
	for offset < len(plain) {
		rem := plain[offset:]
		if len(rem) == 0 {
			break
		}
		switch {
		case rem[0] == csqttFragMagic:
			if len(rem) < fragHeaderLen {
				return
			}
			hdr, ok := decodeFragHeader(rem)
			if !ok {
				return
			}
			chunkLen := maxFragPayload
			if hdr.fragIdx+1 == hdr.totalFrags {
				chunkLen = int(hdr.totalLen) - int(hdr.fragIdx)*maxFragPayload
			}
			fragTotal := fragHeaderLen + chunkLen
			if fragTotal > len(rem) {
				return
			}
			h.reassembler.processFragment(peerKey, rem[:fragTotal], now, func(assembled []byte) {
				if uplinkSourceMatches(assembled, ip4, ip6, hasIP6) {
					h.stack.Inject(assembled)
				}
			})
			offset += fragTotal
		case rem[0]>>4 == 4:
			if len(rem) < 20 {
				return
			}
			totalLen := int(binary.BigEndian.Uint16(rem[2:4]))
			if totalLen < 20 || totalLen > len(rem) {
				return
			}
			pkt := rem[:totalLen]
			if uplinkSourceMatches(pkt, ip4, ip6, hasIP6) {
				h.stack.Inject(pkt)
			}
			offset += totalLen
		case rem[0]>>4 == 6:
			if len(rem) < 40 {
				return
			}
			totalLen := 40 + int(binary.BigEndian.Uint16(rem[4:6]))
			if totalLen > len(rem) {
				return
			}
			pkt := rem[:totalLen]
			if uplinkSourceMatches(pkt, ip4, ip6, hasIP6) {
				h.stack.Inject(pkt)
			}
			offset += totalLen
		default:
			return
		}
	}
}

func (h *Inbound) lookupUserBySource(addr netip.Addr) string {
	if !addr.IsValid() {
		return ""
	}
	unmapped := addr.Unmap()
	h.mu.RLock()
	defer h.mu.RUnlock()
	if unmapped.Is4() {
		if u := h.users.byIPv4[unmapped.As4()]; u != nil {
			return u.name
		}
	} else if unmapped.Is6() {
		if u := h.users.byIPv6[unmapped.As16()]; u != nil {
			return u.name
		}
	}
	return ""
}

func (h *Inbound) rewriteLocalDestination(dest M.Socksaddr) (M.Socksaddr, M.Socksaddr) {
	if dest.Addr == h.gatewayV4.Addr() {
		return M.SocksaddrFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), dest.Port), dest
	}
	if dest.Addr == h.gatewayV6.Addr() {
		return M.SocksaddrFrom(netip.IPv6Loopback(), dest.Port), dest
	}
	return dest, M.Socksaddr{}
}

func (h *Inbound) JudgeFlow(network uint8, source netip.AddrPort, destination netip.AddrPort, firstPacket []byte) tun.FlowVerdict {
	if destination.Addr() == h.gatewayV4.Addr() || destination.Addr() == h.gatewayV6.Addr() {
		return tun.FlowVerdict{Action: tun.ActionAccept}
	}
	return adapter.JudgeFlow(h.router, adapter.InboundContext{
		Inbound:     h.Tag(),
		InboundType: h.Type(),
		User:        h.lookupUserBySource(source.Addr()),
	}, network, source, destination, firstPacket)
}

func (h *Inbound) NewDNSPacket(payload []byte, source M.Socksaddr, destination M.Socksaddr, writer N.PacketWriter) {
	ctx := log.ContextWithNewID(h.ctx)
	metadata := adapter.InboundContext{
		Inbound:     h.Tag(),
		InboundType: h.Type(),
		Network:     N.NetworkUDP,
		Source:      source,
		Destination: destination,
		Protocol:    C.ProtocolDNS,
		User:        h.lookupUserBySource(source.Addr),
	}
	if metadata.User != "" {
		h.logger.InfoContext(ctx, "[", metadata.User, "] inbound DNS packet from ", source)
	} else {
		h.logger.InfoContext(ctx, "inbound DNS packet from ", source)
	}
	h.router.HijackDNSPacket(ctx, payload, writer, metadata)
}

func (h *Inbound) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	newDest, origin := h.rewriteLocalDestination(destination)
	metadata := adapter.InboundContext{
		Inbound:           h.Tag(),
		InboundType:       h.Type(),
		Source:            source,
		Destination:       newDest,
		OriginDestination: origin,
		User:              h.lookupUserBySource(source.Addr),
	}
	if metadata.User != "" {
		h.logger.InfoContext(ctx, "[", metadata.User, "] inbound connection from ", source, " to ", metadata.Destination)
	} else {
		h.logger.InfoContext(ctx, "inbound connection from ", source, " to ", metadata.Destination)
	}
	h.router.RouteConnectionEx(ctx, conn, metadata, onClose)
}

func (h *Inbound) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	newDest, origin := h.rewriteLocalDestination(destination)
	if origin.IsValid() {
		conn = bufio.NewNATPacketConn(bufio.NewNetPacketConn(conn), origin, newDest)
	}
	metadata := adapter.InboundContext{
		Inbound:           h.Tag(),
		InboundType:       h.Type(),
		Source:            source,
		Destination:       newDest,
		OriginDestination: origin,
		User:              h.lookupUserBySource(source.Addr),
	}
	if metadata.User != "" {
		h.logger.InfoContext(ctx, "[", metadata.User, "] inbound packet connection from ", source, " to ", destination)
	} else {
		h.logger.InfoContext(ctx, "inbound packet connection from ", source, " to ", destination)
	}
	h.router.RoutePacketConnectionEx(ctx, conn, metadata, onClose)
}
