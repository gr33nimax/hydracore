package hydractl

import (
	"context"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/bufio"
	N "github.com/sagernet/sing/common/network"
)

type trafficBucket struct {
	up          atomic.Int64
	down        atomic.Int64
	connections atomic.Int64
	active      atomic.Int64
}

func (b *trafficBucket) snapshot(reset bool) TrafficStats {
	var up, down, conns int64
	if reset {
		up = b.up.Swap(0)
		down = b.down.Swap(0)
		conns = b.connections.Swap(0)
	} else {
		up = b.up.Load()
		down = b.down.Load()
		conns = b.connections.Load()
	}
	return TrafficStats{
		UpBytes:     up,
		DownBytes:   down,
		Connections: conns,
		Active:      b.active.Load(),
	}
}

type TrafficStats struct {
	UpBytes     int64 `json:"up_bytes"`
	DownBytes   int64 `json:"down_bytes"`
	Connections int64 `json:"connections"`
	Active      int64 `json:"active"`
}

type StatsResponse struct {
	Users     map[string]TrafficStats `json:"users"`
	Inbounds  map[string]TrafficStats `json:"inbounds"`
	Outbounds map[string]TrafficStats `json:"outbounds"`
}

type SessionInfo struct {
	ID          uint64 `json:"id"`
	Inbound     string `json:"inbound"`
	InboundType string `json:"inbound_type"`
	LastInbound string `json:"last_inbound,omitempty"`
	User        string `json:"user,omitempty"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Network     string `json:"network"`
	Outbound    string `json:"outbound"`
	StartedAt   string `json:"started_at"`
	UpBytes     int64  `json:"up_bytes"`
	DownBytes   int64  `json:"down_bytes"`
}

type KickFilter struct {
	IDs     []uint64 `json:"ids,omitempty"`
	User    string   `json:"user,omitempty"`
	Inbound string   `json:"inbound,omitempty"`
	All     bool     `json:"all,omitempty"`
}

type sessionEntry struct {
	id          uint64
	inbound     string
	inboundType string
	lastInbound string
	user        string
	source      string
	destination string
	network     string
	outbound    string
	startedAt   time.Time
	up          *atomic.Int64
	down        *atomic.Int64
	buckets     []*trafficBucket
	closeFn     func() error
	closed      atomic.Bool
}

func (s *sessionEntry) toInfo() SessionInfo {
	return SessionInfo{
		ID:          s.id,
		Inbound:     s.inbound,
		InboundType: s.inboundType,
		LastInbound: s.lastInbound,
		User:        s.user,
		Source:      s.source,
		Destination: s.destination,
		Network:     s.network,
		Outbound:    s.outbound,
		StartedAt:   s.startedAt.UTC().Format(time.RFC3339),
		UpBytes:     s.up.Load(),
		DownBytes:   s.down.Load(),
	}
}

var _ adapter.ConnectionTracker = (*Tracker)(nil)

type Tracker struct {
	nextID atomic.Uint64

	bucketsMu sync.RWMutex
	users     map[string]*trafficBucket
	inbounds  map[string]*trafficBucket
	outbounds map[string]*trafficBucket

	sessionsMu sync.RWMutex
	sessions   map[uint64]*sessionEntry
}

func NewTracker() *Tracker {
	return &Tracker{
		users:     make(map[string]*trafficBucket),
		inbounds:  make(map[string]*trafficBucket),
		outbounds: make(map[string]*trafficBucket),
		sessions:  make(map[uint64]*sessionEntry),
	}
}

func getOrCreateBucket(mu *sync.RWMutex, m map[string]*trafficBucket, key string) *trafficBucket {
	mu.RLock()
	bucket, ok := m[key]
	mu.RUnlock()
	if ok {
		return bucket
	}
	mu.Lock()
	bucket, ok = m[key]
	if !ok {
		bucket = &trafficBucket{}
		m[key] = bucket
	}
	mu.Unlock()
	return bucket
}

func resolveOutboundTag(metadata adapter.InboundContext, matchOutbound adapter.Outbound) string {
	if len(metadata.OutboundChain) > 0 {
		if last := metadata.OutboundChain[len(metadata.OutboundChain)-1]; last != nil {
			return last.Tag()
		}
	}
	if matchOutbound != nil {
		return matchOutbound.Tag()
	}
	return metadata.RouteOutbound
}

func (t *Tracker) newSession(metadata adapter.InboundContext, matchOutbound adapter.Outbound, defaultNetwork string) (*sessionEntry, []*atomic.Int64, []*atomic.Int64) {
	up := new(atomic.Int64)
	down := new(atomic.Int64)
	upCounters := []*atomic.Int64{up}
	downCounters := []*atomic.Int64{down}
	var buckets []*trafficBucket

	// Attribute strictly once to metadata.Inbound (never metadata.LastInbound),
	// metadata.User (auto-discovered for all users), and final outbound tag.
	if metadata.Inbound != "" {
		b := getOrCreateBucket(&t.bucketsMu, t.inbounds, metadata.Inbound)
		buckets = append(buckets, b)
		upCounters = append(upCounters, &b.up)
		downCounters = append(downCounters, &b.down)
	}
	if metadata.User != "" {
		b := getOrCreateBucket(&t.bucketsMu, t.users, metadata.User)
		buckets = append(buckets, b)
		upCounters = append(upCounters, &b.up)
		downCounters = append(downCounters, &b.down)
	}
	outboundTag := resolveOutboundTag(metadata, matchOutbound)
	if outboundTag != "" {
		b := getOrCreateBucket(&t.bucketsMu, t.outbounds, outboundTag)
		buckets = append(buckets, b)
		upCounters = append(upCounters, &b.up)
		downCounters = append(downCounters, &b.down)
	}

	network := metadata.Network
	if network == "" {
		network = defaultNetwork
	}
	source := ""
	if metadata.Source.IsValid() {
		source = metadata.Source.String()
	}
	destination := ""
	if metadata.Destination.IsValid() {
		destination = metadata.Destination.String()
	}

	entry := &sessionEntry{
		id:          t.nextID.Add(1),
		inbound:     metadata.Inbound,
		inboundType: metadata.InboundType,
		//nolint:staticcheck
		lastInbound: metadata.LastInbound,
		user:        metadata.User,
		source:      source,
		destination: destination,
		network:     network,
		outbound:    outboundTag,
		startedAt:   time.Now().UTC(),
		up:          up,
		down:        down,
		buckets:     buckets,
	}
	return entry, upCounters, downCounters
}

func (t *Tracker) registerSession(entry *sessionEntry) {
	for _, b := range entry.buckets {
		b.connections.Add(1)
		b.active.Add(1)
	}
	t.sessionsMu.Lock()
	t.sessions[entry.id] = entry
	t.sessionsMu.Unlock()
}

func (t *Tracker) unregisterSession(entry *sessionEntry) bool {
	if !entry.closed.CompareAndSwap(false, true) {
		return false
	}
	t.sessionsMu.Lock()
	delete(t.sessions, entry.id)
	t.sessionsMu.Unlock()
	for _, b := range entry.buckets {
		b.active.Add(-1)
	}
	return true
}

func (t *Tracker) RoutedConnection(_ context.Context, conn net.Conn, metadata adapter.InboundContext, _ adapter.Rule, matchOutbound adapter.Outbound) net.Conn {
	//nolint:staticcheck
	if metadata.InboundDetour != "" {
		return conn
	}
	if _, alreadyTracked := common.Cast[*trackedConn](conn); alreadyTracked {
		return conn
	}
	entry, upCounters, downCounters := t.newSession(metadata, matchOutbound, N.NetworkTCP)
	wrapped := &trackedConn{
		ExtendedConn: bufio.NewInt64CounterConn(conn, upCounters, downCounters),
		tracker:      t,
		session:      entry,
	}
	entry.closeFn = wrapped.ExtendedConn.Close
	t.registerSession(entry)
	return wrapped
}

func (t *Tracker) RoutedPacketConnection(_ context.Context, conn N.PacketConn, metadata adapter.InboundContext, _ adapter.Rule, matchOutbound adapter.Outbound) N.PacketConn {
	//nolint:staticcheck
	if metadata.InboundDetour != "" {
		return conn
	}
	if _, alreadyTracked := common.Cast[*trackedPacketConn](conn); alreadyTracked {
		return conn
	}
	entry, upCounters, downCounters := t.newSession(metadata, matchOutbound, N.NetworkUDP)
	wrapped := &trackedPacketConn{
		PacketConn: bufio.NewInt64CounterPacketConn(conn, upCounters, nil, downCounters, nil),
		tracker:    t,
		session:    entry,
	}
	entry.closeFn = wrapped.PacketConn.Close
	t.registerSession(entry)
	return wrapped
}

func (t *Tracker) RoutedFlow(_ context.Context, metadata adapter.InboundContext, _ adapter.Rule, matchOutbound adapter.Outbound) tun.FlowTracker {
	//nolint:staticcheck
	if metadata.InboundDetour != "" {
		return nil
	}
	entry, upCounters, downCounters := t.newSession(metadata, matchOutbound, "")
	flow := &trackedFlow{
		tracker:      t,
		session:      entry,
		upCounters:   upCounters,
		downCounters: downCounters,
	}
	entry.closeFn = flow.close
	return flow
}

func (t *Tracker) ActiveCount() int {
	t.sessionsMu.RLock()
	n := len(t.sessions)
	t.sessionsMu.RUnlock()
	return n
}

func (t *Tracker) Stats(reset bool) StatsResponse {
	resp := StatsResponse{
		Users:     make(map[string]TrafficStats),
		Inbounds:  make(map[string]TrafficStats),
		Outbounds: make(map[string]TrafficStats),
	}
	t.bucketsMu.RLock()
	for name, b := range t.users {
		resp.Users[name] = b.snapshot(reset)
	}
	for name, b := range t.inbounds {
		resp.Inbounds[name] = b.snapshot(reset)
	}
	for name, b := range t.outbounds {
		resp.Outbounds[name] = b.snapshot(reset)
	}
	t.bucketsMu.RUnlock()
	return resp
}

func (t *Tracker) Sessions(userFilter, inboundFilter string) []SessionInfo {
	t.sessionsMu.RLock()
	out := make([]SessionInfo, 0, len(t.sessions))
	for _, entry := range t.sessions {
		if userFilter != "" && entry.user != userFilter {
			continue
		}
		if inboundFilter != "" && entry.inbound != inboundFilter {
			continue
		}
		out = append(out, entry.toInfo())
	}
	t.sessionsMu.RUnlock()
	slices.SortFunc(out, func(a, b SessionInfo) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	return out
}

func (t *Tracker) Kick(filter KickFilter) int {
	var idSet map[uint64]struct{}
	if len(filter.IDs) > 0 {
		idSet = make(map[uint64]struct{}, len(filter.IDs))
		for _, id := range filter.IDs {
			idSet[id] = struct{}{}
		}
	}
	var targets []*sessionEntry
	t.sessionsMu.RLock()
	for _, entry := range t.sessions {
		if !filter.All {
			if len(idSet) > 0 {
				if _, ok := idSet[entry.id]; !ok {
					continue
				}
			}
			if filter.User != "" && entry.user != filter.User {
				continue
			}
			if filter.Inbound != "" && entry.inbound != filter.Inbound {
				continue
			}
		}
		targets = append(targets, entry)
	}
	t.sessionsMu.RUnlock()
	return t.closeSessions(targets)
}

func (t *Tracker) KickRemovedUsers(inboundTag string, keepUsers map[string]struct{}) int {
	var targets []*sessionEntry
	t.sessionsMu.RLock()
	for _, entry := range t.sessions {
		if entry.inbound != inboundTag || entry.user == "" {
			continue
		}
		if _, keep := keepUsers[entry.user]; keep {
			continue
		}
		targets = append(targets, entry)
	}
	t.sessionsMu.RUnlock()
	return t.closeSessions(targets)
}

func (t *Tracker) closeSessions(targets []*sessionEntry) int {
	kicked := 0
	for _, entry := range targets {
		if t.unregisterSession(entry) {
			kicked++
			if entry.closeFn != nil {
				_ = entry.closeFn()
			}
		}
	}
	return kicked
}

type trackedConn struct {
	N.ExtendedConn
	tracker *Tracker
	session *sessionEntry
}

func (c *trackedConn) Close() error {
	c.tracker.unregisterSession(c.session)
	return c.ExtendedConn.Close()
}

func (c *trackedConn) Upstream() any {
	return c.ExtendedConn
}

func (c *trackedConn) ReaderReplaceable() bool {
	return true
}

func (c *trackedConn) WriterReplaceable() bool {
	return true
}

type trackedPacketConn struct {
	N.PacketConn
	tracker *Tracker
	session *sessionEntry
}

func (c *trackedPacketConn) Close() error {
	c.tracker.unregisterSession(c.session)
	return c.PacketConn.Close()
}

func (c *trackedPacketConn) Upstream() any {
	return c.PacketConn
}

func (c *trackedPacketConn) ReaderReplaceable() bool {
	return true
}

func (c *trackedPacketConn) WriterReplaceable() bool {
	return true
}

var _ tun.FlowTracker = (*trackedFlow)(nil)

type trackedFlow struct {
	tracker      *Tracker
	session      *sessionEntry
	handleMu     sync.Mutex
	handle       tun.FlowHandle
	upCounters   []*atomic.Int64
	downCounters []*atomic.Int64
}

func (f *trackedFlow) AttachFlow(handle tun.FlowHandle) {
	f.handleMu.Lock()
	f.handle = handle
	f.handleMu.Unlock()
	f.tracker.registerSession(f.session)
}

func (f *trackedFlow) CountForward(n int) {
	delta := int64(n)
	for _, c := range f.upCounters {
		c.Add(delta)
	}
}

func (f *trackedFlow) CountReverse(n int) {
	delta := int64(n)
	for _, c := range f.downCounters {
		c.Add(delta)
	}
}

func (f *trackedFlow) FlowEstablished() {}

func (f *trackedFlow) CloseFlow(tun.FlowCloseReason) {
	f.tracker.unregisterSession(f.session)
}

func (f *trackedFlow) close() error {
	f.handleMu.Lock()
	handle := f.handle
	f.handleMu.Unlock()
	if handle != nil {
		handle.CloseFlow()
	}
	f.tracker.unregisterSession(f.session)
	return nil
}
