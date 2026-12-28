//go:build !with_call_client || with_call_server

package vk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing/common/logger"
)

const (
	defaultRoomPoolSize              = 4
	maxRoomPoolSize                  = 16
	defaultRoomPoolProbeInterval     = 6 * time.Hour
	defaultRoomPoolConfirmationDelay = 15 * time.Minute
	defaultRoomPoolMinProbeSpacing   = time.Minute
	defaultRoomPoolSlotSpacing       = time.Second
	defaultRoomPoolHealthTick        = 15 * time.Second
)

var defaultRoomPoolRejoinBackoff = []time.Duration{
	3 * time.Second,
	6 * time.Second,
	15 * time.Second,
	30 * time.Second,
}

var initialMediaSettingsPayload = []byte(`{"command":"change-media-settings","sequence":1,"mediaSettings":{"isAudioEnabled":false,"isVideoEnabled":true,"isScreenSharingEnabled":false,"isFastScreenSharingEnabled":false,"isAudioSharingEnabled":false,"isAnimojiEnabled":false}}`)

type RoomPoolOptions struct {
	Size              int
	AutoStart         bool
	RefreshInterval   time.Duration
	ProbeInterval     time.Duration
	ConfirmationDelay time.Duration
	MinProbeSpacing   time.Duration
	SlotSpacing       time.Duration
	HealthTick        time.Duration
	RejoinBackoff     []time.Duration
	PeerID            string
	Now               func() time.Time
}

type vkCredentials struct {
	header    string
	updatedAt time.Time
}

type roomSlotRuntime struct {
	generation   uint64
	cancel       context.CancelFunc
	done         chan struct{}
	session      SignalSession
	okJoinLink   string
	confirmDueAt time.Time
	status       HC.CallsRoomSlotStatus
}

type RoomPool struct {
	ctx     context.Context
	cancel  context.CancelFunc
	logger  logger.ContextLogger
	client  RoomClient
	options RoomPoolOptions
	now     func() time.Time

	creds    atomic.Pointer[vkCredentials]
	snapshot atomic.Pointer[HC.CallsRoomPoolStatus]

	mu           sync.Mutex
	authState    string
	lastError    string
	lastProbeAt  time.Time
	credsChanged chan struct{}
	slots        []*roomSlotRuntime

	rotateMu  sync.Mutex
	wg        sync.WaitGroup
	closeOnce sync.Once
	closed    atomic.Bool
}

func normalizeRoomPoolOptions(options RoomPoolOptions) (RoomPoolOptions, error) {
	if options.Size == 0 {
		options.Size = defaultRoomPoolSize
	}
	if options.Size < 1 || options.Size > maxRoomPoolSize {
		return options, fmt.Errorf("vk room pool size must be between 1 and %d", maxRoomPoolSize)
	}
	if options.ProbeInterval == 0 {
		options.ProbeInterval = defaultRoomPoolProbeInterval
	}
	if options.ConfirmationDelay == 0 {
		options.ConfirmationDelay = defaultRoomPoolConfirmationDelay
	}
	if options.MinProbeSpacing == 0 {
		options.MinProbeSpacing = defaultRoomPoolMinProbeSpacing
	}
	if options.SlotSpacing == 0 {
		options.SlotSpacing = defaultRoomPoolSlotSpacing
	}
	if options.HealthTick == 0 {
		options.HealthTick = defaultRoomPoolHealthTick
		if options.ProbeInterval > 0 && options.ProbeInterval/2 < options.HealthTick && options.ProbeInterval/2 > 0 {
			options.HealthTick = options.ProbeInterval / 2
		}
	}
	if len(options.RejoinBackoff) == 0 {
		options.RejoinBackoff = defaultRoomPoolRejoinBackoff
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	return options, nil
}

func NewRoomPool(parent context.Context, client RoomClient, log logger.ContextLogger, options RoomPoolOptions) (*RoomPool, error) {
	if client == nil {
		return nil, errors.New("vk room pool: missing room client")
	}
	if log == nil {
		log = logger.NOP()
	}
	normalized, err := normalizeRoomPoolOptions(options)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	slots := make([]*roomSlotRuntime, normalized.Size)
	for i := range slots {
		slots[i] = &roomSlotRuntime{
			status: HC.CallsRoomSlotStatus{
				Slot:  i + 1,
				State: "empty",
			},
		}
	}
	p := &RoomPool{
		ctx:          ctx,
		cancel:       cancel,
		logger:       log,
		client:       client,
		options:      normalized,
		now:          normalized.Now,
		authState:    "missing",
		credsChanged: make(chan struct{}),
		slots:        slots,
	}
	p.mu.Lock()
	p.publishSnapshotLocked()
	p.mu.Unlock()
	return p, nil
}

func (p *RoomPool) SeedCredentials(cookieHeader string) error {
	validated, err := validateCookieHeader(cookieHeader)
	if err != nil {
		return err
	}
	p.creds.Store(&vkCredentials{
		header:    validated,
		updatedAt: p.now().UTC(),
	})
	p.mu.Lock()
	p.authState = "valid"
	p.lastError = ""
	p.notifyCredsChangedLocked()
	p.publishSnapshotLocked()
	p.mu.Unlock()
	return nil
}

func (p *RoomPool) Start() {
	if p.closed.Load() {
		return
	}
	if p.options.ProbeInterval > 0 {
		p.wg.Add(1)
		go p.healthLoop()
	}
	if p.options.RefreshInterval > 0 {
		p.wg.Add(1)
		go p.refreshLoop()
	}
	if p.options.AutoStart && p.creds.Load() != nil {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			if !p.rotateMu.TryLock() {
				return
			}
			defer p.rotateMu.Unlock()
			_ = p.bootstrapEmptyLocked(p.ctx)
		}()
	}
}

func (p *RoomPool) Close() error {
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		p.cancel()
		p.mu.Lock()
		sessions := make([]SignalSession, 0, len(p.slots))
		cancels := make([]context.CancelFunc, 0, len(p.slots))
		for _, slot := range p.slots {
			if slot.cancel != nil {
				cancels = append(cancels, slot.cancel)
				slot.cancel = nil
			}
			if slot.session != nil {
				sessions = append(sessions, slot.session)
				slot.session = nil
			}
		}
		p.notifyCredsChangedLocked()
		p.mu.Unlock()
		for _, cancel := range cancels {
			cancel()
		}
		for _, sess := range sessions {
			_ = sess.Close()
		}
		p.wg.Wait()
	})
	return nil
}

func (p *RoomPool) Status() HC.CallsRoomPoolStatus {
	snap := p.snapshot.Load()
	if snap == nil {
		return HC.CallsRoomPoolStatus{
			State:      "unconfigured",
			AuthState:  "missing",
			PoolSize:   p.options.Size,
			JoinLinks:  []string{},
			JoinTokens: []string{},
			Slots:      []HC.CallsRoomSlotStatus{},
		}
	}
	return clonePoolStatus(*snap)
}

func clonePoolStatus(src HC.CallsRoomPoolStatus) HC.CallsRoomPoolStatus {
	out := src
	out.JoinLinks = append([]string{}, src.JoinLinks...)
	out.JoinTokens = append([]string{}, src.JoinTokens...)
	out.Slots = append([]HC.CallsRoomSlotStatus{}, src.Slots...)
	return out
}

func (p *RoomPool) notifyCredsChangedLocked() {
	close(p.credsChanged)
	p.credsChanged = make(chan struct{})
}

func (p *RoomPool) credsChangedCh() <-chan struct{} {
	p.mu.Lock()
	ch := p.credsChanged
	p.mu.Unlock()
	return ch
}

func (p *RoomPool) publishSnapshotLocked() {
	slots := make([]HC.CallsRoomSlotStatus, len(p.slots))
	joinLinks := make([]string, 0, len(p.slots))
	joinTokens := make([]string, 0, len(p.slots))
	activeCount := 0
	for i, slot := range p.slots {
		slots[i] = slot.status
		if slot.status.JoinLink != "" {
			joinLinks = append(joinLinks, slot.status.JoinLink)
		}
		if slot.status.JoinToken != "" {
			joinTokens = append(joinTokens, slot.status.JoinToken)
		}
		if slot.status.State == "active" {
			activeCount++
		}
	}
	state := p.computePoolStateLocked(activeCount)
	snap := HC.CallsRoomPoolStatus{
		State:       state,
		AuthState:   p.authState,
		PoolSize:    len(p.slots),
		ActiveCount: activeCount,
		JoinLinks:   joinLinks,
		JoinTokens:  joinTokens,
		UpdatedAt:   p.now().UTC(),
		LastError:   p.lastError,
		Slots:       slots,
	}
	p.snapshot.Store(&snap)
}

func (p *RoomPool) computePoolStateLocked(activeCount int) string {
	switch p.authState {
	case "missing":
		return "unconfigured"
	case "auth_expired":
		return "auth_expired"
	}
	if activeCount == len(p.slots) {
		return "ready"
	}
	if activeCount > 0 {
		return "degraded"
	}
	if p.lastError != "" {
		return "degraded"
	}
	return "starting"
}

func (p *RoomPool) SetCredentials(ctx context.Context, cookieHeader string, validate bool, bootstrap bool) (HC.CallsRoomPoolStatus, error) {
	validated, err := validateCookieHeader(cookieHeader)
	if err != nil {
		return p.Status(), err
	}
	if !p.rotateMu.TryLock() {
		return p.Status(), HC.ErrCallsPoolBusy
	}
	defer p.rotateMu.Unlock()

	if validate {
		if err := p.client.ValidateCredentials(ctx, validated); err != nil {
			if errors.Is(err, HC.ErrCallsAuthExpired) {
				p.mu.Lock()
				if p.creds.Load() == nil {
					p.authState = "auth_expired"
				}
				p.lastError = "credentials validation failed: auth expired"
				p.publishSnapshotLocked()
				p.mu.Unlock()
				return p.Status(), HC.ErrCallsAuthExpired
			}
			p.mu.Lock()
			p.lastError = sanitizePoolError(err)
			p.publishSnapshotLocked()
			p.mu.Unlock()
			return p.Status(), err
		}
	}

	p.creds.Store(&vkCredentials{
		header:    validated,
		updatedAt: p.now().UTC(),
	})
	p.mu.Lock()
	p.authState = "valid"
	p.lastError = ""
	for _, slot := range p.slots {
		if slot.status.State == "auth_expired" {
			if slot.status.JoinLink != "" {
				slot.status.State = "reconnecting"
			} else {
				slot.status.State = "empty"
			}
			slot.status.Error = ""
		}
	}
	p.notifyCredsChangedLocked()
	p.publishSnapshotLocked()
	p.mu.Unlock()
	p.logger.Info("vk-pool: credentials updated")

	if bootstrap {
		err = p.bootstrapEmptyLocked(ctx)
		return p.Status(), err
	}
	return p.Status(), nil
}

func (p *RoomPool) bootstrapEmptyLocked(ctx context.Context) error {
	var firstErr error
	createdAny := false
	for i := 0; i < len(p.slots); i++ {
		p.mu.Lock()
		active := p.slots[i].status.State == "active"
		p.mu.Unlock()
		if active {
			continue
		}
		if createdAny && p.options.SlotSpacing > 0 {
			if err := sleepContext(ctx, p.options.SlotSpacing); err != nil {
				if firstErr == nil {
					firstErr = err
				}
				break
			}
		}
		if err := p.replaceSlotLocked(ctx, i); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if errors.Is(err, HC.ErrCallsAuthExpired) || ctx.Err() != nil {
				break
			}
			continue
		}
		createdAny = true
	}
	return firstErr
}

func (p *RoomPool) Rotate(ctx context.Context, slot int) (HC.CallsRoomPoolStatus, error) {
	if slot < 0 || slot > len(p.slots) {
		return p.Status(), HC.ErrCallsInvalidSlot
	}
	if !p.rotateMu.TryLock() {
		return p.Status(), HC.ErrCallsPoolBusy
	}
	defer p.rotateMu.Unlock()

	if p.creds.Load() == nil {
		return p.Status(), HC.ErrCallsCredentialsMissing
	}
	if slot > 0 {
		err := p.replaceSlotLocked(ctx, slot-1)
		return p.Status(), err
	}
	var firstErr error
	for i := 0; i < len(p.slots); i++ {
		if i > 0 && p.options.SlotSpacing > 0 {
			if err := sleepContext(ctx, p.options.SlotSpacing); err != nil {
				if firstErr == nil {
					firstErr = err
				}
				break
			}
		}
		if err := p.replaceSlotLocked(ctx, i); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if errors.Is(err, HC.ErrCallsAuthExpired) || ctx.Err() != nil {
				break
			}
		}
	}
	return p.Status(), firstErr
}

func (p *RoomPool) markAuthExpiredLocked(errMsg string) {
	p.authState = "auth_expired"
	p.lastError = errMsg
	p.publishSnapshotLocked()
}

func (p *RoomPool) replaceSlotLocked(ctx context.Context, idx int) error {
	cred := p.creds.Load()
	if cred == nil {
		return HC.ErrCallsCredentialsMissing
	}
	slotNum := idx + 1

	p.mu.Lock()
	if p.slots[idx].status.State == "empty" {
		p.slots[idx].status.State = "starting"
		p.publishSnapshotLocked()
	}
	p.mu.Unlock()

	created, err := p.client.CreateRoom(ctx, cred.header, p.options.PeerID)
	if err != nil {
		sanitized := sanitizePoolError(err)
		p.mu.Lock()
		if errors.Is(err, HC.ErrCallsAuthExpired) {
			p.markAuthExpiredLocked("auth expired while creating room")
			if p.slots[idx].status.JoinLink == "" {
				p.slots[idx].status.State = "auth_expired"
			}
			p.slots[idx].status.Error = "auth expired"
			p.publishSnapshotLocked()
			p.mu.Unlock()
			p.logger.Warn("vk-pool: auth expired while creating room for slot ", slotNum)
			return HC.ErrCallsAuthExpired
		}
		p.lastError = sanitized
		p.slots[idx].status.Error = sanitized
		if p.slots[idx].status.State == "starting" {
			p.slots[idx].status.State = "degraded"
		}
		p.publishSnapshotLocked()
		p.mu.Unlock()
		p.logger.Warn("vk-pool: create room failed for slot ", slotNum, ": ", sanitized)
		return err
	}

	p.mu.Lock()
	duplicate := false
	for otherIdx, other := range p.slots {
		if otherIdx != idx && other.status.JoinToken != "" && other.status.JoinToken == created.JoinToken {
			duplicate = true
			break
		}
	}
	p.mu.Unlock()
	if duplicate {
		err = errors.New("created VK room duplicates an existing slot")
		p.mu.Lock()
		p.lastError = err.Error()
		p.slots[idx].status.Error = err.Error()
		if p.slots[idx].status.State == "starting" {
			p.slots[idx].status.State = "degraded"
		}
		p.publishSnapshotLocked()
		p.mu.Unlock()
		return err
	}

	slotCtx, slotCancel := context.WithCancel(p.ctx)
	sess, err := p.client.ConnectSignal(slotCtx, JoinedRoom{
		WSEndpoint: created.WSEndpoint,
		WtEndpoint: created.WtEndpoint,
	})
	if err != nil {
		slotCancel()
		sanitized := sanitizePoolError(err)
		p.mu.Lock()
		p.lastError = sanitized
		p.slots[idx].status.Error = sanitized
		if p.slots[idx].status.State == "starting" {
			p.slots[idx].status.State = "degraded"
		}
		p.publishSnapshotLocked()
		p.mu.Unlock()
		p.logger.Warn("vk-pool: connect signal failed for slot ", slotNum, ": ", sanitized)
		return err
	}
	if err := sess.Send(initialMediaSettingsPayload); err != nil {
		_ = sess.Close()
		slotCancel()
		sanitized := "failed to send initial media settings"
		p.mu.Lock()
		p.lastError = sanitized
		p.slots[idx].status.Error = sanitized
		if p.slots[idx].status.State == "starting" {
			p.slots[idx].status.State = "degraded"
		}
		p.publishSnapshotLocked()
		p.mu.Unlock()
		p.logger.Warn("vk-pool: ", sanitized, " for slot ", slotNum)
		return errors.New(sanitized)
	}

	now := p.now().UTC()
	done := make(chan struct{})
	p.mu.Lock()
	slot := p.slots[idx]
	oldCancel := slot.cancel
	oldDone := slot.done
	oldSession := slot.session

	slot.generation++
	generation := slot.generation
	slot.cancel = slotCancel
	slot.done = done
	slot.session = sess
	slot.okJoinLink = created.OKJoinLink
	slot.confirmDueAt = time.Time{}
	slot.status = HC.CallsRoomSlotStatus{
		Slot:                slotNum,
		State:               "active",
		JoinLink:            created.JoinLink,
		JoinToken:           created.JoinToken,
		CreatedAt:           now,
		LastConnectedAt:     now,
		ConfirmationPending: false,
	}
	p.authState = "valid"
	p.lastError = ""
	p.publishSnapshotLocked()
	p.mu.Unlock()

	p.logger.Info("vk-pool: slot ", slotNum, " active room#", joinTokenFingerprint(created.JoinToken))

	p.wg.Add(1)
	go p.runSlotKeepalive(idx, generation, slotCtx, done, sess, created.OKJoinLink)

	if oldCancel != nil {
		oldCancel()
	}
	if oldSession != nil {
		_ = oldSession.Close()
	}
	if oldDone != nil {
		select {
		case <-oldDone:
		case <-time.After(2 * time.Second):
		}
	}
	return nil
}

func (p *RoomPool) isCurrentGeneration(idx int, generation uint64) bool {
	p.mu.Lock()
	ok := p.slots[idx].generation == generation
	p.mu.Unlock()
	return ok
}

func (p *RoomPool) runSlotKeepalive(idx int, generation uint64, ctx context.Context, done chan struct{}, sess SignalSession, okJoinLink string) {
	defer p.wg.Done()
	defer close(done)
	slotNum := idx + 1
	current := sess

	for {
		for {
			msg, err := current.Recv(ctx)
			if err != nil {
				_ = current.Close()
				if ctx.Err() != nil {
					return
				}
				break
			}
			if string(msg) == "ping" {
				_ = current.Send([]byte("pong"))
				continue
			}
			if isClosedConversationMessage(msg) {
				_ = current.Close()
				break
			}
		}

		if !p.isCurrentGeneration(idx, generation) || ctx.Err() != nil {
			return
		}
		p.mu.Lock()
		if p.slots[idx].generation == generation {
			p.slots[idx].session = nil
			p.slots[idx].status.State = "reconnecting"
			p.publishSnapshotLocked()
		}
		p.mu.Unlock()

		// Rejoin loop with backoff.
		attempt := 0
		rejoined := false
		for !rejoined {
			if !p.isCurrentGeneration(idx, generation) || ctx.Err() != nil {
				return
			}
			delay := p.rejoinDelay(attempt)
			attempt++
			if delay > 0 {
				if err := sleepContext(ctx, delay); err != nil {
					return
				}
			}
			cred := p.creds.Load()
			if cred == nil {
				waitCh := p.credsChangedCh()
				select {
				case <-waitCh:
					attempt = 0
					continue
				case <-ctx.Done():
					return
				}
			}
			joined, err := p.client.JoinRoom(ctx, cred.header, okJoinLink)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if errors.Is(err, HC.ErrCallsAuthExpired) {
					waitCh := p.credsChangedCh()
					p.mu.Lock()
					if p.slots[idx].generation == generation {
						p.markAuthExpiredLocked("auth expired while rejoining room")
						p.slots[idx].status.State = "auth_expired"
						p.slots[idx].status.Error = "auth expired"
						p.publishSnapshotLocked()
					}
					p.mu.Unlock()
					p.logger.Warn("vk-pool: auth expired while rejoining slot ", slotNum)
					select {
					case <-waitCh:
						attempt = 0
						continue
					case <-ctx.Done():
						return
					}
				}
				if errors.Is(err, errVKRoomDead) {
					p.mu.Lock()
					if p.slots[idx].generation == generation {
						p.slots[idx].status.State = "degraded"
						p.slots[idx].status.Error = "room closed"
						p.publishSnapshotLocked()
					}
					p.mu.Unlock()
					p.wg.Add(1)
					go func() {
						defer p.wg.Done()
						p.replaceSlotIfCurrent(idx, generation)
					}()
					return
				}
				p.mu.Lock()
				if p.slots[idx].generation == generation {
					p.slots[idx].status.Error = sanitizePoolError(err)
					p.publishSnapshotLocked()
				}
				p.mu.Unlock()
				continue
			}

			nextSess, dialErr := p.client.ConnectSignal(ctx, *joined)
			if dialErr != nil {
				if ctx.Err() != nil {
					return
				}
				p.mu.Lock()
				if p.slots[idx].generation == generation {
					p.slots[idx].status.Error = sanitizePoolError(dialErr)
					p.publishSnapshotLocked()
				}
				p.mu.Unlock()
				continue
			}
			if sendErr := nextSess.Send(initialMediaSettingsPayload); sendErr != nil {
				_ = nextSess.Close()
				continue
			}

			p.mu.Lock()
			if p.slots[idx].generation != generation || ctx.Err() != nil {
				p.mu.Unlock()
				_ = nextSess.Close()
				return
			}
			p.slots[idx].session = nextSess
			p.slots[idx].status.State = "active"
			p.slots[idx].status.LastConnectedAt = p.now().UTC()
			p.slots[idx].status.Error = ""
			p.authState = "valid"
			p.publishSnapshotLocked()
			p.mu.Unlock()

			current = nextSess
			rejoined = true
		}
	}
}

func (p *RoomPool) replaceSlotIfCurrent(idx int, expectedGeneration uint64) {
	if !p.rotateMu.TryLock() {
		return
	}
	defer p.rotateMu.Unlock()
	if !p.isCurrentGeneration(idx, expectedGeneration) || p.ctx.Err() != nil {
		return
	}
	_ = p.replaceSlotLocked(p.ctx, idx)
}

func (p *RoomPool) rejoinDelay(attempt int) time.Duration {
	if len(p.options.RejoinBackoff) == 0 {
		return 3 * time.Second
	}
	if attempt >= len(p.options.RejoinBackoff) {
		return p.options.RejoinBackoff[len(p.options.RejoinBackoff)-1]
	}
	return p.options.RejoinBackoff[attempt]
}

func isClosedConversationMessage(raw []byte) bool {
	var msg struct {
		Type         string `json:"type"`
		Notification string `json:"notification"`
	}
	if err := json.Unmarshal(raw, &msg); err != nil {
		return false
	}
	return msg.Type == "notification" && msg.Notification == "closed-conversation"
}

func (p *RoomPool) healthLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(p.options.HealthTick)
	defer ticker.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.runHealthStep(p.ctx)
		}
	}
}

func (p *RoomPool) runHealthStep(ctx context.Context) {
	now := p.now().UTC()
	p.mu.Lock()
	if !p.lastProbeAt.IsZero() && now.Sub(p.lastProbeAt) < p.options.MinProbeSpacing {
		p.mu.Unlock()
		return
	}
	selectedIdx := -1
	confirmation := false
	// Prioritize confirmation probes due for a previously flagged dead room.
	for i, slot := range p.slots {
		if slot.status.JoinLink != "" && !slot.confirmDueAt.IsZero() && !now.Before(slot.confirmDueAt) {
			selectedIdx = i
			confirmation = true
			break
		}
	}
	if selectedIdx < 0 {
		var oldest time.Time
		for i, slot := range p.slots {
			if slot.status.JoinLink == "" || slot.status.State != "active" {
				continue
			}
			last := slot.status.LastProbeAt
			if !last.IsZero() && now.Sub(last) < p.options.ProbeInterval {
				continue
			}
			if selectedIdx < 0 || last.Before(oldest) {
				selectedIdx = i
				oldest = last
			}
		}
	}
	if selectedIdx < 0 {
		p.mu.Unlock()
		return
	}
	joinLink := p.slots[selectedIdx].status.JoinLink
	joinToken := p.slots[selectedIdx].status.JoinToken
	p.lastProbeAt = now
	p.mu.Unlock()

	outcome := p.client.ProbeRoom(ctx, joinLink)
	recordedAt := p.now().UTC()
	shouldReplace := false

	p.mu.Lock()
	slot := p.slots[selectedIdx]
	if slot.status.JoinToken == joinToken {
		slot.status.LastProbeAt = recordedAt
		slot.status.LastProbeOutcome = string(outcome)
		switch outcome {
		case RoomProbeDead:
			if confirmation {
				slot.status.ConfirmationPending = false
				slot.confirmDueAt = time.Time{}
				shouldReplace = true
			} else {
				slot.status.ConfirmationPending = true
				slot.confirmDueAt = recordedAt.Add(p.options.ConfirmationDelay)
			}
		case RoomProbeHealthy:
			slot.status.ConfirmationPending = false
			slot.confirmDueAt = time.Time{}
		default:
			// Transient/external outcomes (rate_limited, captcha, network, error)
			// never evict a room.
		}
		p.publishSnapshotLocked()
	}
	p.mu.Unlock()

	if shouldReplace {
		if !p.rotateMu.TryLock() {
			return
		}
		defer p.rotateMu.Unlock()
		p.mu.Lock()
		sameRoom := p.slots[selectedIdx].status.JoinToken == joinToken
		p.mu.Unlock()
		if !sameRoom || ctx.Err() != nil {
			return
		}
		p.logger.Info("vk-pool: replacing confirmed-dead room in slot ", selectedIdx+1)
		_ = p.replaceSlotLocked(ctx, selectedIdx)
	}
}

func (p *RoomPool) refreshLoop() {
	defer p.wg.Done()
	tick := p.options.RefreshInterval / 4
	if tick < time.Second {
		tick = time.Second
	}
	if tick > time.Minute {
		tick = time.Minute
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			if p.creds.Load() == nil {
				continue
			}
			now := p.now().UTC()
			p.mu.Lock()
			expired := p.authState == "auth_expired"
			due := false
			for _, slot := range p.slots {
				if slot.status.State == "active" && !slot.status.CreatedAt.IsZero() && now.Sub(slot.status.CreatedAt) >= p.options.RefreshInterval {
					due = true
					break
				}
			}
			p.mu.Unlock()
			if expired || !due {
				continue
			}
			if !p.rotateMu.TryLock() {
				continue
			}
			for i := 0; i < len(p.slots); i++ {
				if p.ctx.Err() != nil {
					break
				}
				p.mu.Lock()
				slotDue := p.slots[i].status.State == "active" && !p.slots[i].status.CreatedAt.IsZero() && p.now().UTC().Sub(p.slots[i].status.CreatedAt) >= p.options.RefreshInterval
				p.mu.Unlock()
				if !slotDue {
					continue
				}
				if err := p.replaceSlotLocked(p.ctx, i); errors.Is(err, HC.ErrCallsAuthExpired) {
					break
				}
				if i+1 < len(p.slots) && p.options.SlotSpacing > 0 {
					if err := sleepContext(p.ctx, p.options.SlotSpacing); err != nil {
						break
					}
				}
			}
			p.rotateMu.Unlock()
		}
	}
}

func sanitizePoolError(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, HC.ErrCallsAuthExpired):
		return HC.ErrCallsAuthExpired.Error()
	case errors.Is(err, HC.ErrCallsFloodControl):
		return HC.ErrCallsFloodControl.Error()
	case errors.Is(err, HC.ErrCallsCaptchaRequired):
		return HC.ErrCallsCaptchaRequired.Error()
	case errors.Is(err, HC.ErrCallsPoolBusy):
		return HC.ErrCallsPoolBusy.Error()
	case errors.Is(err, HC.ErrCallsCredentialsMissing):
		return HC.ErrCallsCredentialsMissing.Error()
	case errors.Is(err, HC.ErrCallsInvalidSlot):
		return HC.ErrCallsInvalidSlot.Error()
	case errors.Is(err, errVKRoomDead):
		return "vk call room is closed or dead"
	case errors.Is(err, context.DeadlineExceeded):
		return "request timed out"
	case errors.Is(err, context.Canceled):
		return "request canceled"
	default:
		msg := err.Error()
		if len(msg) > 160 {
			msg = msg[:160]
		}
		return msg
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
