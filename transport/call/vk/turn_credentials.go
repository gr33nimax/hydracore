package vk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/transport/call/common"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/sync/singleflight"
)

const (
	turnCredentialCacheTTL     = 9 * time.Minute
	turnCredentialMinimumReuse = 15 * time.Second
	vkControlPlaneMinSpacing   = 3 * time.Second
	vkControlPlaneMaxSpacing   = 6 * time.Second
	vkFloodControlCooldown     = 2 * time.Minute
	authFailureWindow          = 10 * time.Second
	authFailureThreshold       = 3

	VKAuthModeAuto  = "auto"
	VKAuthModeTeams = "teams"
	VKAuthModeLinks = "links"
)

type TURNCredentialOptions struct {
	VKAuthMode      string
	CredentialsPath string
}

type cachedTURNCredentials struct {
	server       TurnServer
	expires      time.Time
	refreshAfter time.Time
	isTeams      bool
}

type vkControlPlaneLimiter struct {
	mu         sync.Mutex
	fetchGate  chan struct{}
	floodUntil time.Time
	lastFetch  time.Time
}

func newVKControlPlaneLimiter() *vkControlPlaneLimiter {
	limiter := &vkControlPlaneLimiter{fetchGate: make(chan struct{}, 1)}
	limiter.fetchGate <- struct{}{}
	return limiter
}

var (
	sharedVKControlPlaneLimiter = newVKControlPlaneLimiter()
	sharedVKTeamsStore          = newVKTeamsStore("", true)
)

type TURNCredentialProvider struct {
	dialer           N.Dialer
	logger           logger.ContextLogger
	vkAuthMode       string
	teamsStore       *vkTeamsStore
	anonDisabled     atomic.Bool
	mu               sync.Mutex
	cache            map[string]cachedTURNCredentials
	group            singleflight.Group
	limiter          *vkControlPlaneLimiter
	authFailures     map[string][]time.Time
	teamsPostFactory func() (teamsPost, error)
	fetchVKFunc      func(ctx context.Context, dialer N.Dialer, joinLink, displayName string, log logger.ContextLogger) (TurnServer, error)
}

func NewTURNCredentialProvider(dialer N.Dialer, log logger.ContextLogger) *TURNCredentialProvider {
	return NewTURNCredentialProviderWithOptions(dialer, log, TURNCredentialOptions{})
}

func NewTURNCredentialProviderWithOptions(dialer N.Dialer, log logger.ContextLogger, options TURNCredentialOptions) *TURNCredentialProvider {
	if log == nil {
		log = logger.NOP()
	}
	teamsStore := sharedVKTeamsStore
	if options.CredentialsPath != "" {
		teamsStore = newVKTeamsStore(options.CredentialsPath, true)
	}
	provider := &TURNCredentialProvider{
		dialer:       dialer,
		logger:       log,
		vkAuthMode:   normalizeVKAuthMode(options.VKAuthMode),
		teamsStore:   teamsStore,
		cache:        make(map[string]cachedTURNCredentials),
		limiter:      sharedVKControlPlaneLimiter,
		authFailures: make(map[string][]time.Time),
	}
	provider.teamsPostFactory = func() (teamsPost, error) {
		return newTeamsPost(provider.dialer)
	}
	provider.fetchVKFunc = FetchTURNCredentials
	return provider
}

func normalizeVKAuthMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", VKAuthModeAuto:
		return VKAuthModeAuto
	case VKAuthModeTeams:
		return VKAuthModeTeams
	case VKAuthModeLinks:
		return VKAuthModeLinks
	default:
		return strings.ToLower(strings.TrimSpace(mode))
	}
}

func (p *TURNCredentialProvider) shouldUseTeams(joinLink string) bool {
	if strings.HasPrefix(joinLink, VKTeamsGroupPrefix) || joinLink == "" {
		return true
	}
	if p.vkAuthMode == VKAuthModeTeams {
		return true
	}
	if p.vkAuthMode != VKAuthModeLinks && p.anonDisabled.Load() {
		return true
	}
	return false
}

func (p *TURNCredentialProvider) fetchTeams(ctx context.Context, joinLink string) (TurnServer, error) {
	key := joinLink
	if key == "" {
		key = VKTeamsGroupPrefix + "group/0"
	}
	server, expiresAt, err := p.teamsStore.fetch(ctx, key, p.teamsPostFactory, time.Now, p.logger)
	if err != nil {
		return TurnServer{}, err
	}
	p.mu.Lock()
	p.cache[joinLink] = cachedTURNCredentials{
		server:  cloneTurnServer(server),
		expires: expiresAt,
		isTeams: true,
	}
	p.mu.Unlock()
	return server, nil
}

func (p *TURNCredentialProvider) Fetch(ctx context.Context, joinLink string) (TurnServer, error) {
	if server, loaded := p.cached(joinLink); loaded {
		return server, nil
	}
	useTeams := p.shouldUseTeams(joinLink)
	if !useTeams {
		if err := p.floodControlError(time.Now()); err != nil {
			return TurnServer{}, err
		}
	}
	result := p.group.DoChan(joinLink, func() (any, error) {
		if server, loaded := p.cached(joinLink); loaded {
			return server, nil
		}
		if p.shouldUseTeams(joinLink) {
			return p.fetchTeams(ctx, joinLink)
		}
		select {
		case <-ctx.Done():
			return TurnServer{}, ctx.Err()
		case <-p.limiter.fetchGate:
		}
		gateHeld := true
		releaseGate := func() {
			if gateHeld {
				gateHeld = false
				p.limiter.fetchGate <- struct{}{}
			}
		}
		defer releaseGate()

		if server, loaded := p.cached(joinLink); loaded {
			return server, nil
		}
		if p.shouldUseTeams(joinLink) {
			releaseGate()
			return p.fetchTeams(ctx, joinLink)
		}
		if err := p.floodControlError(time.Now()); err != nil {
			return TurnServer{}, err
		}
		if err := p.waitForFetchSpacing(ctx, joinLink); err != nil {
			return TurnServer{}, err
		}
		fetchVK := p.fetchVKFunc
		if fetchVK == nil {
			fetchVK = FetchTURNCredentials
		}
		server, err := fetchVK(ctx, p.dialer, joinLink, "HydraCore", p.logger)
		if err != nil {
			if errors.Is(err, ErrVKAnonDisabled) && p.vkAuthMode != VKAuthModeLinks {
				p.anonDisabled.Store(true)
				if p.logger != nil {
					p.logger.Warn("vk-auth: anonymous VK calls are disabled, falling back to VK Teams guest")
				}
				releaseGate()
				return p.fetchTeams(ctx, joinLink)
			}
			if errors.Is(err, ErrVKFloodControl) {
				p.activateFloodControl(time.Now())
			}
			return TurnServer{}, err
		}
		now := time.Now()
		p.mu.Lock()
		p.cache[joinLink] = cachedTURNCredentials{
			server:       cloneTurnServer(server),
			expires:      now.Add(turnCredentialCacheTTL),
			refreshAfter: now.Add(turnCredentialMinimumReuse),
		}
		p.mu.Unlock()
		return server, nil
	})
	select {
	case response := <-result:
		if response.Err != nil {
			return TurnServer{}, response.Err
		}
		return cloneTurnServer(response.Val.(TurnServer)), nil
	case <-ctx.Done():
		return TurnServer{}, ctx.Err()
	}
}

func (p *TURNCredentialProvider) Confirm(joinLink string) {
	if p == nil || p.teamsStore == nil {
		return
	}
	key := joinLink
	if key == "" {
		key = VKTeamsGroupPrefix + "group/0"
	}
	p.teamsStore.confirm(key, p.logger)
}

func (p *TURNCredentialProvider) activateFloodControl(now time.Time) {
	p.limiter.mu.Lock()
	until := now.Add(vkFloodControlCooldown)
	if until.After(p.limiter.floodUntil) {
		p.limiter.floodUntil = until
	}
	p.limiter.mu.Unlock()
}

func (p *TURNCredentialProvider) waitForFetchSpacing(ctx context.Context, joinLink string) error {
	p.limiter.mu.Lock()
	spacing := vkControlPlaneSpacing(joinLink)
	wait := time.Until(p.limiter.lastFetch.Add(spacing))
	p.limiter.mu.Unlock()
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	p.limiter.mu.Lock()
	p.limiter.lastFetch = time.Now()
	p.limiter.mu.Unlock()
	return nil
}

func vkControlPlaneSpacing(joinLink string) time.Duration {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(joinLink))
	span := vkControlPlaneMaxSpacing - vkControlPlaneMinSpacing
	if span <= 0 {
		return vkControlPlaneMinSpacing
	}
	return vkControlPlaneMinSpacing + time.Duration(hasher.Sum32()%uint32(span/time.Millisecond+1))*time.Millisecond
}

func (p *TURNCredentialProvider) floodControlError(now time.Time) error {
	p.limiter.mu.Lock()
	until := p.limiter.floodUntil
	p.limiter.mu.Unlock()
	if !until.After(now) {
		return nil
	}
	remaining := until.Sub(now).Round(time.Second)
	return &ControlPlaneError{Stage: "vk_auth", Kind: "rate_limit", Code: "9", RetryAfter: remaining, Cause: ErrVKFloodControl}
}

// Invalidate lets the next physical TURN connection obtain a new allocation
// identity after a minimum reuse window. The window prevents several lanes
// observing the same network handover from turning one transport failure into
// a burst of VK control-plane joins. VK Teams guest credentials are dropped
// immediately when TURN rejects them so the next connect mints a fresh guest.
func (p *TURNCredentialProvider) Invalidate(joinLink string) {
	p.mu.Lock()
	entry, loaded := p.cache[joinLink]
	isTeams := (loaded && entry.isTeams) || p.shouldUseTeams(joinLink)
	if isTeams {
		delete(p.authFailures, joinLink)
		delete(p.cache, joinLink)
		p.mu.Unlock()
		if p.teamsStore != nil {
			key := joinLink
			if key == "" {
				key = VKTeamsGroupPrefix + "group/0"
			}
			p.teamsStore.drop(key, p.logger)
		}
		p.group.Forget(joinLink)
		return
	}
	now := time.Now()
	failures := p.authFailures[joinLink][:0]
	for _, observed := range p.authFailures[joinLink] {
		if now.Sub(observed) <= authFailureWindow {
			failures = append(failures, observed)
		}
	}
	failures = append(failures, now)
	p.authFailures[joinLink] = failures
	if len(failures) < authFailureThreshold {
		p.mu.Unlock()
		return
	}
	delete(p.authFailures, joinLink)
	if loaded && time.Now().Before(entry.refreshAfter) {
		p.mu.Unlock()
		return
	}
	delete(p.cache, joinLink)
	p.mu.Unlock()
	p.group.Forget(joinLink)
}

func (p *TURNCredentialProvider) cached(joinLink string) (TurnServer, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, loaded := p.cache[joinLink]
	if !loaded || time.Now().After(entry.expires) {
		delete(p.cache, joinLink)
		return TurnServer{}, false
	}
	return cloneTurnServer(entry.server), true
}

func cloneTurnServer(server TurnServer) TurnServer {
	server.URLs = append([]string(nil), server.URLs...)
	return server
}

// FetchTURNCredentials joins only the VK signaling control plane. It does not
// create WebRTC media tracks or connect to the VK SFU; the returned TURN
// allocation is used to relay DTLS datagrams directly to the native VPS.
func FetchTURNCredentials(
	ctx context.Context,
	dialer N.Dialer,
	joinLink string,
	displayName string,
	log logger.ContextLogger,
) (TurnServer, error) {
	authJSON, err := RunVKAuthContext(ctx, dialer, joinLink, displayName, log)
	if err != nil {
		if _, typed := AsControlPlaneError(err); typed {
			return TurnServer{}, err
		}
		return TurnServer{}, newControlPlaneError("vk_auth", "request", "auth_failed", err)
	}
	var params VKAuthParams
	if err = json.Unmarshal([]byte(authJSON), &params); err != nil {
		return TurnServer{}, newControlPlaneError("vk_auth", "response", "invalid_parameters", errors.New("VK TURN auth returned invalid parameters"))
	}
	if params.APIBaseURL == "" || params.SessionKey == "" || params.ApplicationKey == "" || params.JoinLink == "" {
		return TurnServer{}, newControlPlaneError("vk_auth", "response", "incomplete_parameters", errors.New("VK TURN auth returned incomplete parameters"))
	}
	mediaSettings := `{"isAudioEnabled":false,"isVideoEnabled":true,"isScreenSharingEnabled":false}`
	body := url.Values{
		"method":          {"vchat.joinConversationByLink"},
		"session_key":     {params.SessionKey},
		"application_key": {params.ApplicationKey},
		"joinLink":        {params.JoinLink},
		"anonymToken":     {params.AnonymToken},
		"isVideo":         {"true"},
		"isAudio":         {"false"},
		"mediaSettings":   {mediaSettings},
		"format":          {"json"},
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, params.APIBaseURL, strings.NewReader(body.Encode()))
	if err != nil {
		return TurnServer{}, err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set("User-Agent", common.UserAgent)
	client := common.HttpClient(dialer)
	client.Timeout = 20 * time.Second
	response, err := client.Do(request)
	if err != nil {
		return TurnServer{}, newControlPlaneError("vk_join_conversation", "transport", "request_failed", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return TurnServer{}, controlPlaneErrorf("vk_join_conversation", "http", fmt.Sprint(response.StatusCode), "VK TURN join returned HTTP %d", response.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return TurnServer{}, err
	}
	var rawMap map[string]interface{}
	if err = json.Unmarshal(raw, &rawMap); err == nil {
		if okErr := vkCallsOKResponseError(rawMap); okErr != nil {
			return TurnServer{}, okErr
		}
		if vkErr := vkCallsResponseError(rawMap); vkErr != nil {
			return TurnServer{}, vkErr
		}
	}
	var joined VKJoinResponse
	if err = json.Unmarshal(raw, &joined); err != nil {
		return TurnServer{}, newControlPlaneError("vk_join_conversation", "response", "invalid_json", errors.New("VK TURN join returned invalid JSON"))
	}
	server := TurnServer{
		URLs:       append([]string(nil), joined.TurnServer.URLs...),
		Username:   joined.TurnServer.Username,
		Credential: joined.TurnServer.Credential,
	}
	if len(server.URLs) == 0 || server.Username == "" || server.Credential == "" {
		return TurnServer{}, newControlPlaneError("vk_join_conversation", "response", "incomplete_credentials", errors.New("VK TURN join returned incomplete credentials"))
	}
	return server, nil
}
