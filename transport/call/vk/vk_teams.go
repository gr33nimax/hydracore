package vk

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	neturl "net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/transport/call/common"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
)

const (
	VKTeamsGroupPrefix = "vkteams://"

	teamsBaseURL = "https://u.myteam.vmailru.net/api/v149"
	teamsOKURL   = "https://calls.okcdn.ru/fb.do"
	teamsAppKey  = "CIAPPDKGDIHBABABA"
	// After "zm" is lowercase letter 'l', not digit '1'.
	teamsWimKey = "ic1zmlWFTdkiTnkL"

	teamsOrigin  = "https://myteam.mail.ru"
	teamsReferer = "https://myteam.mail.ru/"

	teamsExpiryMargin     = 10 * time.Minute
	teamsReuseMinLeft     = 30 * time.Minute
	teamsMinInterval      = time.Second
	teamsRateLimitLockout = time.Minute
	teamsAttempts         = 3
	teamsRetryDelay       = time.Second
	teamsBudgetWindow     = 10 * time.Minute
	teamsBudget           = 20
)

type teamsPost func(ctx context.Context, targetURL, contentType, body string, headers map[string]string) (map[string]interface{}, string, error)

type teamsDiskEntry struct {
	Server    TurnServer `json:"server"`
	ExpiresAt time.Time  `json:"expires_at"`
	Pending   bool       `json:"pending,omitempty"`
}

type vkTeamsStore struct {
	mu          sync.Mutex
	path        string
	trackUse    bool
	ownPending  map[string]bool
	lastFetch   time.Time
	lockedUntil time.Time
	recent      []time.Time
}

func newVKTeamsStore(path string, trackUse bool) *vkTeamsStore {
	return &vkTeamsStore{
		path:       path,
		trackUse:   trackUse,
		ownPending: make(map[string]bool),
	}
}

func (s *vkTeamsStore) effectivePath() string {
	if s.path != "" {
		return s.path
	}
	return HC.VKTeamsStorePath()
}

func (s *vkTeamsStore) readLocked() map[string]teamsDiskEntry {
	entries := make(map[string]teamsDiskEntry)
	path := s.effectivePath()
	if path == "" {
		return entries
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return entries
	}
	if err := json.Unmarshal(raw, &entries); err != nil || entries == nil {
		return make(map[string]teamsDiskEntry)
	}
	return entries
}

func (s *vkTeamsStore) writeLocked(entries map[string]teamsDiskEntry, log logger.ContextLogger) {
	path := s.effectivePath()
	if path == "" {
		return
	}
	raw, err := json.Marshal(entries)
	if err != nil {
		return
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		if log != nil {
			log.Warn(fmt.Sprintf("vk-teams: create cache dir failed: %v", err))
		}
		return
	}
	tmp, err := os.CreateTemp(dir, "vkteams-*.tmp")
	if err != nil {
		if log != nil {
			log.Warn(fmt.Sprintf("vk-teams: create cache temp file failed: %v", err))
		}
		return
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	_ = tmp.Chmod(0o600)
	_, writeErr := tmp.Write(raw)
	closeErr := tmp.Close()
	if writeErr != nil || closeErr != nil {
		return
	}
	if err := os.Rename(tmpName, path); err != nil && log != nil {
		log.Warn(fmt.Sprintf("vk-teams: save cache failed: %v", err))
	}
}

func (s *vkTeamsStore) load(key string, now time.Time, log logger.ContextLogger) (TurnServer, time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := s.readLocked()
	entry, ok := entries[key]
	if !ok || !now.Add(teamsReuseMinLeft).Before(entry.ExpiresAt) ||
		entry.Server.Username == "" || entry.Server.Credential == "" || len(entry.Server.URLs) == 0 {
		return TurnServer{}, time.Time{}, false
	}
	if entry.Pending && !s.ownPending[key] {
		if log != nil {
			log.Info("vk-teams: dropping unconfirmed cached TURN credentials from previous run")
		}
		delete(entries, key)
		s.writeLocked(entries, log)
		return TurnServer{}, time.Time{}, false
	}
	if s.trackUse && !entry.Pending {
		entry.Pending = true
		entries[key] = entry
		s.writeLocked(entries, log)
		s.ownPending[key] = true
	}
	return cloneTurnServer(entry.Server), entry.ExpiresAt, true
}

func (s *vkTeamsStore) save(key string, server TurnServer, expiresAt time.Time, log logger.ContextLogger) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := s.readLocked()
	entries[key] = teamsDiskEntry{
		Server:    cloneTurnServer(server),
		ExpiresAt: expiresAt,
		Pending:   s.trackUse,
	}
	s.writeLocked(entries, log)
	if s.trackUse {
		s.ownPending[key] = true
	}
}

func (s *vkTeamsStore) confirm(key string, log logger.ContextLogger) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ownPending[key] {
		return
	}
	delete(s.ownPending, key)
	entries := s.readLocked()
	if entry, ok := entries[key]; ok && entry.Pending {
		entry.Pending = false
		entries[key] = entry
		s.writeLocked(entries, log)
	}
}

func (s *vkTeamsStore) drop(key string, log logger.ContextLogger) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.ownPending, key)
	entries := s.readLocked()
	if _, ok := entries[key]; ok {
		delete(entries, key)
		s.writeLocked(entries, log)
	}
}

func (s *vkTeamsStore) wait(ctx context.Context, attempt int, nowFn func() time.Time) error {
	for {
		s.mu.Lock()
		now := nowFn()
		if left := s.lockedUntil.Sub(now); left > 0 {
			s.mu.Unlock()
			return &ControlPlaneError{
				Stage:      "vk_teams",
				Kind:       "rate_limit",
				Code:       "9",
				RetryAfter: left.Round(time.Second),
				Cause:      fmt.Errorf("%w: VK Teams cooldown %v", ErrVKFloodControl, left.Round(time.Second)),
			}
		}
		recent := s.recent[:0]
		for _, ts := range s.recent {
			if now.Sub(ts) < teamsBudgetWindow {
				recent = append(recent, ts)
			}
		}
		s.recent = recent
		if len(s.recent) >= teamsBudget {
			s.mu.Unlock()
			return &ControlPlaneError{
				Stage:      "vk_teams",
				Kind:       "rate_limit",
				Code:       "9",
				RetryAfter: time.Minute,
				Cause:      fmt.Errorf("%w: VK Teams registration budget reached (%d in %v)", ErrVKFloodControl, len(s.recent), teamsBudgetWindow),
			}
		}
		wait := s.lastFetch.Add(teamsMinInterval).Sub(now)
		if attempt > 1 {
			retryWait := time.Duration(attempt-1) * teamsRetryDelay
			if retryWait > wait {
				wait = retryWait
			}
		}
		s.mu.Unlock()

		if wait <= 0 {
			return ctx.Err()
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *vkTeamsStore) fetch(
	ctx context.Context,
	key string,
	postFactory func() (teamsPost, error),
	nowFn func() time.Time,
	log logger.ContextLogger,
) (TurnServer, time.Time, error) {
	if server, expiresAt, ok := s.load(key, nowFn(), log); ok {
		if log != nil {
			log.Info("vk-teams: reusing cached guest TURN credentials")
		}
		return server, expiresAt, nil
	}

	var lastErr error
	for attempt := 1; attempt <= teamsAttempts; attempt++ {
		if err := s.wait(ctx, attempt, nowFn); err != nil {
			return TurnServer{}, time.Time{}, err
		}
		if server, expiresAt, ok := s.load(key, nowFn(), log); ok {
			return server, expiresAt, nil
		}
		post, err := postFactory()
		if err != nil {
			return TurnServer{}, time.Time{}, err
		}
		if log != nil {
			log.Info(fmt.Sprintf("vk-teams: minting guest TURN credentials (attempt %d/%d)", attempt, teamsAttempts))
		}
		server, expiresAt, err := mintTeamsCredentials(ctx, post, nowFn)
		now := nowFn()
		s.mu.Lock()
		s.lastFetch = now
		s.recent = append(s.recent, now)
		if err == nil {
			s.mu.Unlock()
			s.save(key, server, expiresAt, log)
			if log != nil {
				log.Info(fmt.Sprintf("vk-teams: obtained TURN credentials (%d urls, valid for %v)",
					len(server.URLs), expiresAt.Sub(now).Truncate(time.Minute)))
			}
			return server, expiresAt, nil
		}
		lastErr = err
		if isTeamsRateLimitError(err) {
			s.lockedUntil = now.Add(teamsRateLimitLockout)
			s.mu.Unlock()
			return TurnServer{}, time.Time{}, &ControlPlaneError{
				Stage:      "vk_teams",
				Kind:       "rate_limit",
				Code:       "9",
				RetryAfter: teamsRateLimitLockout,
				Cause:      fmt.Errorf("%w: %v", ErrVKFloodControl, err),
			}
		}
		s.mu.Unlock()
		if log != nil {
			log.Warn(fmt.Sprintf("vk-teams: mint attempt %d failed: %v", attempt, err))
		}
		if ctx.Err() != nil {
			break
		}
	}
	return TurnServer{}, time.Time{}, newControlPlaneError("vk_teams", "request", "teams_failed", lastErr)
}

func newTeamsPost(dialer N.Dialer) (teamsPost, error) {
	var client *http.Client
	if dialer != nil {
		client = common.HttpClient(dialer)
	} else {
		netDialer := &net.Dialer{Timeout: 10 * time.Second}
		client = &http.Client{
			Transport: &http.Transport{
				DialContext: netDialer.DialContext,
			},
		}
	}
	jar, _ := cookiejar.New(nil)
	client.Jar = jar
	client.Timeout = 20 * time.Second

	return func(ctx context.Context, targetURL, contentType, body string, headers map[string]string) (map[string]interface{}, string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, strings.NewReader(body))
		if err != nil {
			return nil, "", err
		}
		req.Header.Set("User-Agent", common.UserAgent)
		req.Header.Set("Accept", "*/*")
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Origin", teamsOrigin)
		req.Header.Set("Referer", teamsReferer)
		for k, v := range headers {
			req.Header.Set(k, v)
		}

		resp, err := client.Do(req)
		if err != nil {
			return nil, "", err
		}
		defer resp.Body.Close()

		raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return nil, "", err
		}
		var out map[string]interface{}
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, "", fmt.Errorf("HTTP %d, non-JSON response", resp.StatusCode)
		}
		return out, resp.Header.Get("Date"), nil
	}, nil
}

func mintTeamsCredentials(ctx context.Context, post teamsPost, nowFn func() time.Time) (TurnServer, time.Time, error) {
	deviceID := uuid.NewString()
	var serverDate string

	call := func(step, targetURL, contentType, body string, headers map[string]string) (map[string]interface{}, error) {
		resp, date, err := post(ctx, targetURL, contentType, body, headers)
		if err != nil {
			return nil, fmt.Errorf("VK Teams %s: %w", step, err)
		}
		if date != "" {
			serverDate = date
		}
		return resp, nil
	}
	postJSON := func(step, path string, payload interface{}, headers map[string]string) (map[string]interface{}, error) {
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("VK Teams %s: %w", step, err)
		}
		return call(step, teamsBaseURL+path, "application/json", string(body), headers)
	}
	postForm := func(step, targetURL string, form neturl.Values) (map[string]interface{}, error) {
		return call(step, targetURL, "application/x-www-form-urlencoded", form.Encode(), nil)
	}
	need := func(step string, resp map[string]interface{}, key string) (string, error) {
		if v, ok := teamsFind(resp, key).(string); ok && strings.TrimSpace(v) != "" {
			return v, nil
		}
		return "", fmt.Errorf("VK Teams %s: missing %s (%s)", step, key, teamsErrorSummary(resp))
	}

	// 1. Register guest.
	resp, err := postJSON("guest", "/rapi/auth/guest", map[string]interface{}{
		"reqId":  fmt.Sprintf("78200-%d", nowFn().Unix()),
		"params": map[string]interface{}{"name": randomTeamsGuestName(), "scopes": []string{"calls/probe"}},
	}, nil)
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}
	guestToken, err := need("guest", resp, "token")
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}
	sn, err := need("guest", resp, "sn")
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}

	// 2. Start AIM session.
	resp, err = postForm("startSession", teamsBaseURL+"/wim/aim/startSession", neturl.Values{
		"ts":             {strconv.FormatInt(nowFn().Unix(), 10)},
		"a":              {guestToken},
		"userSn":         {sn},
		"k":              {teamsWimKey},
		"view":           {"online"},
		"clientName":     {"webVKTeams"},
		"language":       {"en-US"},
		"deviceId":       {deviceID},
		"sessionTimeout": {"2592000"},
		"assertCaps":     {"094613584C7F11D18222444553540000,0946135C4C7F11D18222444553540000"},
		"events":         {"myInfo,presence,webrtcMsg"},
	})
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}
	aimsid, err := need("startSession", resp, "aimsid")
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}

	// 3. Exchange aimsid for OK Calls auth token.
	resp, err = postJSON("getAuthToken", "/rapi/okcalls/getAuthToken", map[string]interface{}{
		"reqId":  fmt.Sprintf("10711-%d", nowFn().Unix()),
		"aimsid": aimsid,
	}, map[string]string{"X-Teams-Aimsid": aimsid})
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}
	authToken, err := need("getAuthToken", resp, "token")
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}

	// 4. Anonymous login to OK Calls.
	sessionData, err := json.Marshal(map[string]interface{}{
		"version":        3,
		"device_id":      deviceID,
		"client_version": "1.1",
		"client_type":    "SDK_JS",
		"auth_token":     authToken,
	})
	if err != nil {
		return TurnServer{}, time.Time{}, fmt.Errorf("VK Teams anonymLogin: %w", err)
	}
	resp, err = postForm("anonymLogin", teamsOKURL, neturl.Values{
		"method":          {"auth.anonymLogin"},
		"application_key": {teamsAppKey},
		"format":          {"JSON"},
		"session_data":    {string(sessionData)},
	})
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}
	sessionKey, err := need("anonymLogin", resp, "session_key")
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}

	// 5. Start own OK conversation and read TURN credentials.
	resp, err = postForm("startConversation", teamsOKURL, neturl.Values{
		"method":          {"vchat.startConversation"},
		"application_key": {teamsAppKey},
		"format":          {"JSON"},
		"session_key":     {sessionKey},
		"anonymToken":     {authToken},
		"conversationId":  {uuid.NewString()},
		"isVideo":         {"false"},
		"protocolVersion": {"6"},
		"createJoinLink":  {"true"},
	})
	if err != nil {
		return TurnServer{}, time.Time{}, err
	}
	turn, ok := teamsFind(resp, "turn_server").(map[string]interface{})
	if !ok {
		return TurnServer{}, time.Time{}, fmt.Errorf("VK Teams startConversation: missing turn_server (%s)", teamsErrorSummary(resp))
	}
	user, _ := turn["username"].(string)
	pass, _ := turn["credential"].(string)
	var urls []string
	if list, ok := turn["urls"].([]interface{}); ok {
		for _, item := range list {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				urls = append(urls, s)
			}
		}
	}
	if user == "" || pass == "" || len(urls) == 0 {
		return TurnServer{}, time.Time{}, errors.New("VK Teams startConversation: incomplete turn_server")
	}

	return TurnServer{
		URLs:       urls,
		Username:   user,
		Credential: pass,
	}, teamsExpiry(user, serverDate, nowFn()), nil
}

// teamsExpiry extracts the expiry timestamp from the TURN username prefix and adjusts it
// against the server Date header so local clock skew cannot corrupt the cache lifetime.
func teamsExpiry(username, serverDate string, now time.Time) time.Time {
	fallback := now.Add(turnCredentialCacheTTL)
	head, _, _ := strings.Cut(username, ":")
	unix, err := strconv.ParseInt(head, 10, 64)
	if err != nil {
		return fallback
	}
	serverNow := now
	if serverDate != "" {
		if parsed, parseErr := http.ParseTime(serverDate); parseErr == nil {
			serverNow = parsed
		}
	}
	left := time.Unix(unix, 0).Sub(serverNow) - teamsExpiryMargin
	if left <= 0 || left > 48*time.Hour {
		return fallback
	}
	return now.Add(left)
}

func teamsFind(node interface{}, key string) interface{} {
	switch v := node.(type) {
	case map[string]interface{}:
		if found, ok := v[key]; ok && found != nil && found != "" {
			return found
		}
		for _, child := range v {
			if found := teamsFind(child, key); found != nil {
				return found
			}
		}
	case []interface{}:
		for _, child := range v {
			if found := teamsFind(child, key); found != nil {
				return found
			}
		}
	}
	return nil
}

func teamsErrorSummary(resp map[string]interface{}) string {
	var parts []string
	for _, key := range []string{"error_code", "error_msg", "code", "statusCode", "statusText", "reason"} {
		switch v := teamsFind(resp, key).(type) {
		case string:
			trimmed := strings.TrimSpace(v)
			if len(trimmed) > 120 {
				trimmed = trimmed[:120] + "..."
			}
			parts = append(parts, key+"="+trimmed)
		case float64:
			parts = append(parts, key+"="+strconv.FormatInt(int64(v), 10))
		}
	}
	if len(parts) == 0 {
		return "no error code"
	}
	return strings.Join(parts, ", ")
}

func isTeamsRateLimitError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "rate limit") || strings.Contains(lower, "error_code=9")
}

func randomTeamsGuestName() string {
	first := []string{"Alex", "Dmitry", "Elena", "Ivan", "Maria", "Nikita", "Olga", "Pavel", "Sergey", "Anna"}
	last := []string{"Sokolov", "Ivanov", "Petrov", "Smirnov", "Volkov", "Kozlov", "Morozov", "Popov", "Lebedev", "Novikov"}
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	v := binary.BigEndian.Uint32(rnd[:])
	return first[int(v)%len(first)] + " " + last[int(v>>8)%len(last)]
}
