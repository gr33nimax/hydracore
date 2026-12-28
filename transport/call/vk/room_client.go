//go:build !with_call_client || with_call_server

package vk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/transport/call/common"
	"github.com/sagernet/sing-box/transport/call/wtsignal"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const (
	vkRoomLoginBaseURL    = "https://login.vk.ru"
	vkRoomAPIBaseURL      = "https://api.vk.ru"
	vkRoomAppID           = "6287487"
	vkRoomAPIVersion      = "5.282"
	vkRoomAppVersion      = "1.1"
	vkRoomProtocolVersion = "5"
	vkRoomCapabilities    = "2F7F"
	vkRoomMaxBodyBytes    = 1 << 20
	vkRoomHTTPTimeout     = 20 * time.Second
	vkRoomProbeTimeout    = 20 * time.Second
)

var errVKRoomDead = errors.New("vk call room is closed or dead")

type RoomProbeOutcome string

const (
	RoomProbeHealthy     RoomProbeOutcome = "healthy"
	RoomProbeDead        RoomProbeOutcome = "dead"
	RoomProbeRateLimited RoomProbeOutcome = "rate_limited"
	RoomProbeCaptcha     RoomProbeOutcome = "captcha"
	RoomProbeNetwork     RoomProbeOutcome = "network"
	RoomProbeError       RoomProbeOutcome = "error"
)

type CreatedRoom struct {
	CallID     string
	JoinLink   string
	JoinToken  string
	OKJoinLink string
	WSEndpoint string
	WtEndpoint string
}

type JoinedRoom struct {
	WSEndpoint string
	WtEndpoint string
}

type SignalSession interface {
	Send(payload []byte) error
	Recv(ctx context.Context) ([]byte, error)
	Close() error
}

type RoomClient interface {
	ValidateCredentials(ctx context.Context, cookieHeader string) error
	CreateRoom(ctx context.Context, cookieHeader, peerID string) (*CreatedRoom, error)
	JoinRoom(ctx context.Context, cookieHeader, okJoinLink string) (*JoinedRoom, error)
	ConnectSignal(ctx context.Context, room JoinedRoom) (SignalSession, error)
	ProbeRoom(ctx context.Context, joinLink string) RoomProbeOutcome
}

type HostLookupFunc func(ctx context.Context, host string) ([]string, error)

type DefaultRoomClient struct {
	dialer       N.Dialer
	lookupHost   HostLookupFunc
	logger       logger.ContextLogger
	loginBaseURL string
	apiBaseURL   string
}

func NewDefaultRoomClient(dialer N.Dialer, lookupHost HostLookupFunc, log logger.ContextLogger) *DefaultRoomClient {
	if log == nil {
		log = logger.NOP()
	}
	if lookupHost == nil {
		lookupHost = net.DefaultResolver.LookupHost
	}
	return &DefaultRoomClient{
		dialer:       dialer,
		lookupHost:   lookupHost,
		logger:       log,
		loginBaseURL: vkRoomLoginBaseURL,
		apiBaseURL:   vkRoomAPIBaseURL,
	}
}

func validateCookieHeader(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("empty cookie header")
	}
	if strings.ContainsAny(trimmed, "\r\n\x00") {
		return "", errors.New("cookie header contains invalid control characters")
	}
	return trimmed, nil
}

func validateVKJoinLink(raw string) (string, string, error) {
	link := strings.TrimSpace(raw)
	if link == "" {
		return "", "", errors.New("vk calls.start returned empty join_link")
	}
	parsed, err := url.Parse(link)
	if err != nil {
		return "", "", errors.New("vk calls.start returned invalid join_link")
	}
	host := strings.ToLower(parsed.Hostname())
	if !strings.EqualFold(parsed.Scheme, "https") || (host != "vk.com" && host != "vk.ru") {
		return "", "", errors.New("vk calls.start returned unexpected join_link host")
	}
	if parsed.User != nil || parsed.Port() != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", "", errors.New("vk calls.start returned malformed join_link")
	}
	const prefix = "/call/join/"
	if !strings.HasPrefix(parsed.Path, prefix) {
		return "", "", errors.New("vk calls.start returned unexpected join_link path")
	}
	token := strings.TrimPrefix(parsed.Path, prefix)
	if token == "" || strings.Contains(token, "/") || strings.ContainsAny(token, " \t\r\n") {
		return "", "", errors.New("vk calls.start returned empty or invalid join token")
	}
	return link, token, nil
}

func (c *DefaultRoomClient) httpClient(timeout time.Duration) *http.Client {
	if c.dialer == nil {
		return &http.Client{Timeout: timeout}
	}
	client := common.HttpClient(c.dialer)
	client.Timeout = timeout
	return client
}

func (c *DefaultRoomClient) postForm(ctx context.Context, endpoint string, form url.Values, extraHeaders map[string]string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, 0, errors.New("vk request construction failed")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", common.UserAgent)
	req.Header.Set("Origin", "https://vk.ru")
	req.Header.Set("Referer", "https://vk.ru/")
	for key, value := range extraHeaders {
		req.Header.Set(key, value)
	}
	resp, err := c.httpClient(vkRoomHTTPTimeout).Do(req)
	if err != nil {
		return nil, 0, errors.New("vk HTTP request failed")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, vkRoomMaxBodyBytes))
	if err != nil {
		return nil, resp.StatusCode, errors.New("vk HTTP response read failed")
	}
	return body, resp.StatusCode, nil
}

func (c *DefaultRoomClient) fetchWebToken(ctx context.Context, cookieHeader string) (string, error) {
	cookieHeader, err := validateCookieHeader(cookieHeader)
	if err != nil {
		return "", err
	}
	endpoint := strings.TrimRight(c.loginBaseURL, "/") + "/?act=web_token"
	body, status, err := c.postForm(ctx, endpoint, url.Values{
		"version": {"1"},
		"app_id":  {vkRoomAppID},
	}, map[string]string{
		"Cookie": cookieHeader,
	})
	if err != nil {
		return "", fmt.Errorf("vk web_token: %w", err)
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return "", HC.ErrCallsAuthExpired
	case http.StatusTooManyRequests:
		return "", HC.ErrCallsFloodControl
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("vk web_token HTTP %d", status)
	}
	var payload struct {
		Type string `json:"type"`
		Data struct {
			AccessToken string `json:"access_token"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", errors.New("vk web_token returned invalid JSON")
	}
	if payload.Type == "error" || strings.TrimSpace(payload.Data.AccessToken) == "" {
		return "", HC.ErrCallsAuthExpired
	}
	return strings.TrimSpace(payload.Data.AccessToken), nil
}

func mapVKAPIError(stage string, body []byte) error {
	var envelope struct {
		Error *struct {
			ErrorCode json.RawMessage `json:"error_code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.Error == nil {
		return nil
	}
	code := parseJSONErrorCode(envelope.Error.ErrorCode)
	switch code {
	case "5":
		return HC.ErrCallsAuthExpired
	case "6", "9", "29":
		return HC.ErrCallsFloodControl
	case "14":
		return HC.ErrCallsCaptchaRequired
	case "951", "954":
		return errVKRoomDead
	case "":
		return fmt.Errorf("%s failed", stage)
	default:
		if n, err := strconv.Atoi(code); err == nil && n >= 9000 && n <= 9999 {
			return errVKRoomDead
		}
		return fmt.Errorf("%s error_code=%s", stage, code)
	}
}

func mapOKAPIError(stage string, body []byte) error {
	var envelope struct {
		ErrorCode json.RawMessage `json:"error_code"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil || len(envelope.ErrorCode) == 0 {
		return nil
	}
	code := parseJSONErrorCode(envelope.ErrorCode)
	if code == "" || code == "0" {
		return nil
	}
	switch code {
	case "951", "954":
		return errVKRoomDead
	case "9":
		return HC.ErrCallsFloodControl
	default:
		return fmt.Errorf("%s error_code=%s", stage, code)
	}
}

func parseJSONErrorCode(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var asNum json.Number
	if err := json.Unmarshal(raw, &asNum); err == nil {
		return strings.TrimSpace(asNum.String())
	}
	var asStr string
	if err := json.Unmarshal(raw, &asStr); err == nil {
		return strings.TrimSpace(asStr)
	}
	return ""
}

func (c *DefaultRoomClient) ValidateCredentials(ctx context.Context, cookieHeader string) error {
	_, err := c.fetchWebToken(ctx, cookieHeader)
	return err
}

func (c *DefaultRoomClient) CreateRoom(ctx context.Context, cookieHeader, peerID string) (*CreatedRoom, error) {
	vkToken, err := c.fetchWebToken(ctx, cookieHeader)
	if err != nil {
		return nil, err
	}
	form := url.Values{
		"v": {vkRoomAPIVersion},
	}
	if peerID != "" {
		form.Set("peer_id", peerID)
	}
	endpoint := strings.TrimRight(c.apiBaseURL, "/") + "/method/calls.start"
	body, status, err := c.postForm(ctx, endpoint, form, map[string]string{
		"Authorization": "Bearer " + vkToken,
	})
	if err != nil {
		return nil, fmt.Errorf("vk calls.start: %w", err)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return nil, HC.ErrCallsAuthExpired
	}
	if status == http.StatusTooManyRequests {
		return nil, HC.ErrCallsFloodControl
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("vk calls.start HTTP %d", status)
	}
	if apiErr := mapVKAPIError("vk calls.start", body); apiErr != nil {
		return nil, apiErr
	}
	var startResp struct {
		Response struct {
			CallID     string `json:"call_id"`
			JoinLink   string `json:"join_link"`
			OKJoinLink string `json:"ok_join_link"`
		} `json:"response"`
	}
	if err := json.Unmarshal(body, &startResp); err != nil {
		return nil, errors.New("vk calls.start returned invalid JSON")
	}
	if strings.TrimSpace(startResp.Response.CallID) == "" {
		return nil, errors.New("vk calls.start returned empty call_id")
	}
	joinLink, joinToken, err := validateVKJoinLink(startResp.Response.JoinLink)
	if err != nil {
		return nil, err
	}
	okJoinLink := strings.TrimSpace(startResp.Response.OKJoinLink)
	if okJoinLink == "" {
		return nil, errors.New("vk calls.start returned empty ok_join_link")
	}
	joined, err := c.joinWithToken(ctx, vkToken, okJoinLink)
	if err != nil {
		return nil, err
	}
	return &CreatedRoom{
		CallID:     strings.TrimSpace(startResp.Response.CallID),
		JoinLink:   joinLink,
		JoinToken:  joinToken,
		OKJoinLink: okJoinLink,
		WSEndpoint: joined.WSEndpoint,
		WtEndpoint: joined.WtEndpoint,
	}, nil
}

func (c *DefaultRoomClient) JoinRoom(ctx context.Context, cookieHeader, okJoinLink string) (*JoinedRoom, error) {
	if strings.TrimSpace(okJoinLink) == "" {
		return nil, errors.New("vk join room: empty ok_join_link")
	}
	vkToken, err := c.fetchWebToken(ctx, cookieHeader)
	if err != nil {
		return nil, err
	}
	return c.joinWithToken(ctx, vkToken, strings.TrimSpace(okJoinLink))
}

func (c *DefaultRoomClient) joinWithToken(ctx context.Context, vkToken, okJoinLink string) (*JoinedRoom, error) {
	authHeader := map[string]string{"Authorization": "Bearer " + vkToken}
	apiRoot := strings.TrimRight(c.apiBaseURL, "/")

	// 1. calls.getSettings -> public_key
	body, status, err := c.postForm(ctx, apiRoot+"/method/calls.getSettings", url.Values{
		"v": {vkRoomAPIVersion},
	}, authHeader)
	if err != nil {
		return nil, fmt.Errorf("vk calls.getSettings: %w", err)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return nil, HC.ErrCallsAuthExpired
	}
	if status == http.StatusTooManyRequests {
		return nil, HC.ErrCallsFloodControl
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("vk calls.getSettings HTTP %d", status)
	}
	if apiErr := mapVKAPIError("vk calls.getSettings", body); apiErr != nil {
		return nil, apiErr
	}
	var settingsResp struct {
		Response struct {
			Settings struct {
				PublicKey string `json:"public_key"`
			} `json:"settings"`
		} `json:"response"`
	}
	if err := json.Unmarshal(body, &settingsResp); err != nil {
		return nil, errors.New("vk calls.getSettings returned invalid JSON")
	}
	appKey := strings.TrimSpace(settingsResp.Response.Settings.PublicKey)
	if appKey == "" {
		return nil, errors.New("vk calls.getSettings returned empty public_key")
	}

	// 2. messages.getCallToken -> token, api_base_url
	body, status, err = c.postForm(ctx, apiRoot+"/method/messages.getCallToken", url.Values{
		"v":   {vkRoomAPIVersion},
		"env": {"production"},
	}, authHeader)
	if err != nil {
		return nil, fmt.Errorf("vk messages.getCallToken: %w", err)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return nil, HC.ErrCallsAuthExpired
	}
	if status == http.StatusTooManyRequests {
		return nil, HC.ErrCallsFloodControl
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("vk messages.getCallToken HTTP %d", status)
	}
	if apiErr := mapVKAPIError("vk messages.getCallToken", body); apiErr != nil {
		return nil, apiErr
	}
	var callTokenResp struct {
		Response struct {
			Token      string `json:"token"`
			APIBaseURL string `json:"api_base_url"`
		} `json:"response"`
	}
	if err := json.Unmarshal(body, &callTokenResp); err != nil {
		return nil, errors.New("vk messages.getCallToken returned invalid JSON")
	}
	callToken := strings.TrimSpace(callTokenResp.Response.Token)
	okBaseURL := strings.TrimRight(strings.TrimSpace(callTokenResp.Response.APIBaseURL), "/")
	if callToken == "" || okBaseURL == "" {
		return nil, errors.New("vk messages.getCallToken returned incomplete response")
	}
	if !strings.HasSuffix(okBaseURL, "/fb.do") {
		okBaseURL += "/fb.do"
	}

	// 3. auth.anonymLogin on OK.ru -> session_key
	sessionData, err := json.Marshal(map[string]any{
		"device_id":      vkStableDeviceID,
		"client_version": vkRoomAppVersion,
		"client_type":    "SDK_JS",
		"auth_token":     callToken,
		"version":        3,
	})
	if err != nil {
		return nil, errors.New("ok auth.anonymLogin encode failed")
	}
	body, status, err = c.postForm(ctx, okBaseURL, url.Values{
		"method":          {"auth.anonymLogin"},
		"application_key": {appKey},
		"format":          {"json"},
		"session_data":    {string(sessionData)},
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("ok auth.anonymLogin: %w", err)
	}
	if status == http.StatusTooManyRequests {
		return nil, HC.ErrCallsFloodControl
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("ok auth.anonymLogin HTTP %d", status)
	}
	if apiErr := mapOKAPIError("ok auth.anonymLogin", body); apiErr != nil {
		return nil, apiErr
	}
	var okAuth struct {
		SessionKey string `json:"session_key"`
	}
	if err := json.Unmarshal(body, &okAuth); err != nil {
		return nil, errors.New("ok auth.anonymLogin returned invalid JSON")
	}
	sessionKey := strings.TrimSpace(okAuth.SessionKey)
	if sessionKey == "" {
		return nil, errors.New("ok auth.anonymLogin returned empty session_key")
	}

	// 4. vchat.joinConversationByLink -> endpoint / wt_endpoint
	mediaSettings := `{"isAudioEnabled":false,"isVideoEnabled":true,"isScreenSharingEnabled":false}`
	body, status, err = c.postForm(ctx, okBaseURL, url.Values{
		"method":          {"vchat.joinConversationByLink"},
		"session_key":     {sessionKey},
		"application_key": {appKey},
		"format":          {"json"},
		"joinLink":        {okJoinLink},
		"isVideo":         {"true"},
		"isAudio":         {"false"},
		"mediaSettings":   {mediaSettings},
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("ok vchat.joinConversationByLink: %w", err)
	}
	if status == http.StatusTooManyRequests {
		return nil, HC.ErrCallsFloodControl
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("ok vchat.joinConversationByLink HTTP %d", status)
	}
	if apiErr := mapOKAPIError("ok vchat.joinConversationByLink", body); apiErr != nil {
		return nil, apiErr
	}
	var joinResp struct {
		Endpoint   string `json:"endpoint"`
		WtEndpoint string `json:"wt_endpoint"`
	}
	if err := json.Unmarshal(body, &joinResp); err != nil {
		return nil, errors.New("ok vchat.joinConversationByLink returned invalid JSON")
	}
	wsEndpoint := strings.TrimSpace(joinResp.Endpoint)
	wtEndpoint := strings.TrimSpace(joinResp.WtEndpoint)
	if wsEndpoint == "" && wtEndpoint == "" {
		return nil, errors.New("ok vchat.joinConversationByLink returned empty endpoints")
	}
	return &JoinedRoom{
		WSEndpoint: wsEndpoint,
		WtEndpoint: wtEndpoint,
	}, nil
}

func appendEndpointParams(base string, compression bool) string {
	sep := "&"
	if !strings.Contains(base, "?") {
		sep = "?"
	}
	out := base + sep +
		"platform=WEB" +
		"&appVersion=" + vkRoomAppVersion +
		"&version=" + vkRoomProtocolVersion +
		"&device=browser&capabilities=" + vkRoomCapabilities + "&clientType=VK&tgt=join"
	if compression {
		out += "&compression=deflate-raw"
	}
	return out
}

func (c *DefaultRoomClient) ConnectSignal(ctx context.Context, room JoinedRoom) (SignalSession, error) {
	if room.WtEndpoint != "" {
		wtURL := appendEndpointParams(room.WtEndpoint, true)
		if parsed, err := url.Parse(wtURL); err == nil {
			host := parsed.Hostname()
			ips, lookupErr := c.lookupHost(ctx, host)
			if lookupErr == nil && len(ips) > 0 {
				wtConn, dialErr := wtsignal.Dial(wtURL, host, ips[0], c.dialer)
				if dialErr == nil {
					return &wtSignalSession{conn: wtConn}, nil
				}
				c.logger.Warn("vk-pool: WebTransport signal dial failed, falling back to WebSocket")
			}
		}
	}
	if room.WSEndpoint == "" {
		return nil, errors.New("vk signal: no reachable signaling endpoint")
	}
	wsURL := appendEndpointParams(room.WSEndpoint, false)
	headers := http.Header{}
	headers.Set("User-Agent", common.UserAgent)
	headers.Set("Origin", "https://vk.ru")
	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		NetDialContext: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			if c.dialer != nil {
				return c.dialer.DialContext(dialCtx, network, M.ParseSocksaddr(addr))
			}
			var nd net.Dialer
			return nd.DialContext(dialCtx, network, addr)
		},
	}
	wsConn, _, err := dialer.DialContext(ctx, wsURL, headers)
	if err != nil {
		return nil, errors.New("vk signal: websocket dial failed")
	}
	return &wsSignalSession{conn: wsConn}, nil
}

func (c *DefaultRoomClient) ProbeRoom(ctx context.Context, joinLink string) RoomProbeOutcome {
	probeCtx, cancel := context.WithTimeout(ctx, vkRoomProbeTimeout)
	defer cancel()
	_, err := FetchTURNCredentials(probeCtx, c.dialer, joinLink, "Hydra", logger.NOP())
	if err == nil {
		return RoomProbeHealthy
	}
	return classifyProbeError(err)
}

func classifyProbeError(err error) RoomProbeOutcome {
	if err == nil {
		return RoomProbeHealthy
	}
	if errors.Is(err, ErrVKCaptchaRequired) {
		return RoomProbeCaptcha
	}
	if errors.Is(err, ErrVKFloodControl) {
		return RoomProbeRateLimited
	}
	if errors.Is(err, ErrVKAnonDisabled) {
		return RoomProbeDead
	}
	if ce, ok := AsControlPlaneError(err); ok {
		switch ce.Kind {
		case "captcha":
			return RoomProbeCaptcha
		case "rate_limit":
			return RoomProbeRateLimited
		case "anon_disabled":
			return RoomProbeDead
		case "transport":
			return RoomProbeNetwork
		case "http":
			if ce.Code == "429" {
				return RoomProbeRateLimited
			}
		}
		if ce.Code == "951" || ce.Code == "954" {
			return RoomProbeDead
		}
		if n, convErr := strconv.Atoi(ce.Code); convErr == nil && n >= 9000 && n <= 9999 {
			return RoomProbeDead
		}
	}
	msg := err.Error()
	if strings.Contains(msg, "error_code=951") || strings.Contains(msg, "error_code=954") {
		return RoomProbeDead
	}
	if idx := strings.Index(msg, "error_code=9"); idx >= 0 {
		rest := msg[idx+len("error_code="):]
		if len(rest) >= 4 {
			if n, convErr := strconv.Atoi(rest[:4]); convErr == nil && n >= 9000 && n <= 9999 {
				return RoomProbeDead
			}
		}
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) {
		return RoomProbeNetwork
	}
	return RoomProbeError
}

type wtSignalSession struct {
	conn      *wtsignal.Conn
	writeMu   sync.Mutex
	closeOnce sync.Once
}

func (s *wtSignalSession) Send(payload []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.conn.Send(payload)
}

func (s *wtSignalSession) Recv(ctx context.Context) ([]byte, error) {
	stop := context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	defer stop()
	msg, err := s.conn.Recv()
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return msg, err
}

func (s *wtSignalSession) Close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.conn.Close()
	})
	return err
}

type wsSignalSession struct {
	conn      *websocket.Conn
	writeMu   sync.Mutex
	closeOnce sync.Once
}

func (s *wsSignalSession) Send(payload []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.conn.WriteMessage(websocket.TextMessage, payload)
}

func (s *wsSignalSession) Recv(ctx context.Context) ([]byte, error) {
	stop := context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	defer stop()
	_, msg, err := s.conn.ReadMessage()
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return msg, err
}

func (s *wsSignalSession) Close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.conn.Close()
	})
	return err
}
