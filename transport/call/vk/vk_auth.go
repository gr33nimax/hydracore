package vk

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/transport/call/common"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
)

type vkAuthConfig struct {
	AppID           string `json:"appID"`
	ApiVersion      string `json:"apiVersion"`
	AppVersion      string `json:"appVersion"`
	ProtocolVersion string `json:"protocolVersion"`
	PublicKey       string `json:"publicKey,omitempty"`
	OkJoinLink      string `json:"okJoinLink,omitempty"`
}

type vkCaptchaError struct {
	captchaSid     string
	redirectURI    string
	captchaTs      string
	captchaAttempt string
}

func runVKLegacyAuth(dialer N.Dialer, joinLink, displayName string, logger logger.ContextLogger) (string, error) {
	return runVKLegacyAuthContext(context.Background(), dialer, joinLink, displayName, logger)
}

var captchaFlowGate = make(chan struct{}, 1)

func init() {
	captchaFlowGate <- struct{}{}
}

func runVKLegacyAuthContext(ctx context.Context, dialer N.Dialer, joinLink, displayName string, logger logger.ContextLogger) (string, error) {
	client := common.HttpClient(dialer)
	client.Jar = vkSharedCookieJar
	httpPost := func(targetURL string, form url.Values, extraHeaders map[string]string) (map[string]interface{}, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, strings.NewReader(form.Encode()))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("User-Agent", common.UserAgent)
		req.Header.Set("Origin", "https://vk.ru")
		req.Header.Set("Referer", "https://vk.ru/")
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		var result map[string]interface{}
		if err := json.Unmarshal(body, &result); err != nil {
			return nil, fmt.Errorf("json: %w (body: %s)", err, string(body[:minInt(len(body), 200)]))
		}
		return result, nil
	}
	cfg := &vkAuthConfig{
		AppID:           "6287487",
		ApiVersion:      "5.282",
		AppVersion:      "1.1",
		ProtocolVersion: "5",
	}
	logger.Debug(fmt.Sprintf("vk-auth: appID=%s api=%s appVersion=%s proto=%s", cfg.AppID, cfg.ApiVersion, cfg.AppVersion, cfg.ProtocolVersion))
	logger.Info("vk-auth: getting anonymous token")
	anonResp, err := httpPost("https://login.vk.ru/?act=get_anonym_token", url.Values{
		"client_id": {cfg.AppID},
	}, nil)
	if err != nil {
		return "", fmt.Errorf("get_anonym_token: %w", err)
	}
	dataMap, _ := anonResp["data"].(map[string]interface{})
	accessToken, _ := dataMap["access_token"].(string)
	if accessToken == "" {
		return "", fmt.Errorf("empty access_token: %v", anonResp)
	}
	logger.Debug("vk-auth: anon token OK")
	auth := map[string]string{"Authorization": "Bearer " + accessToken}
	logger.Info("vk-auth: getting call settings")
	settingsResp, err := httpPost("https://api.vk.ru/method/calls.getSettings", url.Values{
		"v": {cfg.ApiVersion},
	}, auth)
	if err != nil {
		return "", fmt.Errorf("calls.getSettings: %w", err)
	}
	if respObj, ok := settingsResp["response"].(map[string]interface{}); ok {
		if settings, ok := respObj["settings"].(map[string]interface{}); ok {
			if pk, ok := settings["public_key"].(string); ok {
				cfg.PublicKey = pk
			}
		}
	}
	logger.Debug(fmt.Sprintf("vk-auth: publicKey=%s", cfg.PublicKey))
	logger.Info("vk-auth: getting call preview")
	previewResp, err := httpPost("https://api.vk.ru/method/calls.getCallPreview", url.Values{
		"v":            {cfg.ApiVersion},
		"vk_join_link": {joinLink},
	}, auth)
	if err == nil {
		if respObj, ok := previewResp["response"].(map[string]interface{}); ok {
			if okLink, ok := respObj["ok_join_link"].(string); ok {
				cfg.OkJoinLink = okLink
			}
		}
	}
	logger.Info("vk-auth: getting call token")
	callParams := url.Values{
		"v":            {cfg.ApiVersion},
		"vk_join_link": {joinLink},
		"name":         {displayName},
	}
	var callToken string
	var apiBaseURL string
	var okJoinLink string
	for attempt := 0; attempt < 5; attempt++ {
		callResp, err := httpPost("https://api.vk.ru/method/calls.getAnonymousToken", callParams, auth)
		if err != nil {
			return "", fmt.Errorf("getAnonymousToken: %w", err)
		}
		if errObj, hasErr := callResp["error"].(map[string]interface{}); hasErr {
			errCode, _ := errObj["error_code"].(float64)
			codeStr := ""
			if errCode != 0 {
				codeStr = fmt.Sprintf("%d", int(errCode))
			}
			errMsg, _ := errObj["error_msg"].(string)
			if int(errCode) == 9 {
				return "", &ControlPlaneError{Stage: "vk_legacy", Kind: "rate_limit", Code: "9", Cause: ErrVKFloodControl}
			}
			if isVKAnonDisabledError(codeStr, errMsg) {
				return "", &ControlPlaneError{
					Stage:    "vk_legacy",
					Kind:     "anon_disabled",
					Code:     codeStr,
					Terminal: true,
					Cause:    fmt.Errorf("%w: %s", ErrVKAnonDisabled, errMsg),
				}
			}
			if int(errCode) == 14 {
				captchaErr := parseVKCaptchaError(errObj)
				if captchaErr == nil {
					return "", fmt.Errorf("captcha error missing fields: %v", errObj)
				}
				successToken, solveErr := solveVKCaptcha(ctx, captchaErr, dialer, logger)
				if solveErr != nil {
					return "", solveErr
				}
				logger.Info("vk-auth: captcha solved, retrying")
				captchaAttempt := captchaErr.captchaAttempt
				if captchaAttempt == "" || captchaAttempt == "0" {
					captchaAttempt = "1"
				}
				callParams = url.Values{
					"v":                {cfg.ApiVersion},
					"vk_join_link":     {joinLink},
					"name":             {displayName},
					"captcha_key":      {""},
					"captcha_sid":      {captchaErr.captchaSid},
					"is_sound_captcha": {"0"},
					"success_token":    {successToken},
					"captcha_ts":       {captchaErr.captchaTs},
					"captcha_attempt":  {captchaAttempt},
				}
				continue
			}
			return "", fmt.Errorf("VK API error: %v", errObj)
		}
		respMap, ok := callResp["response"].(map[string]interface{})
		if !ok {
			return "", fmt.Errorf("unexpected response: %v", callResp)
		}
		callToken, _ = respMap["token"].(string)
		apiBaseURL, _ = respMap["api_base_url"].(string)
		okJoinLink, _ = respMap["ok_join_link"].(string)
		break
	}
	if callToken == "" {
		return "", fmt.Errorf("failed to get call token")
	}
	logger.Info("vk-auth: authenticating with OK.ru")
	baseURL := strings.TrimRight(apiBaseURL, "/")
	if !strings.HasSuffix(baseURL, "/fb.do") {
		baseURL += "/fb.do"
	}
	deviceID := vkStableDeviceID
	sessionData, _ := json.Marshal(map[string]interface{}{
		"version":        2,
		"device_id":      deviceID,
		"client_version": cfg.AppVersion,
		"client_type":    "SDK_JS",
	})
	okResp, err := httpPost(baseURL, url.Values{
		"method":          {"auth.anonymLogin"},
		"session_data":    {string(sessionData)},
		"application_key": {cfg.PublicKey},
		"format":          {"json"},
	}, nil)
	if err != nil {
		return "", fmt.Errorf("anonymLogin: %w", err)
	}
	sessionKey, _ := okResp["session_key"].(string)
	if sessionKey == "" {
		return "", fmt.Errorf("missing session_key: %v", okResp)
	}
	logger.Debug("vk-auth: OK.ru session OK")
	finalJoinLink := okJoinLink
	if finalJoinLink == "" {
		finalJoinLink = cfg.OkJoinLink
	}
	if finalJoinLink == "" {
		finalJoinLink = joinLink
	}
	result := map[string]string{
		"sessionKey":      sessionKey,
		"applicationKey":  cfg.PublicKey,
		"apiBaseURL":      baseURL,
		"joinLink":        finalJoinLink,
		"anonymToken":     callToken,
		"appVersion":      cfg.AppVersion,
		"protocolVersion": cfg.ProtocolVersion,
	}
	jsonBytes, _ := json.Marshal(result)
	logger.Debug("vk-auth: done")
	return string(jsonBytes), nil
}

func solveVKCaptcha(ctx context.Context, captchaErr *vkCaptchaError, dialer N.Dialer, logger logger.ContextLogger) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-captchaFlowGate:
	}
	defer func() { captchaFlowGate <- struct{}{} }()

	logger.Info("vk-auth: captcha challenge requires user interaction")
	proxyPort := StartCaptchaProxy(captchaErr.redirectURI, dialer, logger)
	if proxyPort == 0 {
		return "", newControlPlaneError("vk_legacy", "captcha_proxy", "start_failed", ErrVKCaptchaRequired)
	}
	defer StopCaptchaProxy()

	challengeID := uuid.NewString()
	challengeContext, cancelChallenge := context.WithCancel(ctx)
	defer cancelChallenge()
	defer HC.ClearRuntimeChallenge(challengeID)
	HC.PublishRuntimeChallenge(HC.RuntimeChallenge{
		ID: challengeID, Kind: "vk_captcha", URL: fmt.Sprintf("http://127.0.0.1:%d/", proxyPort),
		CreatedAt: time.Now().UnixMilli(), ExpiresAt: time.Now().Add(captchaWindow).UnixMilli(),
	}, cancelChallenge)
	logger.Notice(fmt.Sprintf("vk-auth: challenge ready: %s", challengeID))
	result := GetCaptchaResultContext(challengeContext, captchaWindow)
	if result.Outcome == CaptchaSolved {
		return result.Token, nil
	}
	// Only a question the person actually closed ends the attempt. A window that ran out, a proxy
	// that died underneath the question and a wait that was torn down differ in exactly that: they
	// may be asked again, and saying "cancelled" for them told the caller to give up.
	code := "vk.captcha.cancelled"
	terminal := ctx.Err() == nil
	switch result.Outcome {
	case CaptchaTimedOut:
		code, terminal = "vk.captcha.timeout", false
	case CaptchaProxyFailed:
		code, terminal = "vk.captcha.proxy_failed", false
	case CaptchaCancelled:
		// The proxy went away rather than the person answering: another window is worth trying.
		code, terminal = "vk.captcha.proxy_gone", false
	}
	logger.Warn(fmt.Sprintf("vk-auth: captcha %s ended as %s (terminal=%t)", challengeID, code, terminal))
	return "", &ControlPlaneError{
		Stage: "vk_legacy", Kind: "captcha", Code: code, ChallengeID: challengeID,
		Terminal: terminal, Cause: ErrVKCaptchaRequired,
	}
}

func parseVKCaptchaError(errObj map[string]interface{}) *vkCaptchaError {
	redirectURI, _ := errObj["redirect_uri"].(string)
	if redirectURI == "" {
		return nil
	}
	captchaSid := ""
	if sid, ok := errObj["captcha_sid"].(string); ok {
		captchaSid = sid
	} else if sidNum, ok := errObj["captcha_sid"].(float64); ok {
		captchaSid = fmt.Sprintf("%.0f", sidNum)
	}
	captchaTs := captchaFieldString(errObj["captcha_ts"])
	captchaAttempt := captchaFieldString(errObj["captcha_attempt"])
	return &vkCaptchaError{
		captchaSid:     captchaSid,
		redirectURI:    redirectURI,
		captchaTs:      captchaTs,
		captchaAttempt: captchaAttempt,
	}
}

func captchaFieldString(value interface{}) string {
	switch value := value.(type) {
	case string:
		return value
	case float64:
		return fmt.Sprintf("%.0f", value)
	default:
		return ""
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
