package vk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	neturl "net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

func mockTeamsPost(t *testing.T, serverDate, turnUser, turnPass string, turnURLs []string, steps *[]string) teamsPost {
	t.Helper()
	return func(ctx context.Context, targetURL, contentType, body string, headers map[string]string) (map[string]interface{}, string, error) {
		switch {
		case strings.HasSuffix(targetURL, "/rapi/auth/guest"):
			*steps = append(*steps, "guest")
			var req map[string]interface{}
			require.NoError(t, json.Unmarshal([]byte(body), &req))
			return map[string]interface{}{
				"results": map[string]interface{}{
					"token": "guest-tok",
					"sn":    "12345@chat.agent",
				},
			}, serverDate, nil
		case strings.HasSuffix(targetURL, "/wim/aim/startSession"):
			*steps = append(*steps, "startSession")
			vals, err := neturl.ParseQuery(body)
			require.NoError(t, err)
			require.Equal(t, "guest-tok", vals.Get("a"))
			require.Equal(t, "12345@chat.agent", vals.Get("userSn"))
			return map[string]interface{}{
				"response": map[string]interface{}{
					"data": map[string]interface{}{
						"aimsid": "aimsid-1",
					},
				},
			}, serverDate, nil
		case strings.HasSuffix(targetURL, "/rapi/okcalls/getAuthToken"):
			*steps = append(*steps, "getAuthToken")
			require.Equal(t, "aimsid-1", headers["X-Teams-Aimsid"])
			return map[string]interface{}{
				"results": map[string]interface{}{
					"token": "ok-auth-tok",
				},
			}, serverDate, nil
		case targetURL == teamsOKURL:
			vals, err := neturl.ParseQuery(body)
			require.NoError(t, err)
			method := vals.Get("method")
			*steps = append(*steps, method)
			if method == "auth.anonymLogin" {
				return map[string]interface{}{
					"session_key": "ok-sess-1",
				}, serverDate, nil
			}
			require.Equal(t, "vchat.startConversation", method)
			require.Equal(t, "ok-sess-1", vals.Get("session_key"))
			require.Equal(t, "ok-auth-tok", vals.Get("anonymToken"))
			rawURLs := make([]interface{}, 0, len(turnURLs))
			for _, u := range turnURLs {
				rawURLs = append(rawURLs, u)
			}
			return map[string]interface{}{
				"turn_server": map[string]interface{}{
					"username":   turnUser,
					"credential": turnPass,
					"urls":       rawURLs,
				},
			}, serverDate, nil
		default:
			t.Fatalf("unexpected teams POST url: %s", targetURL)
			return nil, "", nil
		}
	}
}

func TestMintTeamsCredentialsFlow(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	expiryUnix := now.Add(4 * time.Hour).Unix()
	turnUser := strconv.FormatInt(expiryUnix, 10) + ":teams-user"

	var steps []string
	post := mockTeamsPost(
		t,
		now.Format(http.TimeFormat),
		turnUser,
		"teams-pass",
		[]string{"turn:turn.example.invalid:3478?transport=udp"},
		&steps,
	)

	server, expiresAt, err := mintTeamsCredentials(context.Background(), post, func() time.Time { return now })
	require.NoError(t, err)
	require.Equal(t, []string{"guest", "startSession", "getAuthToken", "auth.anonymLogin", "vchat.startConversation"}, steps)
	require.Equal(t, turnUser, server.Username)
	require.Equal(t, "teams-pass", server.Credential)
	require.Equal(t, []string{"turn:turn.example.invalid:3478?transport=udp"}, server.URLs)
	require.Equal(t, now.Add(4*time.Hour-teamsExpiryMargin), expiresAt)
}

func TestVKTeamsStorePendingConfirmAndDrop(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "vk_teams_creds.json")
	now := time.Now()
	expiresAt := now.Add(2 * time.Hour)
	server := TurnServer{
		URLs:       []string{"turn:turn.example.invalid:3478?transport=udp"},
		Username:   "u1",
		Credential: "p1",
	}

	store1 := newVKTeamsStore(path, true)
	store1.save("vkteams://group/0", server, expiresAt, nil)

	// Reopening before Confirm() simulates an interrupted previous run -> dropped.
	store2 := newVKTeamsStore(path, true)
	_, _, ok := store2.load("vkteams://group/0", now, nil)
	require.False(t, ok, "unconfirmed credentials from previous run must be dropped")

	// Save and Confirm -> persisted across runs.
	store2.save("vkteams://group/0", server, expiresAt, nil)
	store2.confirm("vkteams://group/0", nil)

	store3 := newVKTeamsStore(path, true)
	loaded, loadedExp, ok := store3.load("vkteams://group/0", now, nil)
	require.True(t, ok)
	require.Equal(t, server.Username, loaded.Username)
	require.WithinDuration(t, expiresAt, loadedExp, time.Second)

	// drop removes from disk.
	store3.drop("vkteams://group/0", nil)
	_, _, ok = store3.load("vkteams://group/0", now, nil)
	require.False(t, ok)
}

func TestTeamsExpiryClockSkew(t *testing.T) {
	t.Parallel()
	serverNow := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	localNow := serverNow.Add(5 * time.Hour) // local clock 5h ahead
	turnExp := serverNow.Add(3 * time.Hour)

	username := strconv.FormatInt(turnExp.Unix(), 10) + ":abc"
	got := teamsExpiry(username, serverNow.Format(http.TimeFormat), localNow)
	expected := localNow.Add(3*time.Hour - teamsExpiryMargin)
	require.Equal(t, expected, got)
}

func TestVKTeamsStoreRateLimitLockout(t *testing.T) {
	t.Parallel()
	now := time.Now()
	store := newVKTeamsStore(filepath.Join(t.TempDir(), "creds.json"), true)
	var calls atomic.Int32
	postFactory := func() (teamsPost, error) {
		return func(ctx context.Context, targetURL, contentType, body string, headers map[string]string) (map[string]interface{}, string, error) {
			calls.Add(1)
			return map[string]interface{}{
				"error_code": float64(9),
				"error_msg":  "rate limit exceeded",
			}, now.Format(http.TimeFormat), nil
		}, nil
	}

	_, _, err := store.fetch(context.Background(), "vkteams://group/0", postFactory, func() time.Time { return now }, nil)
	require.ErrorIs(t, err, ErrVKFloodControl)
	require.Equal(t, int32(1), calls.Load())

	// Second call while locked out does not hit network.
	_, _, err = store.fetch(context.Background(), "vkteams://group/0", postFactory, func() time.Time { return now.Add(5 * time.Second) }, nil)
	require.ErrorIs(t, err, ErrVKFloodControl)
	require.Equal(t, int32(1), calls.Load())
}

func TestVKCallsAnonDisabledErrors(t *testing.T) {
	t.Parallel()
	err960 := vkCallsResponseError(map[string]interface{}{
		"error": map[string]interface{}{
			"error_code": float64(960),
			"error_msg":  "Anonymous calls are disabled",
		},
	})
	require.ErrorIs(t, err960, ErrVKAnonDisabled)
	cpe, ok := AsControlPlaneError(err960)
	require.True(t, ok)
	require.Equal(t, "anon_disabled", cpe.Kind)
	require.True(t, cpe.Terminal)

	errOK9005 := vkCallsOKResponseError(map[string]interface{}{
		"error_code": float64(9005),
		"error_msg":  "anonymous calls are disabled for this conversation",
	})
	require.ErrorIs(t, errOK9005, ErrVKAnonDisabled)
	cpeOK, ok := AsControlPlaneError(errOK9005)
	require.True(t, ok)
	require.Equal(t, "anon_disabled", cpeOK.Kind)
}

func TestTURNCredentialProviderTeamsOptionsAndFallback(t *testing.T) {
	t.Parallel()
	now := time.Now()
	serverDate := now.Format(http.TimeFormat)
	turnUser := strconv.FormatInt(now.Add(3*time.Hour).Unix(), 10) + ":teams-ok"

	t.Run("teams_mode_and_immediate_invalidate", func(t *testing.T) {
		var vkCalls, mintCalls atomic.Int32
		credsPath := filepath.Join(t.TempDir(), "creds.json")
		provider := NewTURNCredentialProviderWithOptions(nil, nil, TURNCredentialOptions{
			VKAuthMode:      VKAuthModeTeams,
			CredentialsPath: credsPath,
		})
		provider.limiter = newVKControlPlaneLimiter()
		provider.fetchVKFunc = func(ctx context.Context, dialer N.Dialer, joinLink, displayName string, log logger.ContextLogger) (TurnServer, error) {
			vkCalls.Add(1)
			return TurnServer{}, errors.New("should not call fetchVK")
		}
		provider.teamsPostFactory = func() (teamsPost, error) {
			var steps []string
			post := mockTeamsPost(t, serverDate, turnUser, "pw", []string{"turn:t.invalid:3478"}, &steps)
			return func(ctx context.Context, targetURL, contentType, body string, headers map[string]string) (map[string]interface{}, string, error) {
				if strings.HasSuffix(targetURL, "/rapi/auth/guest") {
					mintCalls.Add(1)
				}
				return post(ctx, targetURL, contentType, body, headers)
			}, nil
		}

		srv, err := provider.Fetch(context.Background(), "https://vk.com/call/join/test")
		require.NoError(t, err)
		require.Equal(t, turnUser, srv.Username)
		require.Equal(t, int32(0), vkCalls.Load())
		require.Equal(t, int32(1), mintCalls.Load())

		provider.Confirm("https://vk.com/call/join/test")
		// Immediate drop on single Invalidate for Teams credentials.
		provider.Invalidate("https://vk.com/call/join/test")
		_, loaded := provider.cached("https://vk.com/call/join/test")
		require.False(t, loaded)

		_, err = provider.Fetch(context.Background(), "https://vk.com/call/join/test")
		require.NoError(t, err)
		require.Equal(t, int32(2), mintCalls.Load())
	})

	t.Run("auto_fallback_on_anon_disabled", func(t *testing.T) {
		var vkCalls, mintCalls atomic.Int32
		provider := NewTURNCredentialProviderWithOptions(nil, nil, TURNCredentialOptions{
			VKAuthMode:      VKAuthModeAuto,
			CredentialsPath: filepath.Join(t.TempDir(), "creds.json"),
		})
		provider.limiter = newVKControlPlaneLimiter()
		provider.fetchVKFunc = func(ctx context.Context, dialer N.Dialer, joinLink, displayName string, log logger.ContextLogger) (TurnServer, error) {
			vkCalls.Add(1)
			return TurnServer{}, &ControlPlaneError{
				Stage:    "vk_calls",
				Kind:     "anon_disabled",
				Code:     "960",
				Terminal: true,
				Cause:    ErrVKAnonDisabled,
			}
		}
		provider.teamsPostFactory = func() (teamsPost, error) {
			var steps []string
			post := mockTeamsPost(t, serverDate, turnUser, "pw", []string{"turn:t.invalid:3478"}, &steps)
			return func(ctx context.Context, targetURL, contentType, body string, headers map[string]string) (map[string]interface{}, string, error) {
				if strings.HasSuffix(targetURL, "/rapi/auth/guest") {
					mintCalls.Add(1)
				}
				return post(ctx, targetURL, contentType, body, headers)
			}, nil
		}

		srv, err := provider.Fetch(context.Background(), "https://vk.com/call/join/link1")
		require.NoError(t, err)
		require.Equal(t, turnUser, srv.Username)
		require.Equal(t, int32(1), vkCalls.Load())
		require.Equal(t, int32(1), mintCalls.Load())
		require.True(t, provider.anonDisabled.Load())

		// Next link skips fetchVK because anonDisabled is latched.
		_, err = provider.Fetch(context.Background(), "https://vk.com/call/join/link2")
		require.NoError(t, err)
		require.Equal(t, int32(1), vkCalls.Load())
		require.Equal(t, int32(2), mintCalls.Load())
	})

	t.Run("links_mode_does_not_fallback", func(t *testing.T) {
		provider := NewTURNCredentialProviderWithOptions(nil, nil, TURNCredentialOptions{
			VKAuthMode:      VKAuthModeLinks,
			CredentialsPath: filepath.Join(t.TempDir(), "creds.json"),
		})
		provider.limiter = newVKControlPlaneLimiter()
		provider.fetchVKFunc = func(ctx context.Context, dialer N.Dialer, joinLink, displayName string, log logger.ContextLogger) (TurnServer, error) {
			return TurnServer{}, &ControlPlaneError{
				Stage:    "vk_calls",
				Kind:     "anon_disabled",
				Code:     "960",
				Terminal: true,
				Cause:    ErrVKAnonDisabled,
			}
		}

		_, err := provider.Fetch(context.Background(), "https://vk.com/call/join/link1")
		require.ErrorIs(t, err, ErrVKAnonDisabled)
		require.False(t, provider.anonDisabled.Load())
	})
}
