package vkparasite

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/quic-go"
	HC "github.com/sagernet/sing-box/common/hydracore"
	callvk "github.com/sagernet/sing-box/transport/call/vk"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

func TestValidateClientOptionsEmptyAndFullJoinLinks(t *testing.T) {
	t.Parallel()
	base := func(links []string) ClientOptions {
		return ClientOptions{
			Server:       M.ParseSocksaddr("127.0.0.1:8443"),
			JoinLinks:    links,
			User:         "u",
			Password:     "p",
			ObfsPassword: "obfs",
			Credentials:  func(context.Context, string) (TURNCredentials, error) { return TURNCredentials{}, nil },
		}
	}

	opts0, err := validateClientOptions(base(nil))
	require.NoError(t, err)
	require.Nil(t, opts0.JoinLinks)
	require.Equal(t, "vkteams://group/0", joinLinkForWorker(opts0.JoinLinks, 0))
	require.Equal(t, "vkteams://group/3", joinLinkForWorker(opts0.JoinLinks, 7))

	_, err = validateClientOptions(base([]string{"https://vk.com/call/join/only-one"}))
	require.Error(t, err)

	links4 := []string{
		"https://vk.com/call/join/1",
		"https://vk.com/call/join/2",
		"https://vk.com/call/join/3",
		"https://vk.com/call/join/4",
	}
	opts4, err := validateClientOptions(base(links4))
	require.NoError(t, err)
	require.Equal(t, "https://vk.com/call/join/2", joinLinkForWorker(opts4.JoinLinks, 5))
}

func TestReconnectPathStopsForTerminalFailure(t *testing.T) {
	assertReconnectAttempts(t, &dialOutcome{err: errors.New("dial failed"), failure: &HC.TransportFailure{Domain: "AUTH", Terminal: true}}, 1)
}

func TestReconnectPathRetriesNonTerminalFailure(t *testing.T) {
	assertReconnectAttempts(t, &dialOutcome{err: errors.New("dial failed"), failure: &HC.TransportFailure{Domain: "AUTH"}}, 2)
}

func TestReconnectPathRetriesUnclassifiedFailure(t *testing.T) {
	assertReconnectAttempts(t, errors.New("dial failed"), 2)
}

func TestTerminalFailureHealthSnapshotIsFailed(t *testing.T) {
	var attempts atomic.Int32
	client := &Client{options: ClientOptions{Workers: 1}, startedAt: time.Now()}
	controlErr := &callvk.ControlPlaneError{Stage: "vk_auth", Kind: "captcha", Terminal: true, Cause: errors.New("cancelled")}
	failure := client.recordPathFailure(controlErr)
	client.relay = NewQUICRelay(t.Context(), QUICRelayOptions{
		PathCount: 1,
		DialPath: func(_ context.Context, _ uint16) (*quic.Conn, io.Closer, error) {
			attempts.Add(1)
			return nil, nil, &dialOutcome{err: controlErr, failure: failure}
		},
	})
	defer client.relay.Close()
	client.relay.Start()
	require.Eventually(t, func() bool { return attempts.Load() == 1 }, time.Second, 10*time.Millisecond)

	health := client.healthSnapshot(time.Now())
	require.Equal(t, HC.TransportStateFailed, health.State)
	require.NotNil(t, health.Failure)
	require.Equal(t, "AUTH", health.Failure.Domain)
	require.True(t, health.Failure.Terminal)
}

func assertReconnectAttempts(t *testing.T, dialErr error, wantAttempts int32) {
	t.Helper()
	var attempts atomic.Int32
	relay := NewQUICRelay(t.Context(), QUICRelayOptions{
		PathCount: 1,
		DialPath: func(_ context.Context, _ uint16) (*quic.Conn, io.Closer, error) {
			attempts.Add(1)
			return nil, nil, dialErr
		},
	})
	defer relay.Close()
	relay.Start()
	require.Eventually(t, func() bool { return attempts.Load() >= wantAttempts }, 2*time.Second, 10*time.Millisecond)
	if wantAttempts == 1 {
		time.Sleep(600 * time.Millisecond)
		require.Equal(t, wantAttempts, attempts.Load())
	}
}
