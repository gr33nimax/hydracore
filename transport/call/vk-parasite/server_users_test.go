package vkparasite

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestServerUpdateUsersHotSwapAndEviction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server, err := NewServer(ctx, ServerOptions{
		ObfsPassword: "test-obfs-password",
		Users: []ServerUser{
			{Name: "alice", Password: "alice-password-1", MaxSessions: 2},
			{Name: "bob", Password: "bob-password-1", MaxSessions: 1},
		},
		MaxSessions: 4,
		SessionHandler: func(info SessionInfo, relay *QUICRelay) error {
			return nil
		},
	}, nil)
	require.NoError(t, err)
	defer server.Close()

	require.True(t, server.authorize("alice", "alice-password-1"))
	require.True(t, server.authorize("bob", "bob-password-1"))
	require.False(t, server.authorize("carol", "carol-password-1"))

	aliceID := [16]byte{1}
	bobID := [16]byte{2}
	aliceSession, _, err := server.getOrCreateSession(authRequest{
		SessionID:   aliceID,
		User:        "alice",
		Conv:        1,
		WorkerTotal: DefaultWorkerCount,
	})
	require.NoError(t, err)
	bobSession, _, err := server.getOrCreateSession(authRequest{
		SessionID:   bobID,
		User:        "bob",
		Conv:        2,
		WorkerTotal: DefaultWorkerCount,
	})
	require.NoError(t, err)
	require.NotNil(t, aliceSession.relay)
	require.NotNil(t, bobSession.relay)

	// Invalid updates must be rejected without mutating active users.
	require.Error(t, server.UpdateUsers([]ServerUser{
		{Name: "dup", Password: "pw1"},
		{Name: "dup", Password: "pw2"},
	}))
	require.Error(t, server.UpdateUsers([]ServerUser{
		{Name: "alice", Password: "pw1", MaxSessions: 10},
	}))
	require.True(t, server.authorize("bob", "bob-password-1"))

	// Rotate alice's password, remove bob, add carol.
	require.NoError(t, server.UpdateUsers([]ServerUser{
		{Name: "alice", Password: "alice-password-2", MaxSessions: 2},
		{Name: "carol", Password: "carol-password-1", MaxSessions: 1},
	}))
	require.False(t, server.authorize("alice", "alice-password-1"))
	require.True(t, server.authorize("alice", "alice-password-2"))
	require.False(t, server.authorize("bob", "bob-password-1"))
	require.True(t, server.authorize("carol", "carol-password-1"))

	// Removed user's session must be gone and its relay closed asynchronously.
	server.sessionsMu.Lock()
	_, hasAlice := server.sessions[aliceID]
	_, hasBob := server.sessions[bobID]
	_, hasBobCount := server.userSessions["bob"]
	server.sessionsMu.Unlock()
	require.True(t, hasAlice)
	require.False(t, hasBob)
	require.False(t, hasBobCount)

	require.Eventually(t, func() bool {
		return bobSession.relay.ctx.Err() != nil
	}, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, aliceSession.relay.ctx.Err())

	// Concurrent authorize and UpdateUsers must be race-free.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 50 {
				if i%2 == 0 {
					_ = server.UpdateUsers([]ServerUser{
						{Name: "alice", Password: "alice-password-2", MaxSessions: 2},
					})
				} else {
					_ = server.UpdateUsers([]ServerUser{
						{Name: "alice", Password: "alice-password-2", MaxSessions: 2},
						{Name: "carol", Password: "carol-password-1", MaxSessions: 1},
					})
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				_ = server.authorize("alice", "alice-password-2")
				_ = server.authorize("carol", "carol-password-1")
			}
		}()
	}
	wg.Wait()

	// Empty list disables all users cleanly.
	require.NoError(t, server.UpdateUsers(nil))
	require.False(t, server.authorize("alice", "alice-password-2"))
	require.Eventually(t, func() bool {
		return aliceSession.relay.ctx.Err() != nil
	}, 2*time.Second, 10*time.Millisecond)
}
