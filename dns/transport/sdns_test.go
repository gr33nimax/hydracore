package transport

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ameshkov/dnscrypt/v2"
	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func newTestSDNS(
	dialFn func(stamp string) (*dnscrypt.ResolverInfo, error),
	exchangeFn func(message *mDNS.Msg, info *dnscrypt.ResolverInfo) (*mDNS.Msg, error),
	nowFn func() time.Time,
) *SDNSTransport {
	return &SDNSTransport{
		name:       "test-sdns",
		stamp:      "sdns://test",
		dialFn:     dialFn,
		exchangeFn: exchangeFn,
		nowFn:      nowFn,
	}
}

func TestSDNSCachesResolverInfoConcurrently(t *testing.T) {
	var dials atomic.Int32
	var exchanges atomic.Int32
	info := &dnscrypt.ResolverInfo{
		ServerAddress: "127.0.0.1:5353",
		ResolverCert: &dnscrypt.Cert{
			Serial:   1,
			NotAfter: uint32(time.Now().Add(time.Hour).Unix()),
		},
	}
	tr := newTestSDNS(
		func(string) (*dnscrypt.ResolverInfo, error) {
			dials.Add(1)
			time.Sleep(10 * time.Millisecond)
			return info, nil
		},
		func(msg *mDNS.Msg, got *dnscrypt.ResolverInfo) (*mDNS.Msg, error) {
			require.Same(t, info, got)
			exchanges.Add(1)
			return msg, nil
		},
		time.Now,
	)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5 {
				resp, err := tr.Exchange(context.Background(), new(mDNS.Msg))
				require.NoError(t, err)
				require.NotNil(t, resp)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), dials.Load())
	require.Equal(t, int32(40), exchanges.Load())
}

func TestSDNSResetAndExpiryRedial(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var dials atomic.Int32
	tr := newTestSDNS(
		func(string) (*dnscrypt.ResolverInfo, error) {
			serial := uint32(dials.Add(1))
			return &dnscrypt.ResolverInfo{
				ResolverCert: &dnscrypt.Cert{
					Serial:   serial,
					NotAfter: uint32(now.Add(10 * time.Minute).Unix()),
				},
			}, nil
		},
		func(msg *mDNS.Msg, _ *dnscrypt.ResolverInfo) (*mDNS.Msg, error) {
			return msg, nil
		},
		func() time.Time { return now },
	)

	_, err := tr.Exchange(context.Background(), new(mDNS.Msg))
	require.NoError(t, err)
	require.Equal(t, int32(1), dials.Load())

	tr.Reset()
	_, err = tr.Exchange(context.Background(), new(mDNS.Msg))
	require.NoError(t, err)
	require.Equal(t, int32(2), dials.Load())

	now = now.Add(11 * time.Minute)
	_, err = tr.Exchange(context.Background(), new(mDNS.Msg))
	require.NoError(t, err)
	require.Equal(t, int32(3), dials.Load())
}

func TestSDNSRetriesOnceOnCachedExchangeError(t *testing.T) {
	var dials atomic.Int32
	first := &dnscrypt.ResolverInfo{ResolverCert: &dnscrypt.Cert{Serial: 1}}
	second := &dnscrypt.ResolverInfo{ResolverCert: &dnscrypt.Cert{Serial: 2}}
	var firstFailed atomic.Bool

	tr := newTestSDNS(
		func(string) (*dnscrypt.ResolverInfo, error) {
			if dials.Add(1) == 1 {
				return first, nil
			}
			return second, nil
		},
		func(msg *mDNS.Msg, info *dnscrypt.ResolverInfo) (*mDNS.Msg, error) {
			if info == first && firstFailed.Load() {
				return nil, errors.New("stale resolver cert")
			}
			return msg, nil
		},
		time.Now,
	)

	// Warm cache.
	_, err := tr.Exchange(context.Background(), new(mDNS.Msg))
	require.NoError(t, err)
	require.Equal(t, int32(1), dials.Load())

	// Simulate cached failure; must invalidate, redial once, and succeed.
	firstFailed.Store(true)
	_, err = tr.Exchange(context.Background(), new(mDNS.Msg))
	require.NoError(t, err)
	require.Equal(t, int32(2), dials.Load())
}

func TestSDNSCanceledContextReturnsImmediately(t *testing.T) {
	var dials atomic.Int32
	tr := newTestSDNS(
		func(string) (*dnscrypt.ResolverInfo, error) {
			dials.Add(1)
			return &dnscrypt.ResolverInfo{}, nil
		},
		func(msg *mDNS.Msg, _ *dnscrypt.ResolverInfo) (*mDNS.Msg, error) {
			return msg, nil
		},
		time.Now,
	)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := tr.Exchange(ctx, new(mDNS.Msg))
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int32(0), dials.Load())
}
