//go:build with_utls

package tls

import (
	"context"
	"testing"

	utls "github.com/metacubex/utls"
	"github.com/stretchr/testify/require"
)

func TestRealityClientFallbackURL(t *testing.T) {
	t.Parallel()

	require.Equal(t, "https://example.com", realityClientFallbackURL("example.com", ""))
	require.Equal(t, "https://example.com/path", realityClientFallbackURL("example.com", "/path"))
	require.Equal(t, "https://example.com?ed=2560", realityClientFallbackURL("example.com", "?ed=2560"))
	require.Equal(t, "https://example.com/path", realityClientFallbackURL("example.com", "path"))
}

func TestRealityClientConfigClonePreservesContextAndSpiderX(t *testing.T) {
	t.Parallel()

	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	config := &RealityClientConfig{
		ctx:     ctx,
		uClient: &UTLSClientConfig{config: &utls.Config{}},
		spiderX: "/assets?ed=2560",
	}
	cloned, ok := config.Clone().(*RealityClientConfig)
	require.True(t, ok)
	require.Equal(t, ctx, cloned.ctx)
	require.Equal(t, "/assets?ed=2560", cloned.spiderX)
}
