//go:build with_masque || with_wireguard

package hydractl

import (
	"context"

	"github.com/sagernet/sing-box/adapter"
	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/log"
	warpprobe "github.com/sagernet/sing-box/protocol/warp/probe"
	"github.com/sagernet/sing/service"
)

func newDefaultWarpProber(ctx context.Context, logger log.ContextLogger) HC.WarpProber {
	return warpprobe.NewProber(service.FromContext[adapter.CacheFile](ctx), logger)
}
