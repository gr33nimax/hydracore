//go:build !with_masque && !with_wireguard

package hydractl

import (
	"context"

	HC "github.com/sagernet/sing-box/common/hydracore"
	"github.com/sagernet/sing-box/log"
)

func newDefaultWarpProber(_ context.Context, _ log.ContextLogger) HC.WarpProber {
	return nil
}
