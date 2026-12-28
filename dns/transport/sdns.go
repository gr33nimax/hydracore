package transport

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/ameshkov/dnscrypt/v2"
	mDNS "github.com/miekg/dns"
	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/dns"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var _ adapter.DNSTransport = (*SDNSTransport)(nil)

func RegisterSDNS(registry *dns.TransportRegistry) {
	dns.RegisterTransport[option.SDNSDNSServerOptions](registry, C.DNSTypeSDNS, NewSDNSTransport)
}

type SDNSTransport struct {
	dns.TransportAdapter
	client       *dnscrypt.Client
	name         string
	stamp        string
	dialFn       func(stamp string) (*dnscrypt.ResolverInfo, error)
	exchangeFn   func(message *mDNS.Msg, info *dnscrypt.ResolverInfo) (*mDNS.Msg, error)
	nowFn        func() time.Time
	mtx          sync.Mutex
	resolverInfo *dnscrypt.ResolverInfo
}

func NewSDNSTransport(ctx context.Context, logger log.ContextLogger, tag string, options option.SDNSDNSServerOptions) (adapter.DNSTransport, error) {
	transportDialer, err := dns.NewRemoteDialer(ctx, options.RemoteDNSServerOptions)
	if err != nil {
		return nil, err
	}
	client := &dnscrypt.Client{
		Net:     "udp",
		Timeout: 10 * time.Second,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return transportDialer.DialContext(ctx, N.NetworkName(network), M.ParseSocksaddr(addr))
		},
	}
	return &SDNSTransport{
		TransportAdapter: dns.NewTransportAdapterWithRemoteOptions(C.DNSTypeSDNS, tag, options.RemoteDNSServerOptions),
		client:           client,
		name:             tag,
		stamp:            options.Stamp,
		dialFn:           client.Dial,
		exchangeFn:       client.Exchange,
		nowFn:            time.Now,
	}, nil
}

func (t *SDNSTransport) Name() string {
	return t.name
}

func (t *SDNSTransport) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	return nil
}

func (t *SDNSTransport) Reset() {
	t.mtx.Lock()
	t.resolverInfo = nil
	t.mtx.Unlock()
}

func (t *SDNSTransport) now() time.Time {
	if t.nowFn != nil {
		return t.nowFn()
	}
	return time.Now()
}

func (t *SDNSTransport) isExpired(info *dnscrypt.ResolverInfo) bool {
	if info == nil {
		return true
	}
	cert := info.ResolverCert
	if cert == nil {
		return false
	}
	nowUnix := t.now().Unix()
	if cert.NotAfter != 0 && nowUnix >= int64(cert.NotAfter) {
		return true
	}
	if cert.NotBefore != 0 && nowUnix < int64(cert.NotBefore) {
		return true
	}
	return false
}

func (t *SDNSTransport) getResolverInfo(ctx context.Context) (*dnscrypt.ResolverInfo, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	t.mtx.Lock()
	defer t.mtx.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if t.resolverInfo != nil && !t.isExpired(t.resolverInfo) {
		return t.resolverInfo, true, nil
	}
	info, err := t.dialFn(t.stamp)
	if err != nil {
		return nil, false, err
	}
	t.resolverInfo = info
	return info, false, nil
}

func (t *SDNSTransport) invalidateIfSame(stale *dnscrypt.ResolverInfo) {
	t.mtx.Lock()
	if t.resolverInfo == stale {
		t.resolverInfo = nil
	}
	t.mtx.Unlock()
}

func (t *SDNSTransport) Exchange(ctx context.Context, message *mDNS.Msg) (*mDNS.Msg, error) {
	info, fromCache, err := t.getResolverInfo(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := t.exchangeFn(message, info)
	if err == nil || !fromCache || ctx.Err() != nil {
		return resp, err
	}
	t.invalidateIfSame(info)
	freshInfo, _, dialErr := t.getResolverInfo(ctx)
	if dialErr != nil {
		return nil, err
	}
	return t.exchangeFn(message, freshInfo)
}

func (t *SDNSTransport) ExchangeAsync(ctx context.Context, message *mDNS.Msg, callback func(response *mDNS.Msg, err error)) {
	callback(t.Exchange(ctx, message))
}
