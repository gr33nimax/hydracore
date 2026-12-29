//go:build with_gvisor

package csqtt

import (
	"context"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/gvisor/pkg/buffer"
	"github.com/sagernet/gvisor/pkg/tcpip"
	"github.com/sagernet/gvisor/pkg/tcpip/header"
	"github.com/sagernet/gvisor/pkg/tcpip/network/ipv4"
	"github.com/sagernet/gvisor/pkg/tcpip/network/ipv6"
	"github.com/sagernet/gvisor/pkg/tcpip/stack"
	"github.com/sagernet/gvisor/pkg/tcpip/transport/icmp"
	"github.com/sagernet/gvisor/pkg/tcpip/transport/tcp"
	"github.com/sagernet/gvisor/pkg/tcpip/transport/udp"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-tun"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/sagernet/sing/service"
)

type tunnelStack struct {
	stack         *stack.Stack
	mtu           uint32
	dispatcher    atomic.Pointer[stack.NetworkDispatcher]
	onDownlink    func([]byte)
	icmpForwarder *tun.ICMPForwarder
	udpForwarder  *tun.UDPForwarder
	done          chan struct{}
	closeOnce     sync.Once
}

func newTunnelStack(
	ctx context.Context,
	logger logger.ContextLogger,
	gatewayV4 netip.Prefix,
	gatewayV6 netip.Prefix,
	mtu uint32,
	udpTimeout time.Duration,
	handler tun.Handler,
	onDownlink func([]byte),
) (*tunnelStack, error) {
	ts := &tunnelStack{
		mtu:        mtu,
		onDownlink: onDownlink,
		done:       make(chan struct{}),
	}
	ipStack, err := tun.NewGVisorStackWithOptions((*linkEndpoint)(ts), stack.NICOptions{}, false)
	if err != nil {
		return nil, err
	}
	for _, prefix := range []netip.Prefix{gatewayV4, gatewayV6} {
		if !prefix.IsValid() {
			continue
		}
		protoAddr := tcpip.ProtocolAddress{
			AddressWithPrefix: tcpip.AddressWithPrefix{
				Address:   tun.AddressFromAddr(prefix.Addr()),
				PrefixLen: prefix.Bits(),
			},
		}
		if prefix.Addr().Is4() {
			protoAddr.Protocol = ipv4.ProtocolNumber
		} else {
			protoAddr.Protocol = ipv6.ProtocolNumber
		}
		if gErr := ipStack.AddProtocolAddress(tun.DefaultNIC, protoAddr, stack.AddressProperties{}); gErr != nil {
			ipStack.Close()
			return nil, E.New("csqtt: add stack address ", protoAddr.AddressWithPrefix, ": ", gErr.String())
		}
	}
	ts.stack = ipStack

	ipStack.SetTransportProtocolHandler(tcp.ProtocolNumber, tun.NewTCPForwarder(ctx, ipStack, handler).HandlePacket)

	var interfaceFinder adapter.NetworkManager
	if nm := service.FromContext[adapter.NetworkManager](ctx); nm != nil {
		interfaceFinder = nm
	}
	var finderOpts tun.UDPNatOptions
	finderOpts.Timeout = udpTimeout
	finderOpts.Shared = true
	if interfaceFinder != nil {
		finderOpts.InterfaceFinder = interfaceFinder.InterfaceFinder()
	}
	udpForwarder := tun.NewUDPForwarder(ctx, ipStack, handler, finderOpts)
	ipStack.SetTransportProtocolHandler(udp.ProtocolNumber, udpForwarder.HandlePacket)
	ts.udpForwarder = udpForwarder

	icmpForwarder := tun.NewICMPForwarder(ipStack, handler, logger)
	ipStack.SetTransportProtocolHandler(icmp.ProtocolNumber4, icmpForwarder.HandlePacket)
	ipStack.SetTransportProtocolHandler(icmp.ProtocolNumber6, icmpForwarder.HandlePacket)
	ts.icmpForwarder = icmpForwarder

	return ts, nil
}

func (ts *tunnelStack) Start() error {
	if ts.udpForwarder != nil {
		return ts.udpForwarder.Start()
	}
	return nil
}

func (ts *tunnelStack) Inject(rawIP []byte) {
	if len(rawIP) == 0 {
		return
	}
	dp := ts.dispatcher.Load()
	if dp == nil || *dp == nil {
		return
	}
	var proto tcpip.NetworkProtocolNumber
	switch header.IPVersion(rawIP) {
	case header.IPv4Version:
		proto = header.IPv4ProtocolNumber
	case header.IPv6Version:
		proto = header.IPv6ProtocolNumber
	default:
		return
	}
	pb := stack.NewPacketBuffer(stack.PacketBufferOptions{
		Payload: buffer.MakeWithData(rawIP),
	})
	(*dp).DeliverNetworkPacket(proto, pb)
	pb.DecRef()
}

func (ts *tunnelStack) Close() error {
	ts.closeOnce.Do(func() {
		close(ts.done)
		if ts.icmpForwarder != nil {
			ts.icmpForwarder.Close()
		}
		if ts.udpForwarder != nil {
			_ = ts.udpForwarder.Close()
		}
		if ts.stack != nil {
			ts.stack.Close()
			for _, ep := range ts.stack.CleanupEndpoints() {
				ep.Abort()
			}
			ts.stack.Wait()
		}
	})
	return nil
}

var _ stack.LinkEndpoint = (*linkEndpoint)(nil)

type linkEndpoint tunnelStack

func (ep *linkEndpoint) MTU() uint32 {
	return ep.mtu
}

func (ep *linkEndpoint) SetMTU(uint32) {}

func (ep *linkEndpoint) MaxHeaderLength() uint16 {
	return 0
}

func (ep *linkEndpoint) LinkAddress() tcpip.LinkAddress {
	return ""
}

func (ep *linkEndpoint) SetLinkAddress(tcpip.LinkAddress) {}

func (ep *linkEndpoint) Capabilities() stack.LinkEndpointCapabilities {
	// Do NOT set CapabilityTXChecksumOffload: gVisor must compute TX checksums.
	return stack.CapabilityRXChecksumOffload
}

func (ep *linkEndpoint) Attach(dispatcher stack.NetworkDispatcher) {
	if dispatcher == nil {
		ep.dispatcher.Store(nil)
		return
	}
	d := dispatcher
	ep.dispatcher.Store(&d)
}

func (ep *linkEndpoint) IsAttached() bool {
	return ep.dispatcher.Load() != nil
}

func (ep *linkEndpoint) Wait() {}

func (ep *linkEndpoint) ARPHardwareType() header.ARPHardwareType {
	return header.ARPHardwareNone
}

func (ep *linkEndpoint) AddHeader(*stack.PacketBuffer) {}

func (ep *linkEndpoint) ParseHeader(*stack.PacketBuffer) bool {
	return true
}

func (ep *linkEndpoint) WritePackets(list stack.PacketBufferList) (int, tcpip.Error) {
	for _, pb := range list.AsSlice() {
		select {
		case <-ep.done:
			return 0, &tcpip.ErrClosedForSend{}
		default:
		}
		totalLen := pb.Size()
		if totalLen == 0 || totalLen > maxPacketLen {
			continue
		}
		pkt := make([]byte, totalLen)
		off := 0
		for _, slice := range pb.AsSlices() {
			off += copy(pkt[off:], slice)
		}
		if ep.onDownlink != nil {
			ep.onDownlink(pkt[:off])
		}
	}
	return list.Len(), nil
}

func (ep *linkEndpoint) Close() {}

func (ep *linkEndpoint) SetOnCloseAction(func()) {}
