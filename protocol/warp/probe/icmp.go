package probe

import (
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"slices"
	"time"

	"github.com/sagernet/sing-box/transport/masque"
)

const (
	ipv4HeaderSize = 20
	ipv6HeaderSize = 40
	icmpHeaderSize = 8
)

func internetChecksum(data []byte) uint16 {
	var sum uint32
	for len(data) >= 2 {
		sum += uint32(binary.BigEndian.Uint16(data[:2]))
		data = data[2:]
	}
	if len(data) == 1 {
		sum += uint32(data[0]) << 8
	}
	for (sum >> 16) != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}

func icmpv6Checksum(src, dst [16]byte, icmpPayload []byte) uint16 {
	pseudo := make([]byte, 40+len(icmpPayload))
	copy(pseudo[0:16], src[:])
	copy(pseudo[16:32], dst[:])
	binary.BigEndian.PutUint32(pseudo[32:36], uint32(len(icmpPayload)))
	pseudo[39] = 58 // IPv6 Next Header = ICMPv6
	copy(pseudo[40:], icmpPayload)
	return internetChecksum(pseudo)
}

func buildICMPEchoRequest(src, dst netip.Addr, id, seq uint16, payload []byte) ([]byte, error) {
	src = src.Unmap()
	dst = dst.Unmap()
	if !src.IsValid() || !dst.IsValid() {
		return nil, errors.New("invalid IP address")
	}
	if src.Is4() != dst.Is4() {
		return nil, errors.New("source and destination IP family mismatch")
	}
	if src.Is4() {
		srcBytes := src.As4()
		dstBytes := dst.As4()
		totalLen := ipv4HeaderSize + icmpHeaderSize + len(payload)
		pkt := make([]byte, totalLen)
		// IPv4 header
		pkt[0] = 0x45 // version 4, IHL 5
		binary.BigEndian.PutUint16(pkt[2:4], uint16(totalLen))
		pkt[8] = 64 // TTL
		pkt[9] = 1  // ICMP
		copy(pkt[12:16], srcBytes[:])
		copy(pkt[16:20], dstBytes[:])
		binary.BigEndian.PutUint16(pkt[10:12], internetChecksum(pkt[:ipv4HeaderSize]))
		// ICMP Echo Request
		icmp := pkt[ipv4HeaderSize:]
		icmp[0] = 8 // Echo Request
		icmp[1] = 0
		binary.BigEndian.PutUint16(icmp[4:6], id)
		binary.BigEndian.PutUint16(icmp[6:8], seq)
		copy(icmp[8:], payload)
		binary.BigEndian.PutUint16(icmp[2:4], internetChecksum(icmp))
		return pkt, nil
	}
	srcBytes := src.As16()
	dstBytes := dst.As16()
	icmpLen := icmpHeaderSize + len(payload)
	pkt := make([]byte, ipv6HeaderSize+icmpLen)
	// IPv6 header
	pkt[0] = 0x60 // version 6
	binary.BigEndian.PutUint16(pkt[4:6], uint16(icmpLen))
	pkt[6] = 58 // ICMPv6
	pkt[7] = 64 // Hop Limit
	copy(pkt[8:24], srcBytes[:])
	copy(pkt[24:40], dstBytes[:])
	// ICMPv6 Echo Request
	icmp := pkt[ipv6HeaderSize:]
	icmp[0] = 128 // Echo Request
	icmp[1] = 0
	binary.BigEndian.PutUint16(icmp[4:6], id)
	binary.BigEndian.PutUint16(icmp[6:8], seq)
	copy(icmp[8:], payload)
	binary.BigEndian.PutUint16(icmp[2:4], icmpv6Checksum(srcBytes, dstBytes, icmp))
	return pkt, nil
}

func matchICMPEchoReply(packet []byte, expectedSrc, expectedDst netip.Addr, id, seq uint16) bool {
	if len(packet) < ipv4HeaderSize+icmpHeaderSize {
		return false
	}
	expectedSrc = expectedSrc.Unmap()
	expectedDst = expectedDst.Unmap()
	version := packet[0] >> 4
	switch version {
	case 4:
		if !expectedSrc.Is4() || !expectedDst.Is4() {
			return false
		}
		ihl := int(packet[0]&0x0f) * 4
		if ihl < ipv4HeaderSize || len(packet) < ihl+icmpHeaderSize {
			return false
		}
		if packet[9] != 1 {
			return false
		}
		src, ok1 := netip.AddrFromSlice(packet[12:16])
		dst, ok2 := netip.AddrFromSlice(packet[16:20])
		if !ok1 || !ok2 || src != expectedSrc || dst != expectedDst {
			return false
		}
		icmp := packet[ihl:]
		if icmp[0] != 0 || icmp[1] != 0 {
			return false
		}
		return binary.BigEndian.Uint16(icmp[4:6]) == id && binary.BigEndian.Uint16(icmp[6:8]) == seq
	case 6:
		if !expectedSrc.Is6() || !expectedDst.Is6() {
			return false
		}
		if len(packet) < ipv6HeaderSize+icmpHeaderSize {
			return false
		}
		if packet[6] != 58 {
			return false
		}
		src, ok1 := netip.AddrFromSlice(packet[8:24])
		dst, ok2 := netip.AddrFromSlice(packet[24:40])
		if !ok1 || !ok2 || src != expectedSrc || dst != expectedDst {
			return false
		}
		icmp := packet[ipv6HeaderSize:]
		if icmp[0] != 129 || icmp[1] != 0 {
			return false
		}
		return binary.BigEndian.Uint16(icmp[4:6]) == id && binary.BigEndian.Uint16(icmp[6:8]) == seq
	default:
		return false
	}
}

func pingMASQUETunnel(ctx context.Context, ipConn masque.IpConn, localIP, targetIP netip.Addr, count int, perPingTimeout time.Duration) (medianRTT time.Duration, lossPercent int, ok bool) {
	if count <= 0 {
		count = 1
	}
	if perPingTimeout <= 0 {
		perPingTimeout = 2 * time.Second
	}

	pktCh := make(chan []byte, 16)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			pkt, err := ipConn.ReadPacket()
			if err != nil {
				return
			}
			cp := append([]byte(nil), pkt...)
			select {
			case pktCh <- cp:
			default:
			}
		}
	}()
	defer func() {
		_ = ipConn.Close()
		<-readDone
	}()

	const echoID uint16 = 0x4859 // "HY"
	payload := []byte("hydracore-warp-probe")
	rtts := make([]time.Duration, 0, count)

	for seq := 1; seq <= count; seq++ {
		if ctx.Err() != nil {
			break
		}
		reqPkt, err := buildICMPEchoRequest(localIP, targetIP, echoID, uint16(seq), payload)
		if err != nil {
			return 0, 100, false
		}
		sentAt := time.Now()
		if _, err := ipConn.WritePacket(reqPkt); err != nil {
			continue
		}
		timer := time.NewTimer(perPingTimeout)
		matched := false
		for !matched {
			select {
			case pkt := <-pktCh:
				if matchICMPEchoReply(pkt, targetIP, localIP, echoID, uint16(seq)) {
					rtts = append(rtts, time.Since(sentAt))
					matched = true
				}
			case <-timer.C:
				matched = true // stop waiting for this seq
			case <-ctx.Done():
				timer.Stop()
				goto done
			}
		}
		timer.Stop()
	}

done:
	if len(rtts) == 0 {
		return 0, 100, false
	}
	slices.Sort(rtts)
	median := rtts[len(rtts)/2]
	loss := ((count - len(rtts)) * 100) / count
	return median, loss, true
}
