package csqtt

import (
	"encoding/binary"
	"sync"
	"time"
)

const (
	csqttFragMagic      uint8 = 0xCF
	maxFragPayload            = 1272
	fragHeaderLen             = 8
	maxPacketLen              = 2048
	maxFrags                  = 32
	reassemblerShards         = 16
	reassemblerSlots          = 512
	reassemblerMask           = reassemblerSlots - 1
	reassemblerProbeMax       = 8
	reassemblerTimeout        = 300 * time.Millisecond
)

type fragHeader struct {
	fragIdx    uint8
	totalFrags uint8
	packetID   uint16
	totalLen   uint16
}

func (h fragHeader) encode(out []byte) bool {
	if len(out) < fragHeaderLen {
		return false
	}
	out[0] = csqttFragMagic
	out[1] = h.fragIdx
	out[2] = h.totalFrags
	out[3] = 0
	binary.BigEndian.PutUint16(out[4:6], h.packetID)
	binary.BigEndian.PutUint16(out[6:8], h.totalLen)
	return true
}

func decodeFragHeader(src []byte) (fragHeader, bool) {
	if len(src) < fragHeaderLen || src[0] != csqttFragMagic {
		return fragHeader{}, false
	}
	fragIdx := src[1]
	totalFrags := src[2]
	if totalFrags == 0 || totalFrags > maxFrags || fragIdx >= totalFrags {
		return fragHeader{}, false
	}
	packetID := binary.BigEndian.Uint16(src[4:6])
	totalLen := binary.BigEndian.Uint16(src[6:8])
	tl := int(totalLen)
	maxLen := int(totalFrags) * maxFragPayload
	minLen := maxLen - maxFragPayload
	if tl == 0 || tl > maxPacketLen || tl <= minLen || tl > maxLen {
		return fragHeader{}, false
	}
	return fragHeader{
		fragIdx:    fragIdx,
		totalFrags: totalFrags,
		packetID:   packetID,
		totalLen:   totalLen,
	}, true
}

func fragmentPacket(packetID uint16, packet []byte, emit func(frag []byte)) {
	totalLen := len(packet)
	if totalLen == 0 || totalLen > maxPacketLen {
		return
	}
	totalFrags := (totalLen + maxFragPayload - 1) / maxFragPayload
	if totalFrags == 0 || totalFrags > maxFrags {
		return
	}
	var scratch [fragHeaderLen + maxFragPayload]byte
	for idx := range totalFrags {
		offset := idx * maxFragPayload
		chunkLen := min(totalLen-offset, maxFragPayload)
		hdr := fragHeader{
			fragIdx:    uint8(idx),
			totalFrags: uint8(totalFrags),
			packetID:   packetID,
			totalLen:   uint16(totalLen),
		}
		hdr.encode(scratch[:fragHeaderLen])
		copy(scratch[fragHeaderLen:fragHeaderLen+chunkLen], packet[offset:offset+chunkLen])
		emit(scratch[:fragHeaderLen+chunkLen])
	}
}

type reassemblerSlot struct {
	peer          uint64
	packetID      uint16
	totalLen      int
	totalFrags    uint8
	fragsReceived uint8
	receivedMask  uint32
	updatedAt     time.Time
	active        bool
	buffer        [maxPacketLen]byte
}

type reassembler struct {
	slots [reassemblerSlots]*reassemblerSlot
}

func (r *reassembler) processFragment(peer uint64, payload []byte, now time.Time, onComplete func(assembled []byte)) bool {
	hdr, ok := decodeFragHeader(payload)
	if !ok {
		return false
	}
	chunk := payload[fragHeaderLen:]
	totalLen := int(hdr.totalLen)
	offset := int(hdr.fragIdx) * maxFragPayload
	expectedLen := maxFragPayload
	if hdr.fragIdx+1 == hdr.totalFrags {
		expectedLen = totalLen - offset
	}
	if len(chunk) != expectedLen || offset+len(chunk) > totalLen {
		return false
	}

	baseIdx := int((uint64(hdr.packetID) ^ peer) & reassemblerMask)
	slotIdx := -1
	oldestIdx := baseIdx
	var oldestTime time.Time

	for probe := range reassemblerProbeMax {
		idx := (baseIdx + probe) & reassemblerMask
		s := r.slots[idx]
		if s == nil || !s.active {
			if slotIdx < 0 {
				slotIdx = idx
			}
			continue
		}
		if s.peer == peer && s.packetID == hdr.packetID {
			if now.Sub(s.updatedAt) <= reassemblerTimeout {
				slotIdx = idx
				break
			}
			s.active = false
			if slotIdx < 0 {
				slotIdx = idx
			}
			continue
		}
		if now.Sub(s.updatedAt) > reassemblerTimeout {
			s.active = false
			if slotIdx < 0 {
				slotIdx = idx
			}
			continue
		}
		if oldestTime.IsZero() || s.updatedAt.Before(oldestTime) {
			oldestTime = s.updatedAt
			oldestIdx = idx
		}
	}
	if slotIdx < 0 {
		slotIdx = oldestIdx
	}

	s := r.slots[slotIdx]
	if s == nil {
		s = &reassemblerSlot{}
		r.slots[slotIdx] = s
	}
	if !s.active || s.peer != peer || s.packetID != hdr.packetID || s.totalLen != totalLen || s.totalFrags != hdr.totalFrags {
		s.peer = peer
		s.packetID = hdr.packetID
		s.totalLen = totalLen
		s.totalFrags = hdr.totalFrags
		s.fragsReceived = 0
		s.receivedMask = 0
		s.updatedAt = now
		s.active = true
	} else {
		s.updatedAt = now
	}

	bit := uint32(1) << hdr.fragIdx
	if s.receivedMask&bit == 0 {
		s.receivedMask |= bit
		s.fragsReceived++
		copy(s.buffer[offset:offset+len(chunk)], chunk)
	}
	if s.fragsReceived == s.totalFrags {
		onComplete(s.buffer[:totalLen])
		s.active = false
		return true
	}
	return false
}

type shardedReassembler struct {
	shards [reassemblerShards]struct {
		mu sync.Mutex
		r  reassembler
	}
}

func newShardedReassembler() *shardedReassembler {
	return &shardedReassembler{}
}

func (sr *shardedReassembler) processFragment(peer uint64, payload []byte, now time.Time, onComplete func(assembled []byte)) bool {
	hdr, ok := decodeFragHeader(payload)
	if !ok {
		return false
	}
	idx := (uint64(hdr.packetID) ^ peer) % reassemblerShards
	shard := &sr.shards[idx]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	return shard.r.processFragment(peer, payload, now, onComplete)
}
