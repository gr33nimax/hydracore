package csqtt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"time"
)

const (
	wrapKeyLen       = 32
	wrapSalt         = "CSQTT-WRAP-v1"
	wrapInfo         = "rtp-obfs/chacha20poly1305"
	rtpHeaderSize    = 24
	srtpTagLen       = 10
	srtpOverhead     = rtpHeaderSize + srtpTagLen
	outerOverhead    = rtpHeaderSize + srtpTagLen + 4 + 8 + 20 // 66 bytes (ChannelData + UDP + IPv4)
	maxWireLimit     = 1350
	replayWindowBits = 16384
	replayWordBits   = 64
	replayWords      = replayWindowBits / replayWordBits

	payloadTypeAudio = 111
	payloadTypeVideo = 96
	payloadTypeAlt   = 6
)

var (
	errInvalidPassword = errors.New("csqtt: invalid password length")
	errInvalidRTP      = errors.New("csqtt: invalid RTP packet")
	errAuthFailed      = errors.New("csqtt: SRTP authentication failed")
	errInvalidPadding  = errors.New("csqtt: invalid RTP padding")
	errOutputTooSmall  = errors.New("csqtt: output buffer too small")
	errEmptyPayload    = errors.New("csqtt: empty payload")
)

func deriveWrapKey(password string) ([wrapKeyLen]byte, error) {
	var out [wrapKeyLen]byte
	if len(password) == 0 || len(password) > 128 {
		return out, errInvalidPassword
	}
	key, err := hkdf.Key(sha256.New, []byte(password), []byte(wrapSalt), wrapInfo, wrapKeyLen)
	if err != nil {
		return out, fmt.Errorf("csqtt: hkdf wrap key: %w", err)
	}
	copy(out[:], key)
	return out, nil
}

func pHashSHA256(secret, seed, out []byte) {
	mac := hmac.New(sha256.New, secret)
	mac.Write(seed)
	a := mac.Sum(nil)

	offset := 0
	for offset < len(out) {
		m := hmac.New(sha256.New, secret)
		m.Write(a)
		m.Write(seed)
		block := m.Sum(nil)
		n := copy(out[offset:], block)
		offset += n
		if offset < len(out) {
			na := hmac.New(sha256.New, secret)
			na.Write(a)
			a = na.Sum(nil)
		}
	}
}

func tls12PRF(secret, label, seed, out []byte) {
	labelSeed := make([]byte, len(label)+len(seed))
	copy(labelSeed, label)
	copy(labelSeed[len(label):], seed)
	pHashSHA256(secret, labelSeed, out)
}

func deriveCipherKey(masterKey [16]byte, masterSalt [14]byte) [32]byte {
	var out [32]byte
	copy(out[:16], masterKey[:])
	tls12PRF(masterSalt[:], []byte("SRTP auth key"), masterKey[:], out[16:32])
	return out
}

func deriveMasterSecret(premaster [32]byte, clientRandom, serverRandom [32]byte) [48]byte {
	var seed [64]byte
	copy(seed[:32], clientRandom[:])
	copy(seed[32:], serverRandom[:])
	var master [48]byte
	tls12PRF(premaster[:], []byte("master secret"), seed[:], master[:])
	return master
}

type dtlsSRTPKeys struct {
	clientWriteKey  [16]byte
	serverWriteKey  [16]byte
	clientWriteSalt [14]byte
	serverWriteSalt [14]byte
	clientCipherKey [32]byte
	serverCipherKey [32]byte
}

func deriveDTLSSRTPKeys(masterSecret [48]byte, clientRandom, serverRandom [32]byte) dtlsSRTPKeys {
	var seed [64]byte
	copy(seed[:32], clientRandom[:])
	copy(seed[32:], serverRandom[:])

	var keyBlock [60]byte
	tls12PRF(masterSecret[:], []byte("EXTRACTOR-dtls_srtp"), seed[:], keyBlock[:])

	var k dtlsSRTPKeys
	copy(k.clientWriteKey[:], keyBlock[0:16])
	copy(k.serverWriteKey[:], keyBlock[16:32])
	copy(k.clientWriteSalt[:], keyBlock[32:46])
	copy(k.serverWriteSalt[:], keyBlock[46:60])
	k.clientCipherKey = deriveCipherKey(k.clientWriteKey, k.clientWriteSalt)
	k.serverCipherKey = deriveCipherKey(k.serverWriteKey, k.serverWriteSalt)
	return k
}

func deriveDeterministicDTLSSRTPKeys(wrapKey [32]byte) dtlsSRTPKeys {
	var premaster [32]byte
	tls12PRF(wrapKey[:], []byte("csqtt-dtls-srtp-pms"), []byte("csqtt-premaster"), premaster[:])
	var clientRandom [32]byte
	tls12PRF(wrapKey[:], []byte("csqtt-dtls-random"), []byte("client-random"), clientRandom[:])
	var serverRandom [32]byte
	tls12PRF(wrapKey[:], []byte("csqtt-dtls-random"), []byte("server-random"), serverRandom[:])
	master := deriveMasterSecret(premaster, clientRandom, serverRandom)
	return deriveDTLSSRTPKeys(master, clientRandom, serverRandom)
}

type srtpCipher struct {
	block   cipher.Block
	hmacKey [16]byte
}

func newSRTPCipher(key [32]byte) (*srtpCipher, error) {
	block, err := aes.NewCipher(key[:16])
	if err != nil {
		return nil, err
	}
	c := &srtpCipher{block: block}
	copy(c.hmacKey[:], key[16:32])
	return c, nil
}

func buildSRTPIV(ssrc uint32, seq uint16, timestamp uint32) [16]byte {
	var iv [16]byte
	binary.BigEndian.PutUint32(iv[0:4], ssrc)
	binary.BigEndian.PutUint16(iv[4:6], seq)
	binary.BigEndian.PutUint32(iv[8:12], timestamp)
	return iv
}

func rtpHeaderLen(wire []byte) (int, error) {
	if len(wire) < 13 || wire[0]>>6 != 2 {
		return 0, errInvalidRTP
	}
	headerLen := 12
	if wire[0]&0x10 != 0 {
		if len(wire) < 16 {
			return 0, errInvalidRTP
		}
		words := int(binary.BigEndian.Uint16(wire[14:16]))
		headerLen += 4 + words*4
	}
	if len(wire) < headerLen {
		return 0, errInvalidRTP
	}
	return headerLen, nil
}

func rtpClockRate(pt uint8) uint32 {
	if pt == payloadTypeVideo {
		return 90000
	}
	return 48000
}

func durationTicks(elapsed time.Duration, clockRate uint32) uint32 {
	if elapsed <= 0 {
		return 0
	}
	rate := uint64(clockRate)
	secs := uint64(elapsed / time.Second)
	nanos := uint64(elapsed % time.Second)
	return uint32(secs*rate + (nanos*rate)/1_000_000_000)
}

func (c *srtpCipher) unwrapInPlace(wire []byte) (plain []byte, seq uint16, payloadType uint8, err error) {
	headerLen, err := rtpHeaderLen(wire)
	if err != nil {
		return nil, 0, 0, err
	}
	pt := wire[1] & 0x7f
	if pt != payloadTypeAudio && pt != payloadTypeVideo && pt != payloadTypeAlt {
		return nil, 0, 0, errInvalidRTP
	}
	if len(wire) < headerLen+srtpTagLen {
		return nil, 0, 0, errInvalidRTP
	}
	seq = binary.BigEndian.Uint16(wire[2:4])
	timestamp := binary.BigEndian.Uint32(wire[4:8])
	ssrc := binary.BigEndian.Uint32(wire[8:12])
	msgLen := len(wire) - srtpTagLen

	// Verify HMAC-SHA1-80 BEFORE decrypting so failed probes never mutate wire.
	mac := hmac.New(sha1.New, c.hmacKey[:])
	mac.Write(wire[:msgLen])
	var sum [sha1.Size]byte
	mac.Sum(sum[:0])
	if subtle.ConstantTimeCompare(sum[:srtpTagLen], wire[msgLen:]) != 1 {
		return nil, 0, 0, errAuthFailed
	}

	iv := buildSRTPIV(ssrc, seq, timestamp)
	stream := cipher.NewCTR(c.block, iv[:])
	stream.XORKeyStream(wire[headerLen:msgLen], wire[headerLen:msgLen])

	end := msgLen
	if wire[0]&0x20 != 0 {
		pad := int(wire[msgLen-1])
		if pad == 0 || pad > msgLen-headerLen {
			return nil, 0, 0, errInvalidPadding
		}
		end = msgLen - pad
	}
	if end < headerLen {
		return nil, 0, 0, errInvalidPadding
	}
	// Strip trailing bytes after embedded DTLS records (mirrors rust-server/protocol.rs:3635-3651).
	if end-headerLen >= 13 && wire[headerLen] >= 20 && wire[headerLen] <= 23 {
		offset := headerLen
		for offset+13 <= end {
			if wire[offset] < 20 || wire[offset] > 23 || wire[offset+1] != 0xfe {
				break
			}
			recLen := 13 + int(binary.BigEndian.Uint16(wire[offset+11:offset+13]))
			if offset+recLen > end {
				break
			}
			offset += recLen
		}
		if offset > headerLen {
			end = offset
		}
	}
	return wire[headerLen:end], seq, pt, nil
}

type outState struct {
	ssrc               uint32
	initialSeq         uint16
	initialTS          uint32
	initialAbsSendTime uint32
	started            time.Time
	count              uint64
	transportSeq       uint16
	rng                *mrand.Rand
}

func newOutState() *outState {
	var seed [32]byte
	_, _ = rand.Read(seed[:])
	var hdr [12]byte
	_, _ = rand.Read(hdr[:])
	wallMS := uint64(time.Now().UnixMilli())
	return &outState{
		ssrc:               binary.BigEndian.Uint32(hdr[0:4]),
		initialSeq:         binary.BigEndian.Uint16(hdr[4:6]),
		initialTS:          binary.BigEndian.Uint32(hdr[6:10]),
		initialAbsSendTime: uint32((wallMS*262144)/1000) & 0x00ffffff,
		started:            time.Now(),
		transportSeq:       binary.BigEndian.Uint16(hdr[10:12]),
		rng:                mrand.New(mrand.NewChaCha8(seed)),
	}
}

func (s *outState) clocksForType(now time.Time, pt uint8) (ts uint32, absSendTime uint32) {
	elapsed := now.Sub(s.started)
	if elapsed < 0 {
		elapsed = 0
	}
	if pt == payloadTypeAudio {
		frameIdx := uint32(elapsed / (20 * time.Millisecond))
		ts = s.initialTS + frameIdx*960
	} else {
		ts = s.initialTS + durationTicks(elapsed, rtpClockRate(pt))
	}
	absSendTime = (s.initialAbsSendTime + durationTicks(elapsed, 262144)) & 0x00ffffff
	return ts, absSendTime
}

func (c *srtpCipher) wrapInto(dst, plain []byte, out *outState, now time.Time) (int, error) {
	if len(plain) == 0 {
		return 0, errEmptyPayload
	}
	count := out.count
	out.count++
	seq := out.initialSeq + uint16(count)

	wireMin := len(plain) + srtpOverhead
	projected := len(plain) + outerOverhead
	var (
		pt      uint8
		padding int
		marker  bool
	)
	switch {
	case wireMin < 100:
		target := out.rng.IntN(51) + 100 // [100..150]
		padding = target - wireMin
		if padding < 1 {
			padding = 1
		}
		pt = payloadTypeAudio
	case len(plain) <= 350:
		padding = out.rng.IntN(2) + 1 // [1..2]
		pt = payloadTypeAudio
	case projected <= 1050:
		headroom := 1050 - projected
		if headroom > 1 {
			limit := min(headroom, 4)
			padding = out.rng.IntN(limit) + 1
		} else {
			padding = 1
		}
		pt = payloadTypeVideo
		marker = true
	default:
		headroom := max(0, maxWireLimit-projected)
		if headroom > 1 {
			limit := min(headroom, 4)
			padding = out.rng.IntN(limit) + 1
		} else {
			padding = 1
		}
		pt = payloadTypeVideo
		marker = out.rng.IntN(4) == 0
	}

	cipherLen := len(plain) + padding
	total := rtpHeaderSize + cipherLen + srtpTagLen
	if total > len(dst) || padding > 255 {
		return 0, errOutputTooSmall
	}

	ts, absSendTime := out.clocksForType(now, pt)
	transportSeq := out.transportSeq
	out.transportSeq++

	dst[0] = 0xb0 // V=2, P=1, X=1, CC=0
	dst[1] = pt & 0x7f
	if marker {
		dst[1] |= 0x80
	}
	binary.BigEndian.PutUint16(dst[2:4], seq)
	binary.BigEndian.PutUint32(dst[4:8], ts)
	binary.BigEndian.PutUint32(dst[8:12], out.ssrc)
	dst[12] = 0xbe
	dst[13] = 0xde
	binary.BigEndian.PutUint16(dst[14:16], 2)
	dst[16] = 0x32
	dst[17] = byte(absSendTime >> 16)
	dst[18] = byte(absSendTime >> 8)
	dst[19] = byte(absSendTime)
	dst[20] = 0x51
	binary.BigEndian.PutUint16(dst[21:23], transportSeq)
	dst[23] = 0

	copy(dst[rtpHeaderSize:], plain)
	if padding > 1 {
		fillRandom(out.rng, dst[rtpHeaderSize+len(plain):rtpHeaderSize+cipherLen-1])
	}
	dst[rtpHeaderSize+cipherLen-1] = byte(padding)

	iv := buildSRTPIV(out.ssrc, seq, ts)
	stream := cipher.NewCTR(c.block, iv[:])
	stream.XORKeyStream(dst[rtpHeaderSize:rtpHeaderSize+cipherLen], dst[rtpHeaderSize:rtpHeaderSize+cipherLen])

	mac := hmac.New(sha1.New, c.hmacKey[:])
	mac.Write(dst[:rtpHeaderSize+cipherLen])
	var sum [sha1.Size]byte
	mac.Sum(sum[:0])
	copy(dst[rtpHeaderSize+cipherLen:total], sum[:srtpTagLen])
	return total, nil
}

func fillRandom(rng *mrand.Rand, dst []byte) {
	for len(dst) >= 8 {
		binary.LittleEndian.PutUint64(dst[:8], rng.Uint64())
		dst = dst[8:]
	}
	if len(dst) > 0 {
		v := rng.Uint64()
		for i := range dst {
			dst[i] = byte(v >> (8 * i))
		}
	}
}

type replayWindow struct {
	initialized bool
	highest     uint16
	bitmap      [replayWords]uint64
}

func (r *replayWindow) accept(seq uint16) bool {
	if !r.initialized {
		r.initialized = true
		r.highest = seq
		r.setBit(seq)
		return true
	}
	forward := seq - r.highest
	if forward != 0 && forward < 32768 {
		if int(forward) >= replayWindowBits {
			clear(r.bitmap[:])
		} else {
			r.clearAdvanced(r.highest+1, int(forward))
		}
		r.highest = seq
		r.setBit(seq)
		return true
	}
	behind := r.highest - seq
	if int(behind) >= replayWindowBits || r.testBit(seq) {
		return false
	}
	r.setBit(seq)
	return true
}

func (r *replayWindow) setBit(seq uint16) {
	idx := int(seq) % replayWindowBits
	r.bitmap[idx/replayWordBits] |= uint64(1) << (idx % replayWordBits)
}

func (r *replayWindow) testBit(seq uint16) bool {
	idx := int(seq) % replayWindowBits
	return r.bitmap[idx/replayWordBits]&(uint64(1)<<(idx%replayWordBits)) != 0
}

func (r *replayWindow) clearAdvanced(first uint16, count int) {
	bit := int(first) % replayWindowBits
	remaining := count
	for remaining > 0 {
		offset := bit % replayWordBits
		width := min(remaining, replayWordBits-offset)
		var mask uint64
		if width == replayWordBits {
			mask = ^uint64(0)
		} else {
			mask = ((uint64(1) << width) - 1) << offset
		}
		r.bitmap[bit/replayWordBits] &^= mask
		bit = (bit + width) % replayWindowBits
		remaining -= width
	}
}
