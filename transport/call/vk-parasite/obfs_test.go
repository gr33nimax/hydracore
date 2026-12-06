package vkparasite

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"
)

func TestRTPCodecAudioVideoSplitAndPadding(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	for i := range key {
		key[i] = byte(i + 1)
	}
	codec, err := newRTPCodec(key)
	require.NoError(t, err)
	receiver, err := newRTPCodec(key)
	require.NoError(t, err)

	// 1. Small packet (< 100B wire) -> audio PT 111, padded into [100, 150].
	smallPayload := []byte("tiny")
	wireLengths := make(map[int]struct{})
	for i := 0; i < 2000; i++ {
		wire, raw, err := codec.wrap(smallPayload)
		require.NoError(t, err)
		require.Equal(t, byte(0x80|0x20|0x10), wire[0])
		require.Equal(t, byte(obfsAudioPT), wire[1])
		require.Equal(t, codec.ssrc, binary.BigEndian.Uint32(wire[8:12]))
		require.GreaterOrEqual(t, len(wire), obfsMinAudioWire)
		require.LessOrEqual(t, len(wire), obfsMaxAudioWire)

		baseWire := rtpTotalHeaderLength + len(smallPayload) + chacha20poly1305.Overhead
		require.Equal(t, len(wire)-baseWire, int(wire[len(wire)-1]))
		wireLengths[len(wire)] = struct{}{}

		plain, err := receiver.unwrap(nil, wire)
		require.NoError(t, err)
		require.Equal(t, smallPayload, plain)
		codec.putBuffer(raw)
	}
	require.Greater(t, len(wireLengths), 20, "small audio packets should pad across [100, 150]")

	// 2. Medium packet (100..300B wire) -> audio PT 111, zero padding.
	medPayload := make([]byte, obfsAudioMaxWire-rtpTotalHeaderLength-chacha20poly1305.Overhead)
	_, err = rand.Read(medPayload)
	require.NoError(t, err)
	wire, raw, err := codec.wrap(medPayload)
	require.NoError(t, err)
	require.Equal(t, byte(0x80|0x10), wire[0], "medium audio packet must not set P bit")
	require.Equal(t, byte(obfsAudioPT), wire[1])
	require.Equal(t, codec.ssrc, binary.BigEndian.Uint32(wire[8:12]))
	require.Equal(t, obfsAudioMaxWire, len(wire))
	plain, err := receiver.unwrap(nil, wire)
	require.NoError(t, err)
	require.Equal(t, medPayload, plain)
	codec.putBuffer(raw)

	// 3. Large packet (> 300B wire) -> video PT 96 on partner SSRC, zero padding, ~1/8 marker bit.
	videoPayload := make([]byte, len(medPayload)+1)
	_, err = rand.Read(videoPayload)
	require.NoError(t, err)
	expectedPartnerSSRC := obfsPartnerSSRC(key, codec.ssrc)
	require.NotEqual(t, codec.ssrc, expectedPartnerSSRC)

	var markersSeen int
	for i := 0; i < 256; i++ {
		vwire, vraw, err := codec.wrap(videoPayload)
		require.NoError(t, err)
		require.Equal(t, byte(0x80|0x10), vwire[0], "video packet must not set P bit")
		require.Equal(t, byte(obfsVideoPT), vwire[1]&0x7f)
		if vwire[1]&0x80 != 0 {
			markersSeen++
		}
		require.Equal(t, expectedPartnerSSRC, binary.BigEndian.Uint32(vwire[8:12]))
		require.Equal(t, rtpTotalHeaderLength+len(videoPayload)+chacha20poly1305.Overhead, len(vwire))

		vplain, err := receiver.unwrap(nil, vwire)
		require.NoError(t, err)
		require.Equal(t, videoPayload, vplain)
		codec.putBuffer(vraw)
	}
	require.Greater(t, markersSeen, 0, "video packets should occasionally set RTP marker bit")
	require.Less(t, markersSeen, 256, "video packets should not set marker bit on every packet")
}

func TestRTPCodecOpusAndVideoTimestamps(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	for i := range key {
		key[i] = byte(i + 3)
	}
	codec, err := newRTPCodec(key)
	require.NoError(t, err)

	base := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	codec.startedAt = base
	now := base
	codec.nowFn = func() time.Time { return now }

	audioPayload := []byte("audio-frame")
	videoPayload := make([]byte, 400)

	wrapAudioTS := func(offset time.Duration) uint32 {
		now = base.Add(offset)
		w, raw, wrapErr := codec.wrap(audioPayload)
		require.NoError(t, wrapErr)
		ts := binary.BigEndian.Uint32(w[4:8])
		codec.putBuffer(raw)
		return ts
	}
	wrapVideoTS := func(offset time.Duration) uint32 {
		now = base.Add(offset)
		w, raw, wrapErr := codec.wrap(videoPayload)
		require.NoError(t, wrapErr)
		ts := binary.BigEndian.Uint32(w[4:8])
		codec.putBuffer(raw)
		return ts
	}

	require.Equal(t, codec.initialTS, wrapAudioTS(0))
	require.Equal(t, codec.initialTS, wrapAudioTS(10*time.Millisecond))
	require.Equal(t, codec.initialTS+obfsOpusFrameTicks, wrapAudioTS(20*time.Millisecond))
	require.Equal(t, codec.initialTS+obfsOpusFrameTicks, wrapAudioTS(39*time.Millisecond))
	require.Equal(t, codec.initialTS+2*obfsOpusFrameTicks, wrapAudioTS(40*time.Millisecond))

	require.Equal(t, codec.initialVideoTS, wrapVideoTS(0))
	require.Equal(t, codec.initialVideoTS+900, wrapVideoTS(10*time.Millisecond))
	require.Equal(t, codec.initialVideoTS+1800, wrapVideoTS(20*time.Millisecond))
}

func TestRTPCodecRekeyLimitAndConnAutoRekey(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	for i := range key {
		key[i] = byte(i + 5)
	}
	codec, err := newRTPCodec(key)
	require.NoError(t, err)

	base := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	codec.startedAt = base
	// 1<<31 ticks at 90kHz is ~23860.9s (~6.63h). Advance 7h.
	now := base.Add(7 * time.Hour)
	codec.nowFn = func() time.Time { return now }

	_, _, err = codec.wrap(make([]byte, 400))
	require.ErrorIs(t, err, errObfsRekey)

	// 1<<31 ticks at 48kHz is ~44739s (~12.43h). Advance 13h.
	now = base.Add(13 * time.Hour)
	_, _, err = codec.wrap([]byte("small"))
	require.ErrorIs(t, err, errObfsRekey)

	// Verify obfsPacketConn and serverObfsConn automatically rotate codec on errObfsRekey.
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	// Use in-memory UDP-like PacketConn pair via net.ListenPacket on loopback.
	srvRaw, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer srvRaw.Close()
	cliRaw, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer cliRaw.Close()

	srvConn, err := newServerObfsConn(srvRaw, key)
	require.NoError(t, err)
	cliCodec, err := newRTPCodec(key)
	require.NoError(t, err)
	cliCodec.startedAt = time.Now().Add(-7 * time.Hour) // expired timestamp triggers rekey
	oldSSRC := cliCodec.ssrc
	cliConn := newObfsPacketConn(cliRaw, srvRaw.LocalAddr(), cliCodec)

	payload := make([]byte, 400)
	_, err = rand.Read(payload)
	require.NoError(t, err)

	n, err := cliConn.WriteTo(payload, srvRaw.LocalAddr())
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	require.NotEqual(t, oldSSRC, cliConn.codec.ssrc, "obfsPacketConn must rotate codec on errObfsRekey")

	buf := make([]byte, 2048)
	require.NoError(t, srvConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	rn, raddr, err := srvConn.ReadFrom(buf)
	require.NoError(t, err)
	require.Equal(t, payload, buf[:rn])

	// Trigger rekey on server side for that peer.
	srvCodec, err := srvConn.codecFor(raddr)
	require.NoError(t, err)
	srvCodec.prngMu.Lock()
	srvCodec.startedAt = time.Now().Add(-7 * time.Hour)
	oldSrvSSRC := srvCodec.ssrc
	srvCodec.prngMu.Unlock()

	_, err = srvConn.WriteTo(payload, raddr)
	require.NoError(t, err)
	newSrvCodec, err := srvConn.codecFor(raddr)
	require.NoError(t, err)
	require.NotEqual(t, oldSrvSSRC, newSrvCodec.ssrc, "serverObfsConn must rotate codec on errObfsRekey")

	require.NoError(t, cliConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	rn, _, err = cliConn.ReadFrom(buf)
	require.NoError(t, err)
	require.Equal(t, payload, buf[:rn])
}

func TestRTPCodecLegacyUnwrapCompatibility(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	for i := range key {
		key[i] = byte(i + 11)
	}
	receiver, err := newRTPCodec(key)
	require.NoError(t, err)

	payload := []byte("legacy-wire-payload")

	// Case 1: Legacy 20-byte RTP header (extWords=1, P=1, PT=103).
	const legacyHdrLen = 20
	const legacyPadLen = 5
	legacyWire := make([]byte, legacyHdrLen+len(payload)+chacha20poly1305.Overhead+legacyPadLen)
	legacyWire[0] = 0x80 | 0x20 | 0x10
	legacyWire[1] = 103
	binary.BigEndian.PutUint16(legacyWire[2:4], 1001)
	binary.BigEndian.PutUint32(legacyWire[4:8], 90000)
	binary.BigEndian.PutUint32(legacyWire[8:12], 0xdead0001)
	copy(legacyWire[12:20], []byte{0xbe, 0xde, 0x00, 0x01, 0x10, 0x00, 0x00, 0x00})
	nonce1 := buildRTPNonce(0xdead0001, 1001, 90000)
	receiver.aead.Seal(legacyWire[legacyHdrLen:legacyHdrLen], nonce1[:], payload, legacyWire[:legacyHdrLen])
	legacyWire[len(legacyWire)-1] = legacyPadLen

	plain1, err := receiver.unwrap(nil, legacyWire)
	require.NoError(t, err)
	require.Equal(t, payload, plain1)

	// Case 2: Minimal 12-byte RTP header (X=0, P=0, PT=98).
	bareWire := make([]byte, rtpHeaderLength+len(payload)+chacha20poly1305.Overhead)
	bareWire[0] = 0x80
	bareWire[1] = 98
	binary.BigEndian.PutUint16(bareWire[2:4], 2002)
	binary.BigEndian.PutUint32(bareWire[4:8], 48000)
	binary.BigEndian.PutUint32(bareWire[8:12], 0xdead0002)
	nonce2 := buildRTPNonce(0xdead0002, 2002, 48000)
	receiver.aead.Seal(bareWire[rtpHeaderLength:rtpHeaderLength], nonce2[:], payload, bareWire[:rtpHeaderLength])

	plain2, err := receiver.unwrap(nil, bareWire)
	require.NoError(t, err)
	require.Equal(t, payload, plain2)
}

func TestRTPCodecPoolBufferReuse(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	for i := range key {
		key[i] = byte(i + 42)
	}
	codec, err := newRTPCodec(key)
	require.NoError(t, err)

	payload := []byte("hello-pool-reuse")
	wire1, raw1, err := codec.wrap(payload)
	require.NoError(t, err)
	require.NotNil(t, raw1)
	codec.putBuffer(raw1)

	wire2, raw2, err := codec.wrap(payload)
	require.NoError(t, err)
	require.NotNil(t, raw2)
	codec.putBuffer(raw2)
	_ = wire1
	_ = wire2
}

func TestRTPCodecLargePayloadFallback(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	for i := range key {
		key[i] = byte(i + 13)
	}
	codec, err := newRTPCodec(key)
	require.NoError(t, err)
	receiver, err := newRTPCodec(key)
	require.NoError(t, err)

	largePayload := make([]byte, 2048)
	for i := range largePayload {
		largePayload[i] = byte(i)
	}
	wire, raw, err := codec.wrap(largePayload)
	require.NoError(t, err)
	require.Nil(t, raw)
	codec.putBuffer(raw)

	plain, err := receiver.unwrap(nil, wire)
	require.NoError(t, err)
	require.True(t, bytes.Equal(plain, largePayload))
}

func TestRTPCodecConcurrentWrap(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	for i := range key {
		key[i] = byte(i + 7)
	}
	codec, err := newRTPCodec(key)
	require.NoError(t, err)

	const goroutines = 16
	const perGoroutine = 500
	done := make(chan error, goroutines)

	for g := 0; g < goroutines; g++ {
		go func() {
			payload := []byte("concurrent-payload")
			for i := 0; i < perGoroutine; i++ {
				wire, raw, err := codec.wrap(payload)
				if err != nil {
					done <- err
					return
				}
				_ = wire
				codec.putBuffer(raw)
			}
			done <- nil
		}()
	}

	for g := 0; g < goroutines; g++ {
		require.NoError(t, <-done)
	}
}
