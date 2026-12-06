package vkparasite

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"
)

func TestRTPWireFormatStructure(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	_, err := rand.Read(key[:])
	require.NoError(t, err)

	codec, err := newRTPCodec(key)
	require.NoError(t, err)
	receiver, err := newRTPCodec(key)
	require.NoError(t, err)

	// Audio small packet (< 100B wire -> padded to [100, 150], PT 111)
	audioPayload := []byte("dtls-inner-audio-payload")
	wire, raw, err := codec.wrap(audioPayload)
	require.NoError(t, err)
	defer codec.putBuffer(raw)

	require.Equal(t, byte(2), wire[0]>>6, "RTP version must be 2")
	require.True(t, wire[0]&0x20 != 0, "Small audio RTP packet must have padding bit set")
	require.True(t, wire[0]&0x10 != 0, "RTP extension bit must be set")
	require.Equal(t, byte(obfsAudioPT), wire[1]&0x7f, "Audio payload type must be 111")
	require.Equal(t, codec.initialSeq, binary.BigEndian.Uint16(wire[2:4]))
	require.Equal(t, codec.ssrc, binary.BigEndian.Uint32(wire[8:12]))

	// 24-byte RFC 8285 extension header: 0xBEDE, 2 words, abs-send-time (id=3, L=2), twcc (id=5, L=1), pad (0x00)
	require.Equal(t, byte(0xBE), wire[12])
	require.Equal(t, byte(0xDE), wire[13])
	require.Equal(t, uint16(2), binary.BigEndian.Uint16(wire[14:16]))
	require.Equal(t, byte(0x32), wire[16])
	require.Equal(t, byte(0x51), wire[20])
	require.Equal(t, uint16(0), binary.BigEndian.Uint16(wire[21:23]))
	require.Equal(t, byte(0x00), wire[23])

	paddingLen := int(wire[len(wire)-1])
	require.GreaterOrEqual(t, len(wire), obfsMinAudioWire)
	require.LessOrEqual(t, len(wire), obfsMaxAudioWire)
	require.Equal(t, rtpTotalHeaderLength+len(audioPayload)+chacha20poly1305.Overhead+paddingLen, len(wire))

	plain, err := receiver.unwrap(nil, wire)
	require.NoError(t, err)
	require.True(t, bytes.Equal(plain, audioPayload))

	// Video large packet (> 300B wire -> unpadded, PT 96, partner SSRC)
	videoPayload := make([]byte, 500)
	_, err = rand.Read(videoPayload)
	require.NoError(t, err)
	vwire, vraw, err := codec.wrap(videoPayload)
	require.NoError(t, err)
	defer codec.putBuffer(vraw)

	require.Equal(t, byte(0x80|0x10), vwire[0], "Video RTP packet must have V=2, X=1, P=0")
	require.Equal(t, byte(obfsVideoPT), vwire[1]&0x7f, "Video payload type must be 96")
	require.Equal(t, codec.initialVideoSq, binary.BigEndian.Uint16(vwire[2:4]))
	require.Equal(t, codec.videoSSRC, binary.BigEndian.Uint32(vwire[8:12]))
	require.Equal(t, uint16(1), binary.BigEndian.Uint16(vwire[21:23]), "TWCC must advance across audio and video")
	require.Equal(t, rtpTotalHeaderLength+len(videoPayload)+chacha20poly1305.Overhead, len(vwire))

	vplain, err := receiver.unwrap(nil, vwire)
	require.NoError(t, err)
	require.True(t, bytes.Equal(vplain, videoPayload))
}

func TestRTPWireFormatGoldenFixture(t *testing.T) {
	t.Parallel()
	key := [wrapKeyLength]byte{
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
		0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10,
		0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18,
		0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20,
	}

	codec, err := newRTPCodec(key)
	require.NoError(t, err)
	codec.ssrc = 0x12345678
	codec.videoSSRC = obfsPartnerSSRC(key, codec.ssrc)
	codec.initialSeq = 0x0042
	codec.initialVideoSq = 0x1042
	codec.initialTS = 0xdeadbeef
	codec.initialVideoTS = 0xcafebabe
	fixedNow := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	codec.startedAt = fixedNow
	codec.nowFn = func() time.Time { return fixedNow }

	// Audio golden fixture
	audioPayload := []byte("golden-fixture-payload-1234567890")
	wire, raw, err := codec.wrap(audioPayload)
	require.NoError(t, err)
	defer codec.putBuffer(raw)

	require.Equal(t, byte(0xb0), wire[0])
	require.Equal(t, byte(obfsAudioPT), wire[1])
	require.Equal(t, uint16(0x0042), binary.BigEndian.Uint16(wire[2:4]))
	require.Equal(t, uint32(0xdeadbeef), binary.BigEndian.Uint32(wire[4:8]))
	require.Equal(t, uint32(0x12345678), binary.BigEndian.Uint32(wire[8:12]))

	wantAST := absSendTime24(fixedNow)
	expectedExt := []byte{
		0xbe, 0xde, 0x00, 0x02,
		0x32, byte(wantAST >> 16), byte(wantAST >> 8), byte(wantAST),
		0x51, 0x00, 0x00, 0x00,
	}
	require.Equal(t, expectedExt, wire[rtpHeaderLength:rtpTotalHeaderLength])
	require.GreaterOrEqual(t, len(wire), obfsMinAudioWire)
	require.LessOrEqual(t, len(wire), obfsMaxAudioWire)

	receiver, err := newRTPCodec(key)
	require.NoError(t, err)
	recovered, err := receiver.unwrap(nil, wire)
	require.NoError(t, err)
	require.Equal(t, audioPayload, recovered)

	// Video golden fixture
	videoPayload := make([]byte, 320)
	copy(videoPayload, audioPayload)
	vwire, vraw, err := codec.wrap(videoPayload)
	require.NoError(t, err)
	defer codec.putBuffer(vraw)

	require.Equal(t, byte(0x90), vwire[0])
	require.Equal(t, byte(obfsVideoPT), vwire[1]&0x7f)
	require.Equal(t, uint16(0x1042), binary.BigEndian.Uint16(vwire[2:4]))
	require.Equal(t, uint32(0xcafebabe), binary.BigEndian.Uint32(vwire[4:8]))
	require.Equal(t, codec.videoSSRC, binary.BigEndian.Uint32(vwire[8:12]))
	require.Equal(t, uint16(1), binary.BigEndian.Uint16(vwire[21:23]))

	vrecovered, err := receiver.unwrap(nil, vwire)
	require.NoError(t, err)
	require.Equal(t, videoPayload, vrecovered)
}

func TestRTPWireFormatSequenceMonotonicity(t *testing.T) {
	t.Parallel()
	var key [wrapKeyLength]byte
	_, err := rand.Read(key[:])
	require.NoError(t, err)

	codec, err := newRTPCodec(key)
	require.NoError(t, err)
	receiver, err := newRTPCodec(key)
	require.NoError(t, err)

	audioPayload := []byte("monotonicity-audio")
	videoPayload := make([]byte, 400)
	const packetCount = 100
	var lastAudioSeq, lastVideoSeq, lastTWCC uint16

	for i := 0; i < packetCount; i++ {
		awire, araw, err := codec.wrap(audioPayload)
		require.NoError(t, err)
		aseq := binary.BigEndian.Uint16(awire[2:4])
		atwcc := binary.BigEndian.Uint16(awire[21:23])
		if i > 0 {
			require.Equal(t, lastAudioSeq+1, aseq)
			require.Equal(t, lastTWCC+1, atwcc)
		}
		lastAudioSeq = aseq
		lastTWCC = atwcc
		aplain, err := receiver.unwrap(nil, awire)
		require.NoError(t, err)
		require.Equal(t, audioPayload, aplain)
		codec.putBuffer(araw)

		vwire, vraw, err := codec.wrap(videoPayload)
		require.NoError(t, err)
		vseq := binary.BigEndian.Uint16(vwire[2:4])
		vtwcc := binary.BigEndian.Uint16(vwire[21:23])
		if i > 0 {
			require.Equal(t, lastVideoSeq+1, vseq)
		}
		require.Equal(t, lastTWCC+1, vtwcc)
		lastVideoSeq = vseq
		lastTWCC = vtwcc
		vplain, err := receiver.unwrap(nil, vwire)
		require.NoError(t, err)
		require.Equal(t, videoPayload, vplain)
		codec.putBuffer(vraw)
	}
}
