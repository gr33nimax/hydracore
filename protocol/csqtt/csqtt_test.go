package csqtt

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	fixtureWrapTestPass = "test-password"
	fixtureWrapTestHex  = "aa77380e1203f9e02b705efd192b19020c011619af3d70b03e70c13658e373f4"

	clientGetconfAudioFixtureHex = "b06f77881122334410203040bede0002325566775199aa005c468ea9f0329817714cb0d49b032855ae1b18c3ee81bf342bdd58cd166bdf23a16575b0ca29cb53618501b45b3ae4bb1fda630bb39ce45dbf5dde3073f99f87f2da0010b786331f3d88ba24fe8cf3be"
	clientGetconfAudioPlain      = "GETCONF:46000|wire-device|wire-password|7|wire-salt|1|27|CSQTT-WIRE-2"
)

func TestDeriveWrapKeyVector(t *testing.T) {
	key, err := deriveWrapKey(fixtureWrapTestPass)
	require.NoError(t, err)
	require.Equal(t, fixtureWrapTestHex, hex.EncodeToString(key[:]))

	_, err = deriveWrapKey("")
	require.Error(t, err)
	_, err = deriveWrapKey(string(make([]byte, 129)))
	require.Error(t, err)
}

func TestClientGetconfAudioFixture(t *testing.T) {
	wire, err := hex.DecodeString(clientGetconfAudioFixtureHex)
	require.NoError(t, err)

	key, err := deriveWrapKey("wire-password")
	require.NoError(t, err)
	c, err := newSRTPCipher(key)
	require.NoError(t, err)

	buf := append([]byte(nil), wire...)
	plain, _, pt, err := c.unwrapInPlace(buf)
	require.NoError(t, err)
	require.Equal(t, uint8(payloadTypeAudio), pt)
	require.Equal(t, clientGetconfAudioPlain, string(plain))

	req := parseGetconf(plain, "")
	require.Empty(t, req.errCode)
	require.Equal(t, "46000", req.clientPort)
	require.Equal(t, "wire-password", req.password)
	require.Equal(t, uint64(7), req.generationID)
	require.Equal(t, "wire-salt", req.sessionSalt)
	require.Equal(t, uint16(1), req.workerID)
	require.Equal(t, uint16(27), req.desiredCount)

	// Wrong password must fail without mutating input.
	wrongKey, err := deriveWrapKey("wrong-password")
	require.NoError(t, err)
	wrongC, err := newSRTPCipher(wrongKey)
	require.NoError(t, err)
	wrongBuf := append([]byte(nil), wire...)
	_, _, _, err = wrongC.unwrapInPlace(wrongBuf)
	require.Error(t, err)
	require.Equal(t, wire, wrongBuf)

	// Every single-bit flip must fail authentication.
	for byteIdx := range wire {
		for bit := range 8 {
			mut := append([]byte(nil), wire...)
			mut[byteIdx] ^= 1 << bit
			_, _, _, err = c.unwrapInPlace(mut)
			require.Error(t, err, "expected auth failure for byte %d bit %d", byteIdx, bit)
		}
	}
}

func TestDeterministicDTLSSRTPKeys(t *testing.T) {
	wk, err := deriveWrapKey("det-test-pass")
	require.NoError(t, err)
	k1 := deriveDeterministicDTLSSRTPKeys(wk)
	k2 := deriveDeterministicDTLSSRTPKeys(wk)
	require.Equal(t, k1, k2)
	require.NotEqual(t, k1.clientCipherKey, k1.serverCipherKey)
}

func TestSRTPUnifiedWrapRoundtrip(t *testing.T) {
	key, err := deriveWrapKey("unified-roundtrip-pass")
	require.NoError(t, err)
	c, err := newSRTPCipher(key)
	require.NoError(t, err)
	out := newOutState()

	sizes := []int{1, 16, 40, 65, 80, 150, 350, 351, 600, 984, 985, 1100, 1280}
	var wire [2048]byte
	now := time.Now()
	for i, sz := range sizes {
		plain := make([]byte, sz)
		for j := range plain {
			plain[j] = byte((i*31 + j*7) & 0xff)
		}
		n, err := c.wrapInto(wire[:], plain, out, now.Add(time.Duration(i)*20*time.Millisecond))
		require.NoError(t, err, "size %d", sz)
		require.Equal(t, uint8(2), wire[0]>>6)
		require.Equal(t, []byte{0xbe, 0xde, 0x00, 0x02}, wire[12:16])
		require.Equal(t, uint8(0x32), wire[16])
		require.Equal(t, uint8(0x51), wire[20])
		if sz+outerOverhead <= maxWireLimit {
			require.LessOrEqual(t, n+outerOverhead-srtpOverhead, maxWireLimit, "size %d", sz)
		}
		pt := wire[1] & 0x7f
		if sz <= 350 {
			require.Equal(t, uint8(payloadTypeAudio), pt, "size %d", sz)
		} else {
			require.Equal(t, uint8(payloadTypeVideo), pt, "size %d", sz)
		}

		dec, _, gotPT, err := c.unwrapInPlace(append([]byte(nil), wire[:n]...))
		require.NoError(t, err, "size %d", sz)
		require.Equal(t, pt, gotPT)
		require.Equal(t, plain, dec, "size %d", sz)
	}
}

func TestReplayWindow(t *testing.T) {
	var rw replayWindow
	require.True(t, rw.accept(10))
	require.False(t, rw.accept(10))
	require.True(t, rw.accept(12))
	require.True(t, rw.accept(11))
	require.False(t, rw.accept(11))
	require.True(t, rw.accept(9))

	// Wraparound across uint16 boundary.
	var wrap replayWindow
	require.True(t, wrap.accept(65532))
	require.True(t, wrap.accept(65535))
	require.True(t, wrap.accept(2))
	require.True(t, wrap.accept(0))
	require.False(t, wrap.accept(0))
	require.False(t, wrap.accept(65532-uint16(replayWindowBits)))
}

func TestFragmentationAndReassembly(t *testing.T) {
	// 1500B MTU -> 2 frags (1272 + 228).
	orig := make([]byte, 1500)
	for i := range orig {
		orig[i] = byte(i & 0xff)
	}
	var frags [][]byte
	fragmentPacket(101, orig, func(f []byte) {
		frags = append(frags, append([]byte(nil), f...))
	})
	require.Len(t, frags, 2)
	require.Equal(t, fragHeaderLen+1272, len(frags[0]))
	require.Equal(t, fragHeaderLen+228, len(frags[1]))

	sr := newShardedReassembler()
	t0 := time.Now()
	var got []byte
	require.False(t, sr.processFragment(1, frags[0], t0, func(p []byte) { got = append([]byte(nil), p...) }))
	// Duplicate fragment ignored.
	require.False(t, sr.processFragment(1, frags[0], t0, func(p []byte) { got = append([]byte(nil), p...) }))
	require.True(t, sr.processFragment(1, frags[1], t0, func(p []byte) { got = append([]byte(nil), p...) }))
	require.Equal(t, orig, got)

	// 2048B max packet in reverse order.
	maxPkt := make([]byte, maxPacketLen)
	for i := range maxPkt {
		maxPkt[i] = byte((i * 7) & 0xff)
	}
	var maxFrags [][]byte
	fragmentPacket(202, maxPkt, func(f []byte) {
		maxFrags = append(maxFrags, append([]byte(nil), f...))
	})
	require.Len(t, maxFrags, 2)
	got = nil
	require.False(t, sr.processFragment(1, maxFrags[1], t0, func(p []byte) { got = append([]byte(nil), p...) }))
	require.True(t, sr.processFragment(1, maxFrags[0], t0, func(p []byte) { got = append([]byte(nil), p...) }))
	require.Equal(t, maxPkt, got)

	// Oversize packet rejected.
	var empty [][]byte
	fragmentPacket(203, make([]byte, maxPacketLen+1), func(f []byte) {
		empty = append(empty, append([]byte(nil), f...))
	})
	require.Empty(t, empty)

	// Timeout recovery.
	var r reassembler
	stale := bytes.Repeat([]byte{0x42}, 1500)
	var staleFrags [][]byte
	fragmentPacket(404, stale, func(f []byte) {
		staleFrags = append(staleFrags, append([]byte(nil), f...))
	})
	require.False(t, r.processFragment(0, staleFrags[0], t0, func([]byte) {}))
	fresh := bytes.Repeat([]byte{0x99}, 1500)
	var freshFrags [][]byte
	fragmentPacket(404, fresh, func(f []byte) {
		freshFrags = append(freshFrags, append([]byte(nil), f...))
	})
	t1 := t0.Add(1500 * time.Millisecond)
	got = nil
	require.False(t, r.processFragment(0, freshFrags[0], t1, func(p []byte) { got = append([]byte(nil), p...) }))
	require.True(t, r.processFragment(0, freshFrags[1], t1, func(p []byte) { got = append([]byte(nil), p...) }))
	require.Equal(t, fresh, got)

	// Peer isolation with identical packet_id.
	a := bytes.Repeat([]byte{0x11}, 1500)
	b := bytes.Repeat([]byte{0x22}, 1500)
	var fa, fb [][]byte
	fragmentPacket(505, a, func(f []byte) { fa = append(fa, append([]byte(nil), f...)) })
	fragmentPacket(505, b, func(f []byte) { fb = append(fb, append([]byte(nil), f...)) })
	var ga, gb []byte
	require.False(t, r.processFragment(1, fa[0], t1, func(p []byte) { ga = append([]byte(nil), p...) }))
	require.False(t, r.processFragment(2, fb[0], t1, func(p []byte) { gb = append([]byte(nil), p...) }))
	require.True(t, r.processFragment(1, fa[1], t1, func(p []byte) { ga = append([]byte(nil), p...) }))
	require.True(t, r.processFragment(2, fb[1], t1, func(p []byte) { gb = append([]byte(nil), p...) }))
	require.Equal(t, a, ga)
	require.Equal(t, b, gb)

	// Inconsistent / oversized header rejected.
	bad := append([]byte(nil), fa[0]...)
	binary.BigEndian.PutUint16(bad[6:8], 5000)
	_, ok := decodeFragHeader(bad)
	require.False(t, ok)
	require.False(t, r.processFragment(9, fa[1][:fragHeaderLen+10], t1, func([]byte) {}))
}

// testDTLSClient implements the client side of DTLS 1.2 + RFC 5764 use_srtp for tests.
type testDTLSClient struct {
	groups       []uint16
	clientRandom [32]byte
	serverRandom [32]byte
	transcript   []byte
	msgSeq       uint16
	recSeq       uint64
	masterSecret [48]byte
	read         *dtlsRecordProtector
	write        *dtlsRecordProtector
	srtpKeys     *dtlsSRTPKeys
	peerCert     *x509.Certificate
	connected    bool
}

func newTestDTLSClient(groups ...uint16) *testDTLSClient {
	if len(groups) == 0 {
		groups = []uint16{dtlsGroupX25519, dtlsGroupSecp256r1}
	}
	c := &testDTLSClient{groups: groups}
	_, _ = rand.Read(c.clientRandom[:])
	return c
}

func (c *testDTLSClient) start() []byte {
	var exts []byte
	exts = pushDTLSExt(exts, dtlsExtExtendedMaster, nil)
	exts = pushDTLSExt(exts, dtlsExtRenegotiationInfo, []byte{0})
	exts = pushDTLSExt(exts, dtlsExtECPointFormats, []byte{1, 0})
	exts = pushDTLSExt(exts, dtlsExtSupportedGroups, encodeU16List(c.groups))
	exts = pushDTLSExt(exts, dtlsExtSignatureAlgorithms, encodeU16List([]uint16{dtlsSigAlgECDSASecp256r1SHA256}))
	exts = pushDTLSExt(exts, dtlsExtUseSRTP, append(encodeU16List([]uint16{dtlsSRTPAES128CMSHA180}), 0))

	var body []byte
	body = append(body, dtls12Version[:]...)
	body = append(body, c.clientRandom[:]...)
	body = append(body, 0) // session_id len
	body = append(body, 0) // cookie len
	body = append(body, encodeU16List([]uint16{dtlsCipherECDHEECDSAAES128GCMSHA256})...)
	body = append(body, 1, 0) // null compression
	body = binary.BigEndian.AppendUint16(body, uint16(len(exts)))
	body = append(body, exts...)

	msg := writeHandshakeMsg(dtlsHSClientHello, c.msgSeq, body)
	c.msgSeq++
	c.transcript = append(c.transcript[:0], msg...)
	return writeDTLSRecord(dtlsContentHS, 0, c.recSeq, msg, nil)
}

func (c *testDTLSClient) handleServerFlight(wire []byte, appData []byte, tamperFinished bool) ([]byte, error) {
	records, err := parseDTLSRecords(wire)
	if err != nil {
		return nil, err
	}
	var (
		group     uint16
		serverPub []byte
		skeParams []byte
		skeSig    []byte
	)
	for _, rec := range records {
		if rec.epoch != 0 || rec.contentType != dtlsContentHS {
			continue
		}
		msgs, err := parseDTLSHandshakeMessages(rec.fragment)
		if err != nil {
			return nil, err
		}
		for _, msg := range msgs {
			canon := writeHandshakeMsg(msg.msgType, msg.messageSeq, msg.body)
			c.transcript = append(c.transcript, canon...)
			switch msg.msgType {
			case dtlsHSServerHello:
				copy(c.serverRandom[:], msg.body[2:34])
			case dtlsHSCertificate:
				certLen := int(msg.body[3])<<16 | int(msg.body[4])<<8 | int(msg.body[5])
				cert, err := x509.ParseCertificate(msg.body[6 : 6+certLen])
				if err != nil {
					return nil, err
				}
				c.peerCert = cert
			case dtlsHSServerKeyExchange:
				group = binary.BigEndian.Uint16(msg.body[1:3])
				pubLen := int(msg.body[3])
				skeParams = append([]byte(nil), msg.body[:4+pubLen]...)
				serverPub = append([]byte(nil), msg.body[4:4+pubLen]...)
				sigLen := int(binary.BigEndian.Uint16(msg.body[4+pubLen+2 : 4+pubLen+4]))
				skeSig = append([]byte(nil), msg.body[4+pubLen+4:4+pubLen+4+sigLen]...)
			}
		}
	}
	if c.peerCert == nil || len(serverPub) == 0 {
		return nil, errors.New("incomplete server flight")
	}
	signed := make([]byte, 0, 64+len(skeParams))
	signed = append(signed, c.clientRandom[:]...)
	signed = append(signed, c.serverRandom[:]...)
	signed = append(signed, skeParams...)
	digest := sha256.Sum256(signed)
	pubECDSA, ok := c.peerCert.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		return nil, errors.New("server cert is not ECDSA")
	}
	if !ecdsa.VerifyASN1(pubECDSA, digest[:], skeSig) {
		return nil, errors.New("invalid ServerKeyExchange signature")
	}

	curve := ecdh.X25519()
	if group == dtlsGroupSecp256r1 {
		curve = ecdh.P256()
	}
	eph, err := curve.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	peerKey, err := curve.NewPublicKey(serverPub)
	if err != nil {
		return nil, err
	}
	shared, err := eph.ECDH(peerKey)
	if err != nil {
		return nil, err
	}
	var pms [32]byte
	copy(pms[32-len(shared):], shared)

	ckePub := eph.PublicKey().Bytes()
	ckeBody := append([]byte{byte(len(ckePub))}, ckePub...)
	ckeMsg := writeHandshakeMsg(dtlsHSClientKeyExchange, c.msgSeq, ckeBody)
	c.msgSeq++
	c.transcript = append(c.transcript, ckeMsg...)

	c.masterSecret = deriveExtendedMasterSecret(pms, sha256.Sum256(c.transcript))
	rk := deriveDTLSRecordKeys(c.masterSecret, c.clientRandom, c.serverRandom)
	c.write, err = newDTLSRecordProtector(rk.clientWriteKey, rk.clientWriteIV, 1)
	if err != nil {
		return nil, err
	}
	c.read, err = newDTLSRecordProtector(rk.serverWriteKey, rk.serverWriteIV, 1)
	if err != nil {
		return nil, err
	}
	sk := deriveDTLSSRTPKeys(c.masterSecret, c.clientRandom, c.serverRandom)
	c.srtpKeys = &sk

	verify := computeVerifyData(c.masterSecret, []byte("client finished"), sha256.Sum256(c.transcript))
	if tamperFinished {
		verify[0] ^= 0xff
	}
	finMsg := writeHandshakeMsg(dtlsHSFinished, c.msgSeq, verify[:])
	c.msgSeq++
	c.transcript = append(c.transcript, finMsg...)

	var flight []byte
	c.recSeq++
	flight = writeDTLSRecord(dtlsContentHS, 0, c.recSeq, ckeMsg, flight)
	c.recSeq++
	flight = writeDTLSRecord(dtlsContentCCS, 0, c.recSeq, []byte{0x01}, flight)
	flight = append(flight, c.write.protect(dtlsContentHS, finMsg)...)
	if len(appData) > 0 {
		flight = append(flight, c.write.protect(dtlsContentAppData, appData)...)
	}
	return flight, nil
}

func (c *testDTLSClient) handleServerFinished(wire []byte) error {
	records, err := parseDTLSRecords(wire)
	if err != nil {
		return err
	}
	for _, rec := range records {
		if rec.epoch == 1 && rec.contentType == dtlsContentHS {
			plain, err := c.read.unprotect(rec)
			if err != nil {
				return err
			}
			msgs, err := parseDTLSHandshakeMessages(plain)
			if err != nil {
				return err
			}
			if len(msgs) != 1 || msgs[0].msgType != dtlsHSFinished {
				return fmt.Errorf("expected server Finished, got %d messages", len(msgs))
			}
			expected := computeVerifyData(c.masterSecret, []byte("server finished"), sha256.Sum256(c.transcript))
			if !bytes.Equal(expected[:], msgs[0].body) {
				return errors.New("server Finished mismatch")
			}
			c.connected = true
			return nil
		}
	}
	return errors.New("missing server Finished")
}

func TestDTLSHandshakeX25519AndP256(t *testing.T) {
	cert, err := generateDTLSCertificate()
	require.NoError(t, err)

	for _, tc := range []struct {
		name  string
		group uint16
	}{
		{"x25519", dtlsGroupX25519},
		{"secp256r1", dtlsGroupSecp256r1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestDTLSClient(tc.group)
			server := newDTLSServerHandshake(cert)

			ch := client.start()
			sf1, err := server.handleDatagram(ch)
			require.NoError(t, err)
			require.NotEmpty(t, sf1)

			// ClientHello retransmission returns identical server flight.
			sf2, err := server.handleDatagram(ch)
			require.NoError(t, err)
			require.Equal(t, sf1, sf2)

			appPayload := []byte("GETCONF:46000|alice-pw|1|salt-1|1|3")
			cf, err := client.handleServerFlight(sf1, appPayload, false)
			require.NoError(t, err)
			require.Equal(t, "WebRTC", client.peerCert.Subject.CommonName)

			sFin, err := server.handleDatagram(cf)
			require.NoError(t, err)
			require.True(t, server.isConnected())
			require.Equal(t, *client.srtpKeys, *server.srtpKeys)
			require.Equal(t, [][]byte{appPayload}, server.takeApplicationData())

			require.NoError(t, client.handleServerFinished(sFin))
			require.True(t, client.connected)
		})
	}

	t.Run("tampered_finished_fails", func(t *testing.T) {
		client := newTestDTLSClient(dtlsGroupX25519)
		server := newDTLSServerHandshake(cert)
		ch := client.start()
		sf, err := server.handleDatagram(ch)
		require.NoError(t, err)
		cf, err := client.handleServerFlight(sf, nil, true)
		require.NoError(t, err)
		_, err = server.handleDatagram(cf)
		require.Error(t, err)
		require.False(t, server.isConnected())
	})
}
