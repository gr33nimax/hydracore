package probe

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"hash"
	"net"
	"net/netip"
	"slices"
	"time"

	HC "github.com/sagernet/sing-box/common/hydracore"
	"golang.org/x/crypto/blake2s"
	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/curve25519"
)

const (
	wgNoiseConstruction = "Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s"
	wgNoiseIdentifier   = "WireGuard v1 zx2c4 Jason@zx2c4.com"
	wgLabelMAC1         = "mac1----"

	wgMsgTypeInitiation = 1
	wgMsgTypeResponse   = 2
	wgInitiationSize    = 148
	wgResponseSize      = 92
	wgTAI64NEpoch       = uint64(0x400000000000000a)

	defaultCloudflareWGPubKey = "bmXOC+F1FxEMF9dyiK2H5/1SUtzH0JuVo51h2wPfgyo="
)

var (
	wgInitialChainingKey [32]byte
	wgInitialHash        [32]byte
)

func init() {
	wgInitialChainingKey = blake2s.Sum256([]byte(wgNoiseConstruction))
	wgInitialHash = wgHash(wgInitialChainingKey[:], []byte(wgNoiseIdentifier))
}

func wgHash(parts ...[]byte) [32]byte {
	h, _ := blake2s.New256(nil)
	for _, p := range parts {
		_, _ = h.Write(p)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func wgHMAC(key [32]byte, parts ...[]byte) [32]byte {
	h := hmac.New(func() hash.Hash {
		hw, _ := blake2s.New256(nil)
		return hw
	}, key[:])
	for _, p := range parts {
		_, _ = h.Write(p)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func wgKDF1(key [32]byte, input []byte) [32]byte {
	prk := wgHMAC(key, input)
	return wgHMAC(prk, []byte{1})
}

func wgKDF2(key [32]byte, input []byte) ([32]byte, [32]byte) {
	prk := wgHMAC(key, input)
	t1 := wgHMAC(prk, []byte{1})
	t2 := wgHMAC(prk, t1[:], []byte{2})
	return t1, t2
}

func wgKDF3(key [32]byte, input []byte) ([32]byte, [32]byte, [32]byte) {
	prk := wgHMAC(key, input)
	t1 := wgHMAC(prk, []byte{1})
	t2 := wgHMAC(prk, t1[:], []byte{2})
	t3 := wgHMAC(prk, t2[:], []byte{3})
	return t1, t2, t3
}

func wgMAC1(peerStaticPub [32]byte, msg []byte) [16]byte {
	macKey := wgHash([]byte(wgLabelMAC1), peerStaticPub[:])
	h, _ := blake2s.New128(macKey[:])
	_, _ = h.Write(msg)
	var out [16]byte
	copy(out[:], h.Sum(nil))
	return out
}

func clampPrivateKey(k *[32]byte) {
	k[0] &= 248
	k[31] = (k[31] & 127) | 64
}

func generateWGKeyPair() (priv [32]byte, pub [32]byte, err error) {
	if _, err = rand.Read(priv[:]); err != nil {
		return priv, pub, err
	}
	clampPrivateKey(&priv)
	pubSlice, err := curve25519.X25519(priv[:], curve25519.Basepoint)
	if err != nil {
		return priv, pub, err
	}
	copy(pub[:], pubSlice)
	return priv, pub, nil
}

func encodeTAI64N(t time.Time) [12]byte {
	var out [12]byte
	binary.BigEndian.PutUint64(out[0:8], uint64(t.Unix())+wgTAI64NEpoch)
	binary.BigEndian.PutUint32(out[8:12], uint32(t.Nanosecond()))
	return out
}

type wgHandshakeState struct {
	senderIndex uint32
	chainingKey [32]byte
	hash        [32]byte
	staticPriv  [32]byte
	eprivI      [32]byte
}

func buildWGHandshakeInitiation(staticPriv, peerStaticPub [32]byte, senderIndex uint32) (packet [wgInitiationSize]byte, state wgHandshakeState, err error) {
	clampPrivateKey(&staticPriv)
	staticPubSlice, err := curve25519.X25519(staticPriv[:], curve25519.Basepoint)
	if err != nil {
		return packet, state, err
	}
	var staticPub [32]byte
	copy(staticPub[:], staticPubSlice)

	epriv, epub, err := generateWGKeyPair()
	if err != nil {
		return packet, state, err
	}

	c := wgInitialChainingKey
	h := wgHash(wgInitialHash[:], peerStaticPub[:])

	c = wgKDF1(c, epub[:])
	h = wgHash(h[:], epub[:])

	es, err := curve25519.X25519(epriv[:], peerStaticPub[:])
	if err != nil {
		return packet, state, err
	}
	var k [32]byte
	c, k = wgKDF2(c, es)
	aead, err := chacha20poly1305.New(k[:])
	if err != nil {
		return packet, state, err
	}
	var nonce [chacha20poly1305.NonceSize]byte
	encStatic := aead.Seal(nil, nonce[:], staticPub[:], h[:])
	h = wgHash(h[:], encStatic)

	ss, err := curve25519.X25519(staticPriv[:], peerStaticPub[:])
	if err != nil {
		return packet, state, err
	}
	c, k = wgKDF2(c, ss)
	aead, err = chacha20poly1305.New(k[:])
	if err != nil {
		return packet, state, err
	}
	ts := encodeTAI64N(time.Now().UTC())
	encTS := aead.Seal(nil, nonce[:], ts[:], h[:])
	h = wgHash(h[:], encTS)

	packet[0] = wgMsgTypeInitiation
	binary.LittleEndian.PutUint32(packet[4:8], senderIndex)
	copy(packet[8:40], epub[:])
	copy(packet[40:88], encStatic)
	copy(packet[88:116], encTS)
	mac1 := wgMAC1(peerStaticPub, packet[:116])
	copy(packet[116:132], mac1[:])

	state = wgHandshakeState{
		senderIndex: senderIndex,
		chainingKey: c,
		hash:        h,
		staticPriv:  staticPriv,
		eprivI:      epriv,
	}
	return packet, state, nil
}

func verifyWGHandshakeResponse(packet []byte, state wgHandshakeState) bool {
	if len(packet) != wgResponseSize {
		return false
	}
	if packet[0] != wgMsgTypeResponse || packet[1] != 0 || packet[2] != 0 || packet[3] != 0 {
		return false
	}
	receiverIdx := binary.LittleEndian.Uint32(packet[8:12])
	if receiverIdx != state.senderIndex {
		return false
	}
	epubR := packet[12:44]
	encNothing := packet[44:60]

	c := wgKDF1(state.chainingKey, epubR)
	h := wgHash(state.hash[:], epubR)

	ee, err := curve25519.X25519(state.eprivI[:], epubR)
	if err != nil {
		return false
	}
	c = wgKDF1(c, ee)

	se, err := curve25519.X25519(state.staticPriv[:], epubR)
	if err != nil {
		return false
	}
	c = wgKDF1(c, se)

	var psk [32]byte
	var tau, k [32]byte
	c, tau, k = wgKDF3(c, psk[:])
	h = wgHash(h[:], tau[:])

	aead, err := chacha20poly1305.New(k[:])
	if err != nil {
		return false
	}
	var nonce [chacha20poly1305.NonceSize]byte
	plaintext, err := aead.Open(nil, nonce[:], encNothing, h[:])
	if err != nil || len(plaintext) != 0 {
		return false
	}
	_ = c
	return true
}

func probeWireGuardEndpoint(ctx context.Context, endpoint netip.AddrPort, staticPriv, peerStaticPub [32]byte, attempts int, timeout time.Duration) (HC.WarpProbeEndpoint, bool) {
	if attempts <= 0 {
		attempts = 1
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "udp", endpoint.String())
	if err != nil {
		return HC.WarpProbeEndpoint{}, false
	}
	defer conn.Close()

	rtts := make([]time.Duration, 0, attempts)
	var recvBuf [256]byte

	for i := 0; i < attempts; i++ {
		if ctx.Err() != nil {
			break
		}
		var idxBuf [4]byte
		if _, err := rand.Read(idxBuf[:]); err != nil {
			continue
		}
		senderIdx := binary.LittleEndian.Uint32(idxBuf[:])
		if senderIdx == 0 {
			senderIdx = 1
		}
		pkt, state, err := buildWGHandshakeInitiation(staticPriv, peerStaticPub, senderIdx)
		if err != nil {
			continue
		}
		deadline := time.Now().Add(timeout)
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
		}
		_ = conn.SetDeadline(deadline)
		sentAt := time.Now()
		if _, err := conn.Write(pkt[:]); err != nil {
			continue
		}
		for {
			n, readErr := conn.Read(recvBuf[:])
			if readErr != nil {
				break
			}
			if verifyWGHandshakeResponse(recvBuf[:n], state) {
				rtts = append(rtts, time.Since(sentAt))
				break
			}
		}
	}

	if len(rtts) == 0 {
		return HC.WarpProbeEndpoint{}, false
	}
	slices.Sort(rtts)
	median := rtts[len(rtts)/2]
	loss := ((attempts - len(rtts)) * 100) / attempts
	ms := float64(median) / float64(time.Millisecond)
	return HC.WarpProbeEndpoint{
		Address:     endpoint.Addr().Unmap().String(),
		Port:        endpoint.Port(),
		Endpoint:    endpoint.String(),
		HandshakeMs: ms,
		RTTMs:       ms,
		LossPercent: loss,
	}, true
}

func validateWGKeyBytes(raw []byte) ([32]byte, error) {
	var out [32]byte
	if len(raw) != 32 {
		return out, errors.New("wireguard key must be 32 bytes")
	}
	copy(out[:], raw)
	return out, nil
}
