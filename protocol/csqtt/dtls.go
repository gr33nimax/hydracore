package csqtt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"time"
)

const (
	dtlsRecordHeaderLen    = 13
	dtlsHandshakeHeaderLen = 12
	dtlsGCMExplicitLen     = 8
	dtlsGCMTagLen          = 16
	dtlsAEADOverhead       = dtlsGCMExplicitLen + dtlsGCMTagLen

	maxDTLSHandshakeMsgLen   = 16 * 1024
	maxDTLSHandshakeInflight = 64

	dtlsContentCCS     uint8 = 20
	dtlsContentAlert   uint8 = 21
	dtlsContentHS      uint8 = 22
	dtlsContentAppData uint8 = 23

	dtlsHSClientHello       uint8 = 1
	dtlsHSServerHello       uint8 = 2
	dtlsHSCertificate       uint8 = 11
	dtlsHSServerKeyExchange uint8 = 12
	dtlsHSServerHelloDone   uint8 = 14
	dtlsHSClientKeyExchange uint8 = 16
	dtlsHSFinished          uint8 = 20

	dtlsAlertLevelFatal uint8 = 2
	dtlsAlertClose      uint8 = 0

	dtlsExtSupportedGroups     uint16 = 10
	dtlsExtECPointFormats      uint16 = 11
	dtlsExtSignatureAlgorithms uint16 = 13
	dtlsExtUseSRTP             uint16 = 14
	dtlsExtExtendedMaster      uint16 = 23
	dtlsExtSessionTicket       uint16 = 35
	dtlsExtRenegotiationInfo   uint16 = 0xff01

	dtlsGroupSecp256r1 uint16 = 23
	dtlsGroupX25519    uint16 = 29

	dtlsCipherECDHEECDSAAES128GCMSHA256 uint16 = 0xc02b
	dtlsSigAlgECDSASecp256r1SHA256      uint16 = 0x0403
	dtlsSRTPAES128CMSHA180              uint16 = 0x0001
)

var (
	dtls10Version = [2]byte{0xfe, 0xff}
	dtls12Version = [2]byte{0xfe, 0xfd}
)

type dtlsCertificate struct {
	der         []byte
	signingKey  *ecdsa.PrivateKey
	fingerprint [32]byte
}

func generateDTLSCertificate() (*dtlsCertificate, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("csqtt: generate ECDSA key: %w", err)
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 127)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, fmt.Errorf("csqtt: generate cert serial: %w", err)
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: "WebRTC",
		},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(30 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, fmt.Errorf("csqtt: create DTLS certificate: %w", err)
	}
	return &dtlsCertificate{
		der:         der,
		signingKey:  priv,
		fingerprint: sha256.Sum256(der),
	}, nil
}

func (c *dtlsCertificate) sign(data []byte) ([]byte, error) {
	h := sha256.Sum256(data)
	return ecdsa.SignASN1(rand.Reader, c.signingKey, h[:])
}

type dtlsRecord struct {
	contentType uint8
	version     [2]byte
	epoch       uint16
	sequence    uint64
	fragment    []byte
}

func parseDTLSRecords(data []byte) ([]dtlsRecord, error) {
	var records []dtlsRecord
	for len(data) >= dtlsRecordHeaderLen {
		contentType := data[0]
		version := [2]byte{data[1], data[2]}
		epoch := binary.BigEndian.Uint16(data[3:5])
		var seqBytes [8]byte
		copy(seqBytes[2:8], data[5:11])
		seq := binary.BigEndian.Uint64(seqBytes[:])
		length := int(binary.BigEndian.Uint16(data[11:13]))
		if len(data) < dtlsRecordHeaderLen+length {
			return nil, errors.New("truncated DTLS record")
		}
		records = append(records, dtlsRecord{
			contentType: contentType,
			version:     version,
			epoch:       epoch,
			sequence:    seq,
			fragment:    data[dtlsRecordHeaderLen : dtlsRecordHeaderLen+length],
		})
		data = data[dtlsRecordHeaderLen+length:]
	}
	return records, nil
}

func writeDTLSRecord(contentType uint8, epoch uint16, sequence uint64, fragment []byte, out []byte) []byte {
	version := dtls12Version
	if epoch == 0 && contentType == dtlsContentHS && len(fragment) > 0 && fragment[0] == dtlsHSClientHello {
		version = dtls10Version
	}
	var hdr [dtlsRecordHeaderLen]byte
	hdr[0] = contentType
	hdr[1] = version[0]
	hdr[2] = version[1]
	binary.BigEndian.PutUint16(hdr[3:5], epoch)
	var seqBytes [8]byte
	binary.BigEndian.PutUint64(seqBytes[:], sequence&0x0000ffffffffffff)
	copy(hdr[5:11], seqBytes[2:8])
	binary.BigEndian.PutUint16(hdr[11:13], uint16(len(fragment)))
	out = append(out, hdr[:]...)
	out = append(out, fragment...)
	return out
}

func writeHandshakeMsg(msgType uint8, messageSeq uint16, body []byte) []byte {
	out := make([]byte, dtlsHandshakeHeaderLen+len(body))
	length := uint32(len(body))
	out[0] = msgType
	out[1] = byte(length >> 16)
	out[2] = byte(length >> 8)
	out[3] = byte(length)
	binary.BigEndian.PutUint16(out[4:6], messageSeq)
	// fragment_offset = 0
	out[9] = byte(length >> 16)
	out[10] = byte(length >> 8)
	out[11] = byte(length)
	copy(out[dtlsHandshakeHeaderLen:], body)
	return out
}

type dtlsHandshakeMsg struct {
	msgType    uint8
	length     uint32
	messageSeq uint16
	fragOffset uint32
	fragLength uint32
	body       []byte
}

func parseDTLSHandshakeMessages(data []byte) ([]dtlsHandshakeMsg, error) {
	var msgs []dtlsHandshakeMsg
	for len(data) >= dtlsHandshakeHeaderLen {
		msgType := data[0]
		length := uint32(data[1])<<16 | uint32(data[2])<<8 | uint32(data[3])
		messageSeq := binary.BigEndian.Uint16(data[4:6])
		fragOffset := uint32(data[6])<<16 | uint32(data[7])<<8 | uint32(data[8])
		fragLen := uint32(data[9])<<16 | uint32(data[10])<<8 | uint32(data[11])
		if len(data) < dtlsHandshakeHeaderLen+int(fragLen) {
			return nil, errors.New("truncated DTLS handshake message")
		}
		msgs = append(msgs, dtlsHandshakeMsg{
			msgType:    msgType,
			length:     length,
			messageSeq: messageSeq,
			fragOffset: fragOffset,
			fragLength: fragLen,
			body:       data[dtlsHandshakeHeaderLen : dtlsHandshakeHeaderLen+int(fragLen)],
		})
		data = data[dtlsHandshakeHeaderLen+int(fragLen):]
	}
	return msgs, nil
}

type dtlsRecordKeys struct {
	clientWriteKey [16]byte
	serverWriteKey [16]byte
	clientWriteIV  [4]byte
	serverWriteIV  [4]byte
}

func deriveDTLSRecordKeys(masterSecret [48]byte, clientRandom, serverRandom [32]byte) dtlsRecordKeys {
	var seed [64]byte
	copy(seed[:32], serverRandom[:])
	copy(seed[32:], clientRandom[:])
	var keyBlock [40]byte
	tls12PRF(masterSecret[:], []byte("key expansion"), seed[:], keyBlock[:])
	var k dtlsRecordKeys
	copy(k.clientWriteKey[:], keyBlock[0:16])
	copy(k.serverWriteKey[:], keyBlock[16:32])
	copy(k.clientWriteIV[:], keyBlock[32:36])
	copy(k.serverWriteIV[:], keyBlock[36:40])
	return k
}

func deriveExtendedMasterSecret(premaster [32]byte, sessionHash [32]byte) [48]byte {
	var master [48]byte
	tls12PRF(premaster[:], []byte("extended master secret"), sessionHash[:], master[:])
	return master
}

func computeVerifyData(masterSecret [48]byte, label []byte, handshakeHash [32]byte) [12]byte {
	var out [12]byte
	tls12PRF(masterSecret[:], label, handshakeHash[:], out[:])
	return out
}

type dtlsRecordProtector struct {
	aead         cipher.AEAD
	fixedIV      [4]byte
	epoch        uint16
	nextSeq      uint64
	highestSeen  uint64
	replayWindow uint64
}

func newDTLSRecordProtector(key [16]byte, fixedIV [4]byte, epoch uint16) (*dtlsRecordProtector, error) {
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &dtlsRecordProtector{
		aead:    aead,
		fixedIV: fixedIV,
		epoch:   epoch,
	}, nil
}

func dtlsCombinedSeq(epoch uint16, seq uint64) uint64 {
	return (uint64(epoch) << 48) | (seq & 0x0000ffffffffffff)
}

func dtlsAAD(epoch uint16, seq uint64, contentType uint8, version [2]byte, length int) [13]byte {
	var aad [13]byte
	binary.BigEndian.PutUint64(aad[:8], dtlsCombinedSeq(epoch, seq))
	aad[8] = contentType
	aad[9] = version[0]
	aad[10] = version[1]
	binary.BigEndian.PutUint16(aad[11:13], uint16(length))
	return aad
}

func (p *dtlsRecordProtector) protect(contentType uint8, plaintext []byte) []byte {
	seq := p.nextSeq
	p.nextSeq = (p.nextSeq + 1) & 0x0000ffffffffffff

	var explicit [dtlsGCMExplicitLen]byte
	binary.BigEndian.PutUint64(explicit[:], dtlsCombinedSeq(p.epoch, seq))
	var nonce [12]byte
	copy(nonce[:4], p.fixedIV[:])
	copy(nonce[4:], explicit[:])
	aad := dtlsAAD(p.epoch, seq, contentType, dtls12Version, len(plaintext))

	sealedLen := len(plaintext) + dtlsAEADOverhead
	out := make([]byte, dtlsRecordHeaderLen+dtlsGCMExplicitLen, dtlsRecordHeaderLen+sealedLen)
	out[0] = contentType
	out[1] = dtls12Version[0]
	out[2] = dtls12Version[1]
	binary.BigEndian.PutUint16(out[3:5], p.epoch)
	copy(out[5:11], explicit[2:8])
	binary.BigEndian.PutUint16(out[11:13], uint16(sealedLen))
	copy(out[dtlsRecordHeaderLen:], explicit[:])
	return p.aead.Seal(out, nonce[:], plaintext, aad[:])
}

func (p *dtlsRecordProtector) unprotect(rec dtlsRecord) ([]byte, error) {
	if rec.epoch != p.epoch {
		return nil, fmt.Errorf("DTLS record epoch %d != %d", rec.epoch, p.epoch)
	}
	if len(rec.fragment) < dtlsAEADOverhead {
		return nil, errors.New("undersized DTLS AEAD record")
	}
	var explicit [dtlsGCMExplicitLen]byte
	copy(explicit[:], rec.fragment[:dtlsGCMExplicitLen])
	var nonce [12]byte
	copy(nonce[:4], p.fixedIV[:])
	copy(nonce[4:], explicit[:])
	plainLen := len(rec.fragment) - dtlsAEADOverhead
	aad := dtlsAAD(rec.epoch, rec.sequence, rec.contentType, rec.version, plainLen)
	plaintext, err := p.aead.Open(nil, nonce[:], rec.fragment[dtlsGCMExplicitLen:], aad[:])
	if err != nil {
		return nil, err
	}
	if !p.acceptSequence(rec.sequence) {
		return nil, errors.New("replayed DTLS record")
	}
	return plaintext, nil
}

func (p *dtlsRecordProtector) acceptSequence(seq uint64) bool {
	if p.highestSeen == 0 && p.replayWindow == 0 {
		p.highestSeen = seq
		p.replayWindow = 1
		return true
	}
	if seq > p.highestSeen {
		shift := seq - p.highestSeen
		if shift >= 64 {
			p.replayWindow = 1
		} else {
			p.replayWindow = (p.replayWindow << shift) | 1
		}
		p.highestSeen = seq
		return true
	}
	delta := p.highestSeen - seq
	if delta >= 64 {
		return false
	}
	bit := uint64(1) << delta
	if p.replayWindow&bit != 0 {
		return false
	}
	p.replayWindow |= bit
	return true
}

type dtlsPartialHS struct {
	msgType       uint8
	length        int
	body          []byte
	received      []bool
	receivedCount int
}

type dtlsHSReassembler struct {
	partial      map[uint16]*dtlsPartialHS
	completed    map[uint16][]byte
	nextExpected uint16
}

func newDTLSHSReassembler() *dtlsHSReassembler {
	return &dtlsHSReassembler{
		partial:   make(map[uint16]*dtlsPartialHS),
		completed: make(map[uint16][]byte),
	}
}

func (r *dtlsHSReassembler) feed(payload []byte) error {
	msgs, err := parseDTLSHandshakeMessages(payload)
	if err != nil {
		return err
	}
	for _, msg := range msgs {
		if msg.messageSeq < r.nextExpected {
			continue
		}
		length := int(msg.length)
		offset := int(msg.fragOffset)
		if length > maxDTLSHandshakeMsgLen {
			return errors.New("DTLS handshake message too large")
		}
		if offset+len(msg.body) > length {
			return errors.New("DTLS handshake fragment exceeds length")
		}
		p, ok := r.partial[msg.messageSeq]
		if !ok {
			if _, done := r.completed[msg.messageSeq]; done {
				continue
			}
			if len(r.partial) >= maxDTLSHandshakeInflight || len(r.completed) >= maxDTLSHandshakeInflight {
				return errors.New("too many in-flight DTLS handshake messages")
			}
			p = &dtlsPartialHS{
				msgType:  msg.msgType,
				length:   length,
				body:     make([]byte, length),
				received: make([]bool, length),
			}
			r.partial[msg.messageSeq] = p
		}
		if p.msgType != msg.msgType || p.length != length {
			return errors.New("conflicting DTLS handshake fragments")
		}
		for i, b := range msg.body {
			pos := offset + i
			if !p.received[pos] {
				p.received[pos] = true
				p.receivedCount++
			}
			p.body[pos] = b
		}
		if p.receivedCount == p.length {
			delete(r.partial, msg.messageSeq)
			r.completed[msg.messageSeq] = writeHandshakeMsg(p.msgType, msg.messageSeq, p.body)
		}
	}
	return nil
}

func (r *dtlsHSReassembler) takeReady() [][]byte {
	var ready [][]byte
	for {
		msg, ok := r.completed[r.nextExpected]
		if !ok {
			break
		}
		delete(r.completed, r.nextExpected)
		r.nextExpected++
		ready = append(ready, msg)
	}
	return ready
}

type dtlsExtension struct {
	extType uint16
	body    []byte
}

type dtlsClientHello struct {
	version            [2]byte
	random             [32]byte
	sessionID          []byte
	cookie             []byte
	cipherSuites       []uint16
	compressionMethods []uint8
	extensions         []dtlsExtension
}

func decodeU16List(body []byte) ([]uint16, error) {
	if len(body) < 2 {
		return nil, errors.New("short u16 list")
	}
	declared := int(binary.BigEndian.Uint16(body[:2]))
	if declared%2 != 0 || len(body) < 2+declared {
		return nil, errors.New("bad u16 list length")
	}
	out := make([]uint16, declared/2)
	for i := range out {
		out[i] = binary.BigEndian.Uint16(body[2+i*2 : 4+i*2])
	}
	return out, nil
}

func encodeU16List(items []uint16) []byte {
	out := make([]byte, 2+len(items)*2)
	binary.BigEndian.PutUint16(out[:2], uint16(len(items)*2))
	for i, item := range items {
		binary.BigEndian.PutUint16(out[2+i*2:4+i*2], item)
	}
	return out
}

func parseUseSRTP(body []byte) ([]uint16, error) {
	if len(body) < 3 {
		return nil, errors.New("short use_srtp extension")
	}
	declared := int(binary.BigEndian.Uint16(body[:2]))
	if declared == 0 || declared%2 != 0 || len(body) != 3+declared {
		return nil, errors.New("bad use_srtp extension length")
	}
	if body[2+declared] != 0 {
		return nil, errors.New("non-empty SRTP MKI not supported")
	}
	return decodeU16List(body[:2+declared])
}

func parseDTLSClientHello(body []byte) (*dtlsClientHello, error) {
	if len(body) < 35 {
		return nil, errors.New("short ClientHello")
	}
	ch := &dtlsClientHello{
		version: [2]byte{body[0], body[1]},
	}
	copy(ch.random[:], body[2:34])
	off := 34
	sidLen := int(body[off])
	off++
	if len(body) < off+sidLen+1 {
		return nil, errors.New("short ClientHello session id")
	}
	ch.sessionID = body[off : off+sidLen]
	off += sidLen
	cookieLen := int(body[off])
	off++
	if len(body) < off+cookieLen+2 {
		return nil, errors.New("short ClientHello cookie")
	}
	ch.cookie = body[off : off+cookieLen]
	off += cookieLen
	suitesLen := int(binary.BigEndian.Uint16(body[off : off+2]))
	off += 2
	if suitesLen%2 != 0 || len(body) < off+suitesLen {
		return nil, errors.New("bad ClientHello cipher suites")
	}
	ch.cipherSuites = make([]uint16, suitesLen/2)
	for i := range ch.cipherSuites {
		ch.cipherSuites[i] = binary.BigEndian.Uint16(body[off+i*2 : off+i*2+2])
	}
	off += suitesLen
	if len(body) < off+1 {
		return nil, errors.New("short ClientHello compression methods")
	}
	compLen := int(body[off])
	off++
	if len(body) < off+compLen {
		return nil, errors.New("short ClientHello compression methods")
	}
	ch.compressionMethods = body[off : off+compLen]
	off += compLen
	if off < len(body) {
		if len(body) < off+2 {
			return nil, errors.New("short ClientHello extensions")
		}
		extLen := int(binary.BigEndian.Uint16(body[off : off+2]))
		off += 2
		extEnd := off + extLen
		if len(body) < extEnd {
			return nil, errors.New("short ClientHello extensions body")
		}
		for off < extEnd {
			if extEnd < off+4 {
				return nil, errors.New("short ClientHello extension header")
			}
			extType := binary.BigEndian.Uint16(body[off : off+2])
			eLen := int(binary.BigEndian.Uint16(body[off+2 : off+4]))
			off += 4
			if extEnd < off+eLen {
				return nil, errors.New("short ClientHello extension body")
			}
			ch.extensions = append(ch.extensions, dtlsExtension{
				extType: extType,
				body:    body[off : off+eLen],
			})
			off += eLen
		}
	}
	return ch, nil
}

func (ch *dtlsClientHello) findExt(extType uint16) (dtlsExtension, bool) {
	for _, e := range ch.extensions {
		if e.extType == extType {
			return e, true
		}
	}
	return dtlsExtension{}, false
}

func (ch *dtlsClientHello) hasExt(extType uint16) bool {
	_, ok := ch.findExt(extType)
	return ok
}

func chooseDTLSGroup(ch *dtlsClientHello) (uint16, error) {
	ext, ok := ch.findExt(dtlsExtSupportedGroups)
	if !ok {
		return 0, errors.New("ClientHello missing supported_groups")
	}
	offered, err := decodeU16List(ext.body)
	if err != nil {
		return 0, err
	}
	for _, g := range offered {
		if g == dtlsGroupX25519 || g == dtlsGroupSecp256r1 {
			return g, nil
		}
	}
	return 0, errors.New("ClientHello offered no supported ECDHE group")
}

func pushDTLSExt(out []byte, extType uint16, body []byte) []byte {
	var hdr [4]byte
	binary.BigEndian.PutUint16(hdr[0:2], extType)
	binary.BigEndian.PutUint16(hdr[2:4], uint16(len(body)))
	out = append(out, hdr[:]...)
	out = append(out, body...)
	return out
}

type dtlsState int

const (
	dtlsStateIdle dtlsState = iota
	dtlsStateAwaitingClientFlight
	dtlsStateConnected
	dtlsStateFailed
)

type dtlsServerHandshake struct {
	cert                 *dtlsCertificate
	serverRandom         [32]byte
	serverSessionID      [32]byte
	clientRandom         [32]byte
	hasClientRandom      bool
	state                dtlsState
	messageSeq           uint16
	recordSeq            uint64
	transcript           []byte
	reassembler          *dtlsHSReassembler
	group                uint16
	ephemeral            *ecdh.PrivateKey
	extendedMasterSecret bool
	hasMasterSecret      bool
	masterSecret         [48]byte
	read                 *dtlsRecordProtector
	write                *dtlsRecordProtector
	srtpKeys             *dtlsSRTPKeys
	lastFlight           []byte
	incoming             [][]byte
}

func newDTLSServerHandshake(cert *dtlsCertificate) *dtlsServerHandshake {
	h := &dtlsServerHandshake{
		cert:        cert,
		state:       dtlsStateIdle,
		reassembler: newDTLSHSReassembler(),
	}
	_, _ = rand.Read(h.serverRandom[:])
	_, _ = rand.Read(h.serverSessionID[:])
	return h
}

func (h *dtlsServerHandshake) transcriptHash() [32]byte {
	return sha256.Sum256(h.transcript)
}

func (h *dtlsServerHandshake) takeApplicationData() [][]byte {
	if len(h.incoming) == 0 {
		return nil
	}
	out := h.incoming
	h.incoming = nil
	return out
}

func (h *dtlsServerHandshake) isConnected() bool {
	return h.state == dtlsStateConnected && h.srtpKeys != nil
}

func (h *dtlsServerHandshake) handleDatagram(wire []byte) ([]byte, error) {
	if h.state == dtlsStateFailed {
		return nil, errors.New("DTLS handshake has already failed")
	}
	records, err := parseDTLSRecords(wire)
	if err != nil {
		return nil, nil
	}
	var flight []byte
	for _, rec := range records {
		switch {
		case rec.epoch == 0 && rec.contentType == dtlsContentHS:
			if h.state == dtlsStateConnected {
				continue
			}
			if h.state == dtlsStateAwaitingClientFlight && len(h.lastFlight) > 0 {
				if msgs, pErr := parseDTLSHandshakeMessages(rec.fragment); pErr == nil && len(msgs) > 0 && msgs[0].msgType == dtlsHSClientHello && msgs[0].messageSeq == 0 {
					flight = append(flight, h.lastFlight...)
					continue
				}
			}
			if err := h.reassembler.feed(rec.fragment); err != nil {
				continue
			}
			for _, msg := range h.reassembler.takeReady() {
				next, err := h.handleHandshakeMsg(msg)
				if err != nil {
					return nil, err
				}
				if len(next) > 0 {
					flight = append(flight, next...)
				}
			}
		case rec.epoch == 0 && rec.contentType == dtlsContentCCS:
			// client switches to epoch 1 on next record
		case rec.epoch == 0 && rec.contentType == dtlsContentAlert:
			if err := h.handleAlert(rec.fragment); err != nil {
				return nil, err
			}
		case rec.epoch == 1:
			if h.read == nil {
				continue
			}
			plain, err := h.read.unprotect(rec)
			if err != nil {
				continue
			}
			switch rec.contentType {
			case dtlsContentHS:
				if err := h.reassembler.feed(plain); err != nil {
					continue
				}
				for _, msg := range h.reassembler.takeReady() {
					next, err := h.handleHandshakeMsg(msg)
					if err != nil {
						return nil, err
					}
					if len(next) > 0 {
						flight = append(flight, next...)
					}
				}
			case dtlsContentAppData:
				h.incoming = append(h.incoming, plain)
			case dtlsContentAlert:
				if err := h.handleAlert(plain); err != nil {
					return nil, err
				}
			}
		}
	}
	return flight, nil
}

func (h *dtlsServerHandshake) handleAlert(frag []byte) error {
	if len(frag) < 2 {
		return errors.New("short DTLS alert")
	}
	level, desc := frag[0], frag[1]
	if desc == dtlsAlertClose {
		h.state = dtlsStateFailed
		return nil
	}
	if level == dtlsAlertLevelFatal {
		h.state = dtlsStateFailed
		return fmt.Errorf("peer sent fatal DTLS alert %d", desc)
	}
	return nil
}

func (h *dtlsServerHandshake) handleHandshakeMsg(msg []byte) ([]byte, error) {
	if len(msg) < dtlsHandshakeHeaderLen {
		return nil, errors.New("short handshake message")
	}
	msgType := msg[0]
	body := msg[dtlsHandshakeHeaderLen:]
	switch msgType {
	case dtlsHSClientHello:
		if h.state == dtlsStateAwaitingClientFlight {
			return slices.Clone(h.lastFlight), nil
		}
		if h.state != dtlsStateIdle {
			return nil, errors.New("unexpected ClientHello after handshake started")
		}
		ch, err := parseDTLSClientHello(body)
		if err != nil {
			return nil, err
		}
		if err := validateDTLSClientHello(ch); err != nil {
			return nil, err
		}
		h.clientRandom = ch.random
		h.hasClientRandom = true
		h.transcript = append(h.transcript[:0], msg...)
		return h.sendServerFlight(ch)
	case dtlsHSClientKeyExchange:
		h.transcript = append(h.transcript, msg...)
		return nil, h.handleClientKeyExchange(body)
	case dtlsHSFinished:
		return h.handleClientFinished(body, msg)
	default:
		return nil, fmt.Errorf("unexpected DTLS handshake message %d", msgType)
	}
}

func validateDTLSClientHello(ch *dtlsClientHello) error {
	if ch.version != dtls12Version {
		return errors.New("ClientHello is not DTLS 1.2")
	}
	if !slices.Contains(ch.cipherSuites, dtlsCipherECDHEECDSAAES128GCMSHA256) {
		return errors.New("ClientHello does not offer TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
	}
	if !slices.Contains(ch.compressionMethods, 0) {
		return errors.New("ClientHello does not offer null compression")
	}
	if !ch.hasExt(dtlsExtExtendedMaster) {
		return errors.New("ClientHello missing extended_master_secret")
	}
	srtpExt, ok := ch.findExt(dtlsExtUseSRTP)
	if !ok {
		return errors.New("ClientHello missing use_srtp")
	}
	profiles, err := parseUseSRTP(srtpExt.body)
	if err != nil {
		return err
	}
	if !slices.Contains(profiles, dtlsSRTPAES128CMSHA180) {
		return errors.New("ClientHello does not offer SRTP_AES128_CM_HMAC_SHA1_80")
	}
	if _, err := chooseDTLSGroup(ch); err != nil {
		return err
	}
	sigExt, ok := ch.findExt(dtlsExtSignatureAlgorithms)
	if !ok {
		return errors.New("ClientHello missing signature_algorithms")
	}
	algs, err := decodeU16List(sigExt.body)
	if err != nil {
		return err
	}
	if !slices.Contains(algs, dtlsSigAlgECDSASecp256r1SHA256) {
		return errors.New("ClientHello does not offer ecdsa_secp256r1_sha256")
	}
	return nil
}

func (h *dtlsServerHandshake) sendServerFlight(ch *dtlsClientHello) ([]byte, error) {
	group, err := chooseDTLSGroup(ch)
	if err != nil {
		return nil, err
	}
	h.group = group
	h.extendedMasterSecret = ch.hasExt(dtlsExtExtendedMaster)

	var exts []byte
	if h.extendedMasterSecret {
		exts = pushDTLSExt(exts, dtlsExtExtendedMaster, nil)
	}
	exts = pushDTLSExt(exts, dtlsExtRenegotiationInfo, []byte{0})
	if ch.hasExt(dtlsExtECPointFormats) {
		exts = pushDTLSExt(exts, dtlsExtECPointFormats, []byte{1, 0})
	}
	offersTicket := ch.hasExt(dtlsExtSessionTicket)
	if offersTicket {
		exts = pushDTLSExt(exts, dtlsExtSessionTicket, nil)
	}
	srtpBody := append(encodeU16List([]uint16{dtlsSRTPAES128CMSHA180}), 0)
	exts = pushDTLSExt(exts, dtlsExtUseSRTP, srtpBody)

	var shBody []byte
	shBody = append(shBody, dtls12Version[:]...)
	shBody = append(shBody, h.serverRandom[:]...)
	if offersTicket {
		shBody = append(shBody, 0)
	} else {
		shBody = append(shBody, 32)
		shBody = append(shBody, h.serverSessionID[:]...)
	}
	shBody = binary.BigEndian.AppendUint16(shBody, dtlsCipherECDHEECDSAAES128GCMSHA256)
	shBody = append(shBody, 0)
	shBody = binary.BigEndian.AppendUint16(shBody, uint16(len(exts)))
	shBody = append(shBody, exts...)

	var flight []byte
	emitHS := func(msgType uint8, body []byte) {
		msg := writeHandshakeMsg(msgType, h.messageSeq, body)
		h.messageSeq++
		flight = writeDTLSRecord(dtlsContentHS, 0, h.recordSeq, msg, flight)
		h.recordSeq++
		h.transcript = append(h.transcript, msg...)
	}

	// ServerHello
	emitHS(dtlsHSServerHello, shBody)

	// Certificate
	chainLen := uint32(len(h.cert.der) + 3)
	certLen := uint32(len(h.cert.der))
	certBody := make([]byte, 0, 6+len(h.cert.der))
	certBody = append(certBody, byte(chainLen>>16), byte(chainLen>>8), byte(chainLen))
	certBody = append(certBody, byte(certLen>>16), byte(certLen>>8), byte(certLen))
	certBody = append(certBody, h.cert.der...)
	emitHS(dtlsHSCertificate, certBody)

	// ServerKeyExchange
	var curve ecdh.Curve
	if group == dtlsGroupX25519 {
		curve = ecdh.X25519()
	} else {
		curve = ecdh.P256()
	}
	eph, err := curve.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	pub := eph.PublicKey().Bytes()
	params := make([]byte, 0, 4+len(pub))
	params = append(params, 3) // named_curve
	params = binary.BigEndian.AppendUint16(params, group)
	params = append(params, byte(len(pub)))
	params = append(params, pub...)

	signed := make([]byte, 0, 64+len(params))
	signed = append(signed, ch.random[:]...)
	signed = append(signed, h.serverRandom[:]...)
	signed = append(signed, params...)
	sig, err := h.cert.sign(signed)
	if err != nil {
		return nil, err
	}
	skeBody := make([]byte, 0, len(params)+4+len(sig))
	skeBody = append(skeBody, params...)
	skeBody = binary.BigEndian.AppendUint16(skeBody, dtlsSigAlgECDSASecp256r1SHA256)
	skeBody = binary.BigEndian.AppendUint16(skeBody, uint16(len(sig)))
	skeBody = append(skeBody, sig...)
	emitHS(dtlsHSServerKeyExchange, skeBody)

	// ServerHelloDone
	emitHS(dtlsHSServerHelloDone, nil)

	h.ephemeral = eph
	h.lastFlight = slices.Clone(flight)
	h.state = dtlsStateAwaitingClientFlight
	return flight, nil
}

func (h *dtlsServerHandshake) handleClientKeyExchange(body []byte) error {
	if h.state != dtlsStateAwaitingClientFlight {
		return errors.New("ClientKeyExchange out of order")
	}
	if len(body) < 1 {
		return errors.New("short ClientKeyExchange")
	}
	keyLen := int(body[0])
	if len(body) < 1+keyLen {
		return errors.New("short ClientKeyExchange key")
	}
	var expectedLen int
	var curve ecdh.Curve
	switch h.group {
	case dtlsGroupX25519:
		expectedLen = 32
		curve = ecdh.X25519()
	case dtlsGroupSecp256r1:
		expectedLen = 65
		curve = ecdh.P256()
	default:
		return errors.New("no ECDHE group negotiated")
	}
	if keyLen != expectedLen {
		return fmt.Errorf("unexpected ClientKeyExchange key length %d", keyLen)
	}
	if h.ephemeral == nil || !h.hasClientRandom {
		return errors.New("missing server ECDHE state")
	}
	peerPub, err := curve.NewPublicKey(body[1 : 1+keyLen])
	if err != nil {
		return fmt.Errorf("invalid ClientKeyExchange public key: %w", err)
	}
	shared, err := h.ephemeral.ECDH(peerPub)
	if err != nil {
		return fmt.Errorf("ECDH failed: %w", err)
	}
	h.ephemeral = nil

	var pms [32]byte
	if len(shared) > 32 {
		return errors.New("unexpected ECDH secret length")
	}
	copy(pms[32-len(shared):], shared)

	if h.extendedMasterSecret {
		h.masterSecret = deriveExtendedMasterSecret(pms, h.transcriptHash())
	} else {
		h.masterSecret = deriveMasterSecret(pms, h.clientRandom, h.serverRandom)
	}
	h.hasMasterSecret = true

	rk := deriveDTLSRecordKeys(h.masterSecret, h.clientRandom, h.serverRandom)
	readProt, err := newDTLSRecordProtector(rk.clientWriteKey, rk.clientWriteIV, 1)
	if err != nil {
		return err
	}
	writeProt, err := newDTLSRecordProtector(rk.serverWriteKey, rk.serverWriteIV, 1)
	if err != nil {
		return err
	}
	h.read = readProt
	h.write = writeProt
	sk := deriveDTLSSRTPKeys(h.masterSecret, h.clientRandom, h.serverRandom)
	h.srtpKeys = &sk
	return nil
}

func (h *dtlsServerHandshake) handleClientFinished(body, msg []byte) ([]byte, error) {
	if h.state != dtlsStateAwaitingClientFlight {
		return nil, errors.New("client Finished out of order")
	}
	if len(body) != 12 {
		return nil, errors.New("client Finished length must be 12")
	}
	if !h.hasMasterSecret || h.write == nil {
		return nil, errors.New("missing ClientKeyExchange before Finished")
	}
	expected := computeVerifyData(h.masterSecret, []byte("client finished"), h.transcriptHash())
	if subtle.ConstantTimeCompare(expected[:], body) != 1 {
		h.state = dtlsStateFailed
		return nil, errors.New("client Finished verification failed")
	}
	h.transcript = append(h.transcript, msg...)
	serverVerify := computeVerifyData(h.masterSecret, []byte("server finished"), h.transcriptHash())

	var flight []byte
	flight = writeDTLSRecord(dtlsContentCCS, 0, h.recordSeq, []byte{0x01}, flight)
	h.recordSeq++

	finishedMsg := writeHandshakeMsg(dtlsHSFinished, h.messageSeq, serverVerify[:])
	h.messageSeq++
	flight = append(flight, h.write.protect(dtlsContentHS, finishedMsg)...)

	h.lastFlight = slices.Clone(flight)
	h.state = dtlsStateConnected
	return flight, nil
}
