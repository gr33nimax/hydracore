package csqtt

import (
	"bytes"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/sagernet/sing-box/option"
)

const (
	defaultSubnet      = "10.66.67.1/24"
	defaultIPv6Subnet  = "fd66:0067::1/120"
	defaultDNS         = "1.1.1.1"
	defaultMTU         = 1500
	minMTU             = 576
	maxMTU             = 2048
	defaultMaxWorkers  = 64
	maxStreamWorkers   = 512
	minDesiredWorkers  = 3
	defaultIdleTimeout = 60 * time.Second

	pathProbePrefix     = "\xffCSQTT_PATH_PROBE_V1"
	pathEchoPrefix      = "\xffCSQTT_PATH_ECHO_V1"
	sessionLeasePayload = "\xffCSQTT_LEASE"
	streamRepairPrefix  = "\xffCSQTT_STREAM_REPAIR_V1"
	streamAlivePrefix   = "\xffCSQTT_STREAM_ALIVE_V1"
)

type getconfRequest struct {
	clientPort   string
	password     string
	generationID uint64
	sessionSalt  string
	workerID     uint16
	desiredCount uint16
	errCode      string
}

func parseGenerationID(s string) (uint64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func partAt(parts []string, idx int) string {
	if idx < 0 || idx >= len(parts) {
		return ""
	}
	return strings.TrimSpace(parts[idx])
}

func parseGetconf(plain []byte, fallbackPassword string) getconfRequest {
	text := string(plain)
	content := strings.TrimSpace(strings.TrimPrefix(text, "GETCONF:"))
	parts := strings.Split(content, "|")
	clientPort := partAt(parts, 0)
	if clientPort == "" {
		clientPort = "9000"
	}

	var (
		password string
		genText  string
		salt     string
		worker   string
		desired  string
	)
	if _, ok := parseGenerationID(partAt(parts, 2)); ok {
		pass := partAt(parts, 1)
		if pass != "" {
			password = pass
		} else {
			password = fallbackPassword
		}
		genText = partAt(parts, 2)
		salt = partAt(parts, 3)
		worker = partAt(parts, 4)
		desired = partAt(parts, 5)
	} else {
		legacy1 := partAt(parts, 1)
		legacy2 := partAt(parts, 2)
		switch {
		case legacy2 != "":
			password = legacy2
		case fallbackPassword != "" && fallbackPassword != legacy1:
			password = fallbackPassword
		case legacy1 != "":
			password = legacy1
		default:
			password = fallbackPassword
		}
		genText = partAt(parts, 3)
		salt = partAt(parts, 4)
		worker = partAt(parts, 5)
		desired = partAt(parts, 6)
	}

	req := getconfRequest{
		clientPort:  clientPort,
		password:    password,
		sessionSalt: salt,
	}
	genID, ok := parseGenerationID(genText)
	if !ok {
		req.errCode = "DENIED:invalid_epoch"
		return req
	}
	req.generationID = genID
	if password == "" || len(password) > 128 {
		req.errCode = "DENIED:wrong_password"
		return req
	}
	if _, err := strconv.ParseUint(clientPort, 10, 16); err != nil {
		req.errCode = "DENIED:invalid_port"
		return req
	}
	if len(salt) > 128 {
		req.errCode = "DENIED:invalid_epoch"
		return req
	}
	workerID, err := strconv.ParseUint(worker, 10, 16)
	if err != nil || workerID < 1 || workerID > maxStreamWorkers {
		req.errCode = "DENIED:invalid_worker"
		return req
	}
	req.workerID = uint16(workerID)
	if desired != "" {
		cnt, err := strconv.ParseUint(desired, 10, 16)
		if err != nil || cnt < 1 || cnt > maxStreamWorkers {
			req.errCode = "DENIED:invalid_worker_count"
			return req
		}
		req.desiredCount = uint16(cnt)
	}
	return req
}

func parseGetworkers(plain []byte, fallbackPassword string) (password string, desired uint16, errCode string) {
	content := strings.TrimSpace(strings.TrimPrefix(string(plain), "GETWORKERS:"))
	parts := strings.Split(content, "|")
	pass := partAt(parts, 0)
	if pass == "" {
		pass = fallbackPassword
	}
	if pass == "" || len(pass) > 128 {
		return "", 0, "DENIED:wrong_password"
	}
	if len(parts) < 2 {
		return "", 0, "DENIED:invalid_worker_count"
	}
	cnt, err := strconv.ParseUint(partAt(parts, 1), 10, 16)
	if err != nil || cnt < 1 || cnt > maxStreamWorkers {
		return "", 0, "DENIED:invalid_worker_count"
	}
	return pass, uint16(cnt), ""
}

func parseDisconnect(plain []byte, fallbackPassword string) (password string, targetSalt string, errCode string) {
	content := strings.TrimSpace(strings.TrimPrefix(string(plain), "DISCONNECT:"))
	parts := strings.Split(content, "|")
	pass := partAt(parts, 0)
	if pass == "" {
		pass = fallbackPassword
	}
	if pass == "" || len(pass) > 128 {
		return "", "", "DENIED:wrong_password"
	}
	salt := partAt(parts, 1)
	if salt == "" || len(salt) > 128 {
		return "", "", "DENIED:invalid_epoch"
	}
	return pass, salt, ""
}

func isIdleKeepalive(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	if len(payload) >= 4 && len(payload) <= 9 && payload[0] == 0xff {
		return true
	}
	for _, b := range payload {
		if b != 0xff {
			return false
		}
	}
	return true
}

func isControlPayload(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte("GETCONF:")) ||
		bytes.HasPrefix(payload, []byte("GETWORKERS:")) ||
		bytes.HasPrefix(payload, []byte("DISCONNECT:")) ||
		bytes.Equal(payload, []byte("READY")) ||
		(len(payload) > 0 && payload[0] == 0xff)
}

func handlePathProbe(plain []byte) ([]byte, bool) {
	prefix := []byte(pathProbePrefix)
	if !bytes.HasPrefix(plain, prefix) || len(plain) < len(prefix)+8 {
		return nil, false
	}
	echo := make([]byte, len(pathEchoPrefix)+8)
	copy(echo, pathEchoPrefix)
	copy(echo[len(pathEchoPrefix):], plain[len(prefix):len(prefix)+8])
	return echo, true
}

func secretEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func extractDstIPv4(packet []byte) ([4]byte, bool) {
	var dst [4]byte
	if len(packet) < 20 || packet[0]>>4 != 4 {
		return dst, false
	}
	ihl := int(packet[0]&0x0f) * 4
	if ihl < 20 || len(packet) < ihl {
		return dst, false
	}
	totalLen := int(binary.BigEndian.Uint16(packet[2:4]))
	if totalLen < ihl {
		return dst, false
	}
	copy(dst[:], packet[16:20])
	return dst, true
}

func extractDstIPv6(packet []byte) ([16]byte, bool) {
	var dst [16]byte
	if len(packet) < 40 || packet[0]>>4 != 6 {
		return dst, false
	}
	copy(dst[:], packet[24:40])
	return dst, true
}

func uplinkSourceMatches(packet []byte, ip4 [4]byte, ip6 [16]byte, hasIP6 bool) bool {
	if len(packet) == 0 {
		return false
	}
	switch packet[0] >> 4 {
	case 4:
		if len(packet) < 20 {
			return false
		}
		return bytes.Equal(packet[12:16], ip4[:])
	case 6:
		if !hasIP6 || len(packet) < 40 {
			return false
		}
		return bytes.Equal(packet[8:24], ip6[:])
	default:
		return false
	}
}

func parseGatewayPrefix(raw string, wantV6 bool) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(strings.TrimSpace(raw))
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("csqtt: invalid subnet %q: %w", raw, err)
	}
	if wantV6 {
		if !p.Addr().Is6() || p.Addr().Is4In6() {
			return netip.Prefix{}, fmt.Errorf("csqtt: ipv6_subnet %q must be IPv6", raw)
		}
		if p.Bits() > 126 {
			return netip.Prefix{}, fmt.Errorf("csqtt: ipv6_subnet %q has insufficient host space", raw)
		}
	} else {
		if !p.Addr().Is4() {
			return netip.Prefix{}, fmt.Errorf("csqtt: subnet %q must be IPv4", raw)
		}
		if p.Bits() > 30 {
			return netip.Prefix{}, fmt.Errorf("csqtt: subnet %q must be /30 or larger", raw)
		}
		masked := p.Masked()
		addr := p.Addr()
		netU := binary.BigEndian.Uint32(masked.Addr().AsSlice())
		bcastU := netU | ^uint32(0xffffffff<<(32-p.Bits()))
		gwU := binary.BigEndian.Uint32(addr.AsSlice())
		if gwU == netU || gwU == bcastU {
			return netip.Prefix{}, fmt.Errorf("csqtt: subnet gateway %s cannot be network or broadcast address", addr)
		}
	}
	return p, nil
}

func ipv4AtOffset(masked netip.Prefix, offset uint32) (netip.Addr, bool) {
	base := binary.BigEndian.Uint32(masked.Addr().AsSlice())
	hostBits := 32 - masked.Bits()
	maxOff := (uint32(1) << hostBits) - 1
	if offset == 0 || offset >= maxOff {
		return netip.Addr{}, false
	}
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], base+offset)
	return netip.AddrFrom4(b), true
}

func ipv6FromOffset(gatewayV6 netip.Prefix, offset uint32) ([16]byte, bool) {
	masked := gatewayV6.Masked()
	netInt := new(big.Int).SetBytes(masked.Addr().AsSlice())
	offInt := new(big.Int).SetUint64(uint64(offset))
	hostBits := 128 - gatewayV6.Bits()
	maxOff := new(big.Int).Lsh(big.NewInt(1), uint(hostBits))
	if offInt.Cmp(maxOff) >= 0 {
		return [16]byte{}, false
	}
	res := new(big.Int).Add(netInt, offInt)
	var out [16]byte
	res.FillBytes(out[:])
	if netip.AddrFrom16(out) == gatewayV6.Addr() {
		return [16]byte{}, false
	}
	return out, true
}

type userRecord struct {
	name         string
	password     string
	maxWorkers   uint16
	ip4Addr      netip.Addr
	ip4          [4]byte
	ip6          [16]byte
	hasIP6       bool
	wrapKey      [wrapKeyLen]byte
	wrapCipher   *srtpCipher
	detInCipher  *srtpCipher
	detOutCipher *srtpCipher
}

type userTable struct {
	users      []*userRecord
	byPassword map[string]*userRecord
	byIPv4     map[[4]byte]*userRecord
	byIPv6     map[[16]byte]*userRecord
	byName     map[string]*userRecord
}

func buildUserTable(
	opts []option.CSQTTUser,
	gatewayV4 netip.Prefix,
	gatewayV6 netip.Prefix,
	defaultMaxW uint16,
	prev *userTable,
) (*userTable, error) {
	tbl := &userTable{
		users:      make([]*userRecord, 0, len(opts)),
		byPassword: make(map[string]*userRecord, len(opts)),
		byIPv4:     make(map[[4]byte]*userRecord, len(opts)),
		byIPv6:     make(map[[16]byte]*userRecord, len(opts)),
		byName:     make(map[string]*userRecord, len(opts)),
	}
	if len(opts) == 0 {
		return tbl, nil
	}

	maskedV4 := gatewayV4.Masked()
	gwV4 := gatewayV4.Addr()
	netU := binary.BigEndian.Uint32(maskedV4.Addr().AsSlice())
	bcastU := netU | ^uint32(0xffffffff<<(32-gatewayV4.Bits()))

	usedIPs := map[netip.Addr]struct{}{gwV4: {}}
	seenPass := make(map[string]struct{}, len(opts))

	// First validate all passwords and reserve explicit static IPs.
	type pendingUser struct {
		name       string
		password   string
		maxWorkers uint16
		ip         netip.Addr
	}
	pending := make([]pendingUser, len(opts))
	for i, u := range opts {
		if u.Password == "" || len(u.Password) > 128 {
			return nil, fmt.Errorf("csqtt: user %d has invalid password length", i)
		}
		if _, dup := seenPass[u.Password]; dup {
			return nil, fmt.Errorf("csqtt: duplicate password for user %q", u.Name)
		}
		seenPass[u.Password] = struct{}{}
		name := u.Name
		if name == "" {
			name = u.Password
		}
		if u.MaxWorkers > maxStreamWorkers {
			return nil, fmt.Errorf("csqtt: user %q max_workers %d exceeds %d", name, u.MaxWorkers, maxStreamWorkers)
		}
		mw := u.MaxWorkers
		if mw == 0 {
			mw = defaultMaxW
		}
		var staticIP netip.Addr
		if u.IP != "" {
			addr, err := netip.ParseAddr(strings.TrimSpace(u.IP))
			if err != nil || !addr.Is4() {
				return nil, fmt.Errorf("csqtt: user %q has invalid IPv4 address %q", name, u.IP)
			}
			if !maskedV4.Contains(addr) {
				return nil, fmt.Errorf("csqtt: user %q IP %s is outside subnet %s", name, addr, gatewayV4)
			}
			addrU := binary.BigEndian.Uint32(addr.AsSlice())
			if addrU == netU || addrU == bcastU || addr == gwV4 {
				return nil, fmt.Errorf("csqtt: user %q IP %s is reserved", name, addr)
			}
			if _, dup := usedIPs[addr]; dup {
				return nil, fmt.Errorf("csqtt: duplicate IP %s for user %q", addr, name)
			}
			usedIPs[addr] = struct{}{}
			staticIP = addr
		}
		pending[i] = pendingUser{name: name, password: u.Password, maxWorkers: mw, ip: staticIP}
	}

	// Preserve previous IPs for unchanged users if still free.
	if prev != nil {
		for i := range pending {
			if pending[i].ip.IsValid() {
				continue
			}
			var prevRec *userRecord
			if r, ok := prev.byPassword[pending[i].password]; ok {
				prevRec = r
			} else if r, ok := prev.byName[pending[i].name]; ok {
				prevRec = r
			}
			if prevRec != nil && maskedV4.Contains(prevRec.ip4Addr) {
				if _, taken := usedIPs[prevRec.ip4Addr]; !taken {
					usedIPs[prevRec.ip4Addr] = struct{}{}
					pending[i].ip = prevRec.ip4Addr
				}
			}
		}
	}

	// Allocate remaining IPs sequentially starting from host offset 2 (then 1 if gateway isn't 1).
	nextOffset := uint32(2)
	for i := range pending {
		if !pending[i].ip.IsValid() {
			var assigned netip.Addr
			for {
				cand, ok := ipv4AtOffset(maskedV4, nextOffset)
				if !ok {
					if nextOffset > 1 {
						// Retry offset 1 once in case gateway is not .1.
						cand1, ok1 := ipv4AtOffset(maskedV4, 1)
						if ok1 {
							if _, taken := usedIPs[cand1]; !taken {
								assigned = cand1
								usedIPs[cand1] = struct{}{}
								break
							}
						}
					}
					return nil, errors.New("csqtt: subnet IPv4 address pool exhausted")
				}
				nextOffset++
				if _, taken := usedIPs[cand]; !taken {
					assigned = cand
					usedIPs[cand] = struct{}{}
					break
				}
			}
			pending[i].ip = assigned
		}

		wrapKey, err := deriveWrapKey(pending[i].password)
		if err != nil {
			return nil, err
		}
		wrapCipher, err := newSRTPCipher(wrapKey)
		if err != nil {
			return nil, err
		}
		detKeys := deriveDeterministicDTLSSRTPKeys(wrapKey)
		detIn, err := newSRTPCipher(detKeys.clientCipherKey)
		if err != nil {
			return nil, err
		}
		detOut, err := newSRTPCipher(detKeys.serverCipherKey)
		if err != nil {
			return nil, err
		}

		ip4 := pending[i].ip.As4()
		hostOffset := binary.BigEndian.Uint32(ip4[:]) - netU
		ip6, hasIP6 := ipv6FromOffset(gatewayV6, hostOffset)

		rec := &userRecord{
			name:         pending[i].name,
			password:     pending[i].password,
			maxWorkers:   pending[i].maxWorkers,
			ip4Addr:      pending[i].ip,
			ip4:          ip4,
			ip6:          ip6,
			hasIP6:       hasIP6,
			wrapKey:      wrapKey,
			wrapCipher:   wrapCipher,
			detInCipher:  detIn,
			detOutCipher: detOut,
		}
		tbl.users = append(tbl.users, rec)
		tbl.byPassword[rec.password] = rec
		tbl.byIPv4[rec.ip4] = rec
		if hasIP6 {
			tbl.byIPv6[rec.ip6] = rec
		}
		tbl.byName[rec.name] = rec
	}

	return tbl, nil
}
