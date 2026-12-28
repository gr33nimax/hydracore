package shadowtls

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/trojan"
	"github.com/sagernet/sing-shadowtls"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type stlsStubRouter struct {
	adapter.Router
	trojanSvc *trojan.Service[string]
	mu        sync.Mutex
	users     []string
}

func (r *stlsStubRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.mu.Lock()
	r.users = append(r.users, metadata.User)
	r.mu.Unlock()
	if r.trojanSvc != nil {
		err := r.trojanSvc.NewConnection(ctx, conn, metadata.Source, onClose)
		N.CloseOnHandshakeFailure(conn, onClose, err)
		return
	}
	_ = conn.Close()
}

func startTLS13Target(t *testing.T) (addr string, port uint16, cleanup func()) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "handshake.test"},
		DNSNames:     []string{"handshake.test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		MaxVersion:   tls.VersionTLS13,
	})
	require.NoError(t, err)
	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				if tlsConn, ok := c.(*tls.Conn); ok {
					_ = tlsConn.Handshake()
				}
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()
	tcpAddr := ln.Addr().(*net.TCPAddr)
	return tcpAddr.String(), uint16(tcpAddr.Port), func() { _ = ln.Close() }
}

func reserveTCPPort(t *testing.T) uint16 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := uint16(ln.Addr().(*net.TCPAddr).Port)
	require.NoError(t, ln.Close())
	return port
}

func TestShadowTLSZeroUserAndUpdateUsersVersionCheck(t *testing.T) {
	ctx := context.Background()
	logger := log.NewNOPFactory().NewLogger("stls-test")
	router := &stlsStubRouter{}

	_, hsPort, cleanup := startTLS13Target(t)
	defer cleanup()

	rawV2, err := NewInbound(ctx, router, logger, "stls-v2", option.ShadowTLSInboundOptions{
		Version:  2,
		Password: "pw",
		Handshake: option.ShadowTLSHandshakeOptions{
			ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: hsPort},
		},
	})
	require.NoError(t, err)
	require.Error(t, rawV2.(*Inbound).UpdateUsersE([]option.ShadowTLSUser{{Name: "a", Password: "p"}}))

	rawV3, err := NewInbound(ctx, router, logger, "stls-v3", option.ShadowTLSInboundOptions{
		Version:    3,
		StrictMode: true,
		Handshake: option.ShadowTLSHandshakeOptions{
			ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: hsPort},
		},
	})
	require.NoError(t, err)
	in := rawV3.(*Inbound)

	// Concurrent UpdateUsersE and service.Load() must be race-free.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = in.UpdateUsersE([]option.ShadowTLSUser{{Name: "alice", Password: "pw1"}})
			_ = in.UpdateUsersE(nil)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			require.NotNil(t, in.service.Load())
		}
	}()
	wg.Wait()
}

func TestShadowTLSV3SplitPasswordsAndHotRotation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.NewNOPFactory().NewLogger("stls-rot")

	_, hsPort, cleanup := startTLS13Target(t)
	defer cleanup()

	// Inner Trojan inbound with its OWN password ("trojan-inner-secret").
	trojanEcho := adapter.NewUpstreamContextHandler(func(_ context.Context, conn net.Conn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
		go func() {
			defer func() {
				_ = conn.Close()
				if onClose != nil {
					onClose(nil)
				}
			}()
			_, _ = io.Copy(conn, conn)
		}()
	}, nil)
	trojanSvc := trojan.NewService[string](trojanEcho, nil, logger)
	require.NoError(t, trojanSvc.UpdateUsers([]string{"alice"}, []string{"trojan-inner-secret"}))
	router := &stlsStubRouter{trojanSvc: trojanSvc}

	listenIP := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
	port := reserveTCPPort(t)
	rawIn, err := NewInbound(ctx, router, logger, "stls-in", option.ShadowTLSInboundOptions{
		ListenOptions: option.ListenOptions{Listen: &listenIP, ListenPort: port},
		Version:       3,
		StrictMode:    true,
		Users:         []option.ShadowTLSUser{{Name: "alice", Password: "stls-outer-password-1"}},
		Handshake: option.ShadowTLSHandshakeOptions{
			ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: hsPort},
		},
	})
	require.NoError(t, err)
	in := rawIn.(*Inbound)
	scope := adapter.NewScope(ctx, logger)
	defer func() { _ = scope.Close() }()
	require.NoError(t, in.Start(adapter.StartStateStart, scope))

	dialSplit := func(stlsPassword, trojanPassword string) ([]byte, error) {
		client, err := shadowtls.NewClient(shadowtls.ClientConfig{
			Version:      3,
			Password:     stlsPassword,
			Server:       M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), port),
			StrictMode:   true,
			TLSHandshake: shadowtls.DefaultTLSHandshakeFunc(stlsPassword, &tls.Config{ServerName: "handshake.test", InsecureSkipVerify: true}),
			Logger:       logger,
		})
		if err != nil {
			return nil, err
		}
		dCtx, dCancel := context.WithTimeout(ctx, 3*time.Second)
		defer dCancel()
		stlsConn, err := client.DialContext(dCtx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = stlsConn.Close() }()
		trojanConn := trojan.NewClientConn(stlsConn, trojan.Key(trojanPassword), M.SocksaddrFrom(netip.MustParseAddr("1.1.1.1"), 80))
		msg := []byte("split-ok")
		if _, err := trojanConn.Write(msg); err != nil {
			return nil, err
		}
		buf := make([]byte, len(msg))
		_, err = io.ReadFull(trojanConn, buf)
		return buf, err
	}

	got, err := dialSplit("stls-outer-password-1", "trojan-inner-secret")
	require.NoError(t, err)
	require.Equal(t, []byte("split-ok"), got)

	// Hot rotate outer ShadowTLS password; old password fails, new password succeeds.
	require.NoError(t, in.UpdateUsersE([]option.ShadowTLSUser{{Name: "alice", Password: "stls-outer-password-2"}}))
	_, err = dialSplit("stls-outer-password-1", "trojan-inner-secret")
	require.Error(t, err)
	got, err = dialSplit("stls-outer-password-2", "trojan-inner-secret")
	require.NoError(t, err)
	require.Equal(t, []byte("split-ok"), got)
}
