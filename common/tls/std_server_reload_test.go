package tls

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/stretchr/testify/require"
)

func generateTestCertPair(t *testing.T, serial int64) (certPEM []byte, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "reload.example.invalid"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"reload.example.invalid"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

func atomicWriteFile(t *testing.T, target string, data []byte) {
	t.Helper()
	tmp := target + ".tmp"
	require.NoError(t, os.WriteFile(tmp, data, 0o600))
	require.NoError(t, os.Rename(tmp, target))
}

func currentSerial(t *testing.T, server ServerConfig) int64 {
	t.Helper()
	cfg, err := server.STDConfig()
	require.NoError(t, err)
	require.NotEmpty(t, cfg.Certificates)
	leaf, err := x509.ParseCertificate(cfg.Certificates[0].Certificate[0])
	require.NoError(t, err)
	return leaf.SerialNumber.Int64()
}

func TestSTDServerAtomicCertReload(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")

	cert1, key1 := generateTestCertPair(t, 1)
	require.NoError(t, os.WriteFile(certPath, cert1, 0o600))
	require.NoError(t, os.WriteFile(keyPath, key1, 0o600))

	server, err := NewSTDServer(context.Background(), log.NewNOPFactory().NewLogger("tls-test"), option.InboundTLSOptions{
		Enabled:         true,
		CertificatePath: certPath,
		KeyPath:         keyPath,
	})
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() { _ = server.Close() })

	require.Equal(t, int64(1), currentSerial(t, server))

	cert2, key2 := generateTestCertPair(t, 2)
	atomicWriteFile(t, certPath, cert2)
	atomicWriteFile(t, keyPath, key2)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if currentSerial(t, server) == 2 {
			// Verify served cert matches key2 cleanly.
			cfg, cfgErr := server.STDConfig()
			require.NoError(t, cfgErr)
			expected, pairErr := tls.X509KeyPair(cert2, key2)
			require.NoError(t, pairErr)
			require.Equal(t, expected.Certificate, cfg.Certificates[0].Certificate)
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("expected reloaded certificate serial 2, still got %d", currentSerial(t, server))
}
