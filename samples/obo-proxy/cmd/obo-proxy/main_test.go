package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTLSFiles(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "obo-proxy"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"obo-proxy"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "tls.crt")
	keyFile = filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestLoadTLSConfig(t *testing.T) {
	cfg, err := loadTLSConfig("", "")
	if err != nil || cfg != nil {
		t.Fatalf("empty TLS config = %v, %v; want nil, nil", cfg, err)
	}
	certFile, keyFile := writeTLSFiles(t)
	cfg, err = loadTLSConfig(certFile, keyFile)
	if err != nil {
		t.Fatalf("loadTLSConfig(valid): %v", err)
	}
	if cfg == nil || len(cfg.Certificates) != 1 {
		t.Fatalf("valid TLS config = %+v", cfg)
	}
	if _, err := loadTLSConfig(certFile, ""); err == nil {
		t.Fatal("cert without key accepted")
	}
	if _, err := loadTLSConfig("", keyFile); err == nil {
		t.Fatal("key without cert accepted")
	}
	if _, err := loadTLSConfig(filepath.Join(t.TempDir(), "missing.crt"), keyFile); err == nil {
		t.Fatal("missing cert accepted")
	}
	bad := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(bad, []byte("not a cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadTLSConfig(bad, keyFile); err == nil {
		t.Fatal("invalid cert/key pair accepted")
	}
}
