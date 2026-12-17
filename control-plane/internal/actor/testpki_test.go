package actor

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const testSPIFFEID = "spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane"

// testPKI stands in for the cluster's projected certificates: one CA, a router
// serving certificate for its Service DNS name, and this process's Pod identity
// credential bundle in the single-file format Kubernetes writes.
type testPKI struct {
	routerTLS *RouterTLS
	server    *tls.Config
	dir       string
	caKey     *ecdsa.PrivateKey
	caDER     []byte
	bundle    string
	ca        string
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	dir := t.TempDir()
	pki := &testPKI{
		dir:    dir,
		bundle: filepath.Join(dir, "credential-bundle.pem"),
		ca:     filepath.Join(dir, "trust-bundle.pem"),
	}

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pki.caKey = caKey
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-service-dns-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	pki.caDER = caDER
	writeFile(t, pki.ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))

	serverKey, serverDER := pki.issue(t, 2, &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "atenet-router.ate-system.svc"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"atenet-router.ate-system.svc"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	})
	pki.server = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{serverDER, caDER}, PrivateKey: serverKey}},
		// The real router authorizes the SPIFFE ID in the client certificate;
		// tests assert that identity themselves.
		ClientAuth: tls.RequireAnyClientCert,
	}

	pki.rotateIdentity(t, testSPIFFEID)
	material, err := LoadRouterTLS(pki.bundle, pki.ca)
	if err != nil {
		t.Fatal(err)
	}
	pki.routerTLS = material
	return pki
}

// rotateIdentity rewrites the credential bundle the way the kubelet does, by
// putting a new file in place, so a cached parse must notice.
func (p *testPKI) rotateIdentity(t *testing.T, spiffeID string) {
	t.Helper()
	identity, err := url.Parse(spiffeID)
	if err != nil {
		t.Fatal(err)
	}
	key, der := p.issue(t, time.Now().UnixNano(), &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "vela-control-plane"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         []*url.URL{identity},
	})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	bundle := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.caDER})...)

	next := p.bundle + ".next"
	writeFile(t, next, bundle)
	if err := os.Rename(next, p.bundle); err != nil {
		t.Fatal(err)
	}
}

func (p *testPKI) issue(t *testing.T, serial int64, template *x509.Certificate) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(p.caDER)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	return key, der
}

// listen returns a router stand-in that terminates mTLS like the real
// connect-tls listener.
func (p *testPKI) listen(t *testing.T) net.Listener {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := tls.NewListener(raw, p.server)
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}
